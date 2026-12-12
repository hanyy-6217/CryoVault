package workerregistry_test

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"cryovault/api/workerpb"
	"cryovault/internal/safety"
	"cryovault/internal/workerregistry"
	"google.golang.org/grpc"
)

var current = safety.Fence{Incarnation: "local-run", Epoch: 4}

const tapeRole = workerpb.DeviceKind_DEVICE_KIND_TAPE
const changerRole = workerpb.DeviceKind_DEVICE_KIND_CHANGER

type simulatedRPC struct {
	kind   workerpb.DeviceKind
	worker safety.WorkerIdentity
	fence  safety.Fence
	drains atomic.Int32
}

func (rpc *simulatedRPC) Health(context.Context, *workerpb.HealthRequest) (*workerpb.HealthResponse, error) {
	return &workerpb.HealthResponse{DeviceKind: rpc.kind, SimulatorEnabled: true,
		Identity: &workerpb.WorkerIdentity{Node: rpc.worker.Node, Worker: rpc.worker.Worker, Session: rpc.worker.Session},
		Fence:    &workerpb.CommandFence{Incarnation: rpc.fence.Incarnation, Epoch: rpc.fence.Epoch}}, nil
}

func (rpc *simulatedRPC) Drain(_ context.Context, request *workerpb.DrainRequest) (*workerpb.DrainResponse, error) {
	rpc.drains.Add(1)
	return &workerpb.DrainResponse{Identity: request.GetIdentity(), Fence: request.GetFence(), QueueDrained: true}, nil
}

type tapeRPC struct {
	workerpb.UnimplementedTapeWorkerServer
	rpc *simulatedRPC
}

func (r tapeRPC) Health(ctx context.Context, request *workerpb.HealthRequest) (*workerpb.HealthResponse, error) {
	return r.rpc.Health(ctx, request)
}

func (r tapeRPC) Drain(ctx context.Context, request *workerpb.DrainRequest) (*workerpb.DrainResponse, error) {
	return r.rpc.Drain(ctx, request)
}

type changerRPC struct {
	workerpb.UnimplementedChangerWorkerServer
	rpc *simulatedRPC
}

func (r changerRPC) Health(ctx context.Context, request *workerpb.HealthRequest) (*workerpb.HealthResponse, error) {
	return r.rpc.Health(ctx, request)
}

func (r changerRPC) Drain(ctx context.Context, request *workerpb.DrainRequest) (*workerpb.DrainResponse, error) {
	return r.rpc.Drain(ctx, request)
}

func serve(t *testing.T, member workerregistry.Member, reportedFence safety.Fence) *simulatedRPC {
	t.Helper()
	addr := &net.UnixAddr{Name: member.Socket, Net: "unix"}
	listener, err := net.ListenUnix("unix", addr)
	if err != nil {
		t.Fatal(err)
	}
	listener.SetUnlinkOnClose(false)
	t.Cleanup(func() { _ = listener.Close() })
	if err := os.Chmod(member.Socket, 0o700); err != nil {
		t.Fatal(err)
	}
	rpc := &simulatedRPC{kind: member.Role, worker: member.Identity, fence: reportedFence}
	server := grpc.NewServer()
	if member.Role == tapeRole {
		workerpb.RegisterTapeWorkerServer(server, tapeRPC{rpc: rpc})
	} else {
		workerpb.RegisterChangerWorkerServer(server, changerRPC{rpc: rpc})
	}
	t.Cleanup(server.Stop)
	go func() { _ = server.Serve(listener) }()
	return rpc
}

func configured(t *testing.T) (workerregistry.Member, workerregistry.Member) {
	t.Helper()
	root, err := os.MkdirTemp("", "cv-reg-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	return workerregistry.Member{Role: tapeRole, Socket: filepath.Join(root, "tape.sock"),
			Identity: safety.WorkerIdentity{Node: "node-a", Worker: "tape", Session: "session-a"}},
		workerregistry.Member{Role: changerRole, Socket: filepath.Join(root, "changer.sock"),
			Identity: safety.WorkerIdentity{Node: "node-z", Worker: "changer", Session: "session-z"}}
}

func setup(t *testing.T, members ...workerregistry.Member) *workerregistry.Registry {
	t.Helper()
	registry, err := workerregistry.New(members)
	if err != nil {
		t.Fatal(err)
	}
	return registry
}

func TestRegistryRejectsDuplicateAndUnpinnedConfiguration(t *testing.T) {
	tape, changer := configured(t)
	unpinned := tape
	unpinned.Identity.Session = ""
	repeated := changer
	repeated.Identity = tape.Identity
	repeated.Identity.Session = "rotated-session"
	sharedSocket := changer
	sharedSocket.Socket = tape.Socket
	unsafePath := tape
	unsafePath.Socket = "/tmp/../tmp/worker.sock"
	longPath := tape
	longPath.Socket = "/tmp/" + strings.Repeat("x", 120)
	for _, members := range [][]workerregistry.Member{nil, make([]workerregistry.Member, 65),
		{unpinned}, {tape, repeated}, {tape, sharedSocket}, {unsafePath}, {longPath}} {
		if _, err := workerregistry.New(members); !errors.Is(err, workerregistry.ErrInvalidConfig) {
			t.Fatalf("accepted invalid configuration: %v", err)
		}
	}
}

func TestConfiguredSnapshotIsCompleteOrderedAndClosable(t *testing.T) {
	tape, changer := configured(t)
	tapeServer := serve(t, tape, current)
	serve(t, changer, current)
	input := []workerregistry.Member{changer, tape}
	registry := setup(t, input...)
	input[0] = workerregistry.Member{}

	snapshot, err := registry.Resolve(t.Context(), current)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = snapshot.Close() })
	roster, err := snapshot.Roster()
	if err != nil || !reflect.DeepEqual(roster, []safety.WorkerIdentity{tape.Identity, changer.Identity}) {
		t.Fatalf("unexpected roster %+v (%v)", roster, err)
	}
	endpoints := snapshot.Endpoints()
	if len(endpoints) != 2 {
		t.Fatal("incomplete endpoint map")
	}
	roster[0] = safety.WorkerIdentity{}
	delete(endpoints, changer.Identity)
	observed := snapshot.Observations()
	observed[0].Status = workerregistry.Missing
	roster, _ = snapshot.Roster()
	if roster[0] != tape.Identity || len(snapshot.Endpoints()) != 2 ||
		snapshot.Observations()[0].Status != workerregistry.Ready {
		t.Fatal("caller modified certified snapshot")
	}

	fence := current
	fence.Epoch++
	reply, err := endpoints[tape.Identity].DrainStop(t.Context(), fence)
	if err != nil || reply.Worker != tape.Identity || reply.Fence != fence || !reply.QueueDrained ||
		tapeServer.drains.Load() != 1 {
		t.Fatalf("bad drain result %+v (%v)", reply, err)
	}
	if err := snapshot.Close(); err != nil {
		t.Fatal(err)
	}
	if got, err := snapshot.Roster(); got != nil || !errors.Is(err, workerregistry.ErrClosed) ||
		snapshot.Endpoints() != nil {
		t.Fatalf("closed snapshot yielded a claim: %v (%v)", got, err)
	}
}

func TestUnavailableMemberRemainsInDiagnosticsAndPreventsHaltScope(t *testing.T) {
	tape, changer := configured(t)
	serve(t, tape, current)
	snapshot, err := setup(t, tape, changer).Resolve(t.Context(), current)
	if !errors.Is(err, workerregistry.ErrIncomplete) || snapshot == nil {
		t.Fatalf("expected incomplete snapshot: %+v (%v)", snapshot, err)
	}
	observed := snapshot.Observations()
	if len(observed) != 2 || observed[0].Status != workerregistry.Ready ||
		observed[1].Member.Identity != changer.Identity || observed[1].Status != workerregistry.Missing {
		t.Fatalf("missing configured member was omitted: %+v", observed)
	}
	if got, err := snapshot.Roster(); got != nil || !errors.Is(err, workerregistry.ErrIncomplete) ||
		snapshot.Endpoints() != nil {
		t.Fatalf("incomplete snapshot offered a partial stop scope: %v (%v)", got, err)
	}
}

func TestRegistryRejectsWrongHealthAndNonprivateEndpoints(t *testing.T) {
	for _, tc := range []struct {
		description string
		want        workerregistry.Status
		alter       func(*testing.T, *workerregistry.Member, *workerregistry.Member, *safety.Fence)
	}{
		{"node", workerregistry.IdentityMismatch, func(_ *testing.T, _ *workerregistry.Member, actual *workerregistry.Member, _ *safety.Fence) {
			actual.Identity.Node = "other-node"
		}},
		{"worker", workerregistry.IdentityMismatch, func(_ *testing.T, _ *workerregistry.Member, actual *workerregistry.Member, _ *safety.Fence) {
			actual.Identity.Worker = "other-worker"
		}},
		{"session", workerregistry.IdentityMismatch, func(_ *testing.T, _ *workerregistry.Member, actual *workerregistry.Member, _ *safety.Fence) {
			actual.Identity.Session = "rotated"
		}},
		{"role", workerregistry.IdentityMismatch, func(_ *testing.T, _ *workerregistry.Member, actual *workerregistry.Member, _ *safety.Fence) {
			actual.Role = changerRole
		}},
		{"fence", workerregistry.FenceMismatch, func(_ *testing.T, _ *workerregistry.Member, _ *workerregistry.Member, fence *safety.Fence) {
			fence.Epoch--
		}},
		{"symlink", workerregistry.RejectedSocket, func(t *testing.T, expected *workerregistry.Member, actual *workerregistry.Member, _ *safety.Fence) {
			actual.Socket = expected.Socket + "-actual"
			if err := os.Symlink(actual.Socket, expected.Socket); err != nil {
				t.Fatal(err)
			}
		}},
		{"shared directory", workerregistry.RejectedSocket, func(t *testing.T, expected *workerregistry.Member, _ *workerregistry.Member, _ *safety.Fence) {
			if err := os.Chmod(filepath.Dir(expected.Socket), 0o755); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.description, func(t *testing.T) {
			expected, _ := configured(t)
			actual, fence := expected, current
			tc.alter(t, &expected, &actual, &fence)
			serve(t, actual, fence)
			snapshot, err := setup(t, expected).Resolve(t.Context(), current)
			if !errors.Is(err, workerregistry.ErrIncomplete) || snapshot.Observations()[0].Status != tc.want {
				t.Fatalf("unexpected observation %+v (%v)", snapshot.Observations(), err)
			}
		})
	}
}

func TestAliasedSocketIsNotTwoEndpoints(t *testing.T) {
	tape, changer := configured(t)
	serve(t, tape, current)
	if err := os.Link(tape.Socket, changer.Socket); err != nil {
		t.Skipf("filesystem does not support Unix socket hardlinks: %v", err)
	}
	snapshot, err := setup(t, tape, changer).Resolve(t.Context(), current)
	if !errors.Is(err, workerregistry.ErrIncomplete) {
		t.Fatalf("expected hardlink alias rejection: %v", err)
	}
	for _, item := range snapshot.Observations() {
		if item.Status != workerregistry.DuplicateSocket {
			t.Fatalf("expected duplicate socket evidence: %+v", item)
		}
	}
}

func TestReplacementSocketCannotAcknowledgeOriginalSnapshot(t *testing.T) {
	tape, _ := configured(t)
	original := serve(t, tape, current)
	snapshot, err := setup(t, tape).Resolve(t.Context(), current)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = snapshot.Close() })
	if err := os.Remove(tape.Socket); err != nil {
		t.Fatal(err)
	}
	replacement := tape
	replacement.Identity.Session = "new-process"
	server := serve(t, replacement, current)
	endpoint := snapshot.Endpoints()[tape.Identity]
	fence := current
	fence.Epoch++
	if ack, err := endpoint.DrainStop(t.Context(), fence); ack.QueueDrained ||
		!errors.Is(err, safety.ErrUnavailable) || original.drains.Load() != 0 || server.drains.Load() != 0 {
		t.Fatalf("substituted socket accepted drain: %+v (%v)", ack, err)
	}
}
