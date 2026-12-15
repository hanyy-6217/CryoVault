package workerclient

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"syscall"
	"time"

	"cryovault/api/workerpb"
	"cryovault/internal/safety"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Keep the simulator wire limits aligned with worker/agent/command_gate.cc.
// Reject impossible commands before a durable intent can become UNKNOWN.
const maxSimulationMillis int64 = 2000

var simulationOperationLabel = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,128}$`)

func validSimulationCommand(operationID string, millis int64) bool {
	return millis >= 1 && millis <= maxSimulationMillis && simulationOperationLabel.MatchString(operationID)
}

type simulationRPC interface {
	Health(context.Context, *workerpb.HealthRequest, ...grpc.CallOption) (*workerpb.HealthResponse, error)
	SimulateCommand(context.Context, *workerpb.SimulateCommandRequest, ...grpc.CallOption) (*workerpb.SimulateCommandResponse, error)
	Drain(context.Context, *workerpb.DrainRequest, ...grpc.CallOption) (*workerpb.DrainResponse, error)
}

// SimulationSession holds one local simulated worker process identity. It is
// never used as an endpoint for physical device commands.
type SimulationSession struct {
	client *grpc.ClientConn
	rpc    simulationRPC
	kind   workerpb.DeviceKind
	id     safety.WorkerIdentity
}

type SimulationStatus struct {
	Fence          safety.Fence
	InFlight       uint32
	EntranceClosed bool
}

// OpenSimulation uses a socket in a private directory owned by this UID. The
// trusted local deployment owns that directory and selects the worker address.
func OpenSimulation(ctx context.Context, socket string, kind workerpb.DeviceKind) (*SimulationSession, error) {
	if err := checkPrivateSocket(socket); err != nil {
		return nil, err
	}
	conn, err := grpc.NewClient("unix:"+socket, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	var rpc simulationRPC
	switch kind {
	case workerpb.DeviceKind_DEVICE_KIND_TAPE:
		rpc = workerpb.NewTapeWorkerClient(conn)
	case workerpb.DeviceKind_DEVICE_KIND_CHANGER:
		rpc = workerpb.NewChangerWorkerClient(conn)
	default:
		conn.Close()
		return nil, fmt.Errorf("unsupported simulator worker role %s", kind)
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	health, err := rpc.Health(ctx, &workerpb.HealthRequest{})
	if err != nil {
		conn.Close()
		return nil, err
	}
	id := workerIdentity(health.GetIdentity())
	session := &SimulationSession{client: conn, rpc: rpc, id: id, kind: kind}
	if _, err := session.status(health); err != nil {
		conn.Close()
		return nil, err
	}
	return session, nil
}

func checkPrivateSocket(socket string) error {
	if !filepath.IsAbs(socket) {
		return fmt.Errorf("worker socket must be absolute")
	}
	dir, err := os.Lstat(filepath.Dir(socket))
	if err != nil {
		return err
	}
	identity, ok := dir.Sys().(*syscall.Stat_t)
	if !ok || !dir.IsDir() || dir.Mode().Perm()&0o077 != 0 || identity.Uid != uint32(os.Geteuid()) {
		return fmt.Errorf("worker socket requires an owned private directory")
	}
	entry, err := os.Lstat(socket)
	if err != nil {
		return err
	}
	owner, ok := entry.Sys().(*syscall.Stat_t)
	if !ok || entry.Mode()&os.ModeSocket == 0 || owner.Uid != uint32(os.Geteuid()) {
		return fmt.Errorf("invalid worker socket or owner")
	}
	return nil
}

func (s *SimulationSession) Close() error                    { return s.client.Close() }
func (s *SimulationSession) Identity() safety.WorkerIdentity { return s.id }

func (s *SimulationSession) Status(ctx context.Context) (SimulationStatus, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	reply, err := s.rpc.Health(ctx, &workerpb.HealthRequest{})
	if err != nil {
		return SimulationStatus{}, err
	}
	return s.status(reply)
}

func (s *SimulationSession) status(health *workerpb.HealthResponse) (SimulationStatus, error) {
	fence := stopFence(health.GetFence())
	if health.GetDeviceKind() != s.kind || !health.GetSimulatorEnabled() ||
		s.id.Node == "" || s.id.Worker == "" || s.id.Session == "" ||
		workerIdentity(health.GetIdentity()) != s.id || fence.Incarnation == "" {
		return SimulationStatus{}, fmt.Errorf("%w: invalid or changed simulator session", safety.ErrMismatch)
	}
	return SimulationStatus{Fence: fence, InFlight: health.GetInFlight(), EntranceClosed: health.GetEntranceClosed()}, nil
}

type registeredAdmission interface {
	safety.Reader
	CheckRegisteredWorker(context.Context, safety.Fence, safety.WorkerIdentity) error
}

func (s *SimulationSession) checkAdmission(ctx context.Context, control registeredAdmission, mirror safety.Reader,
	admission safety.Admission) error {
	if err := safety.Check(ctx, control, mirror, admission, time.Now); err != nil {
		return err
	}
	if err := control.CheckRegisteredWorker(ctx, admission.Fence, s.id); err != nil {
		return err
	}
	// The source authority can still advertise RUNNING after its device
	// entrance was isolated. Check the actual session before journaling a
	// new command. The Worker still rechecks its gate on command arrival.
	status, err := s.Status(ctx)
	if err != nil {
		return err
	}
	if status.Fence != admission.Fence {
		return safety.ErrMismatch
	}
	if status.EntranceClosed {
		return safety.ErrDenied
	}
	if !time.Now().Before(admission.Deadline) {
		return safety.ErrExpired
	}
	return nil
}

// Invoke checks both authorities before sending the simulated command. The
// worker validates the same fence and session again at its queue entrance.
func (s *SimulationSession) Invoke(ctx context.Context, control registeredAdmission, mirror safety.Reader,
	admission safety.Admission, duration time.Duration) error {
	ms := duration.Milliseconds()
	if !validSimulationCommand(admission.OperationID, ms) || control == nil || mirror == nil {
		return safety.ErrDenied
	}
	if err := s.checkAdmission(ctx, control, mirror, admission); err != nil {
		return err
	}
	deadline := time.Now().Add(10 * time.Second)
	if admission.Deadline.Before(deadline) {
		deadline = admission.Deadline
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	_, err := s.rpc.SimulateCommand(ctx, &workerpb.SimulateCommandRequest{
		Identity: encodeIdentity(s.id), Fence: encodeFence(admission.Fence),
		OperationId: admission.OperationID, DurationMs: uint32(ms),
	})
	return err
}

func (s *SimulationSession) DrainStop(ctx context.Context, fence safety.Fence) (safety.Confirmation, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	reply, err := s.rpc.Drain(ctx, &workerpb.DrainRequest{Identity: encodeIdentity(s.id), Fence: encodeFence(fence)})
	if err != nil {
		return safety.Confirmation{}, err
	}
	return safety.Confirmation{
		Worker: workerIdentity(reply.GetIdentity()), Fence: stopFence(reply.GetFence()), QueueDrained: reply.GetQueueDrained(),
	}, nil
}

func workerIdentity(v *workerpb.WorkerIdentity) safety.WorkerIdentity {
	return safety.WorkerIdentity{Node: v.GetNode(), Worker: v.GetWorker(), Session: v.GetSession()}
}

func stopFence(v *workerpb.CommandFence) safety.Fence {
	return safety.Fence{Incarnation: v.GetIncarnation(), Epoch: v.GetEpoch()}
}

func encodeIdentity(v safety.WorkerIdentity) *workerpb.WorkerIdentity {
	return &workerpb.WorkerIdentity{Node: v.Node, Worker: v.Worker, Session: v.Session}
}

func encodeFence(v safety.Fence) *workerpb.CommandFence {
	return &workerpb.CommandFence{Incarnation: v.Incarnation, Epoch: v.Epoch}
}
