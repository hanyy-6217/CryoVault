package safety

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"sync"
	"testing"
)

func TestEtcdWorkerRegistrationFencesScopedHalt(t *testing.T) {
	ctx, address, client, start := isolatedEtcd(t)
	start()
	const cluster = "registered-worker-scope"
	store, err := NewEtcdStops(address, cluster, client)
	if err != nil {
		t.Fatal(err)
	}
	state := State{Fence: Fence{Incarnation: "registered-boot", Epoch: 14}, Mode: Running}
	seedEtcdSafety(t, ctx, store, state)
	old := WorkerIdentity{Node: "node-a", Worker: "tape", Session: "old"}
	replacement := WorkerIdentity{Node: "node-a", Worker: "tape", Session: "replacement"}
	if _, err := store.ReadRegisteredWorkers(ctx); !errors.Is(err, ErrDenied) {
		t.Fatalf("uninitialized registry returned usable sessions: %v", err)
	}
	uninitialized, err := store.Inspect(ctx, "")
	if err != nil || uninitialized.SessionsSource != "uninitialized_registry" {
		t.Fatalf("inspection represented an unknown registry as initialized: %+v, %v", uninitialized, err)
	}
	if err := store.CheckRegisteredWorker(ctx, state.Fence, old); !errors.Is(err, ErrDenied) {
		t.Fatalf("uninitialized registry admitted a session: %v", err)
	}
	if err := store.RegisterWorkerSessions(ctx, state.Fence, []WorkerIdentity{old}); err != nil {
		t.Fatal(err)
	}
	command := StopCommand{ID: "registered-stop", Actor: "test", Reason: "verify all durable sessions",
		Fence: state.Fence, Target: HaltImmediate}
	var once sync.Once
	var intercepted error
	racing, err := NewEtcdStops(address, cluster, &http.Client{Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		body, err := req.GetBody()
		if err != nil {
			return nil, err
		}
		defer body.Close()
		var outbound gatewayTxn
		if err := json.NewDecoder(body).Decode(&outbound); err != nil {
			return nil, err
		}
		if len(outbound.Compare) > 0 {
			once.Do(func() {
				// Register a new session after the stop's authority read and
				// before its write reaches etcd.
				intercepted = store.RegisterWorkerSessions(ctx, state.Fence, []WorkerIdentity{replacement})
			})
			if intercepted != nil {
				return nil, intercepted
			}
		}
		return http.DefaultTransport.RoundTrip(req)
	})})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := racing.ApplyScopedHalt(ctx, command, []WorkerIdentity{old}); !errors.Is(err, ErrDenied) {
		t.Fatalf("stale roster won the stop race: %v", err)
	}
	verifyHalted(t, ctx, store, state)
	registered, err := store.ReadRegisteredWorkers(ctx)
	if err != nil || !slices.Equal(registered, []WorkerIdentity{old, replacement}) {
		t.Fatalf("registration did not retain every session: %+v, %v", registered, err)
	}
	for _, omitted := range [][]WorkerIdentity{{old}, {replacement}} {
		if _, err := store.ApplyScopedHalt(ctx, command, omitted); !errors.Is(err, ErrDenied) {
			t.Fatalf("omitted session accepted: %v", err)
		}
	}
	if _, err := store.ApplyStop(ctx, command); !errors.Is(err, ErrDenied) {
		t.Fatalf("unscoped stop bypassed the registered roster: %v", err)
	}
	if err := store.RegisterWorkerSessions(ctx, state.Fence, []WorkerIdentity{old}); err != nil {
		t.Fatalf("equivalent registration not idempotent: %v", err)
	}

	accepted, err := store.ApplyScopedHalt(ctx, command, registered)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.RegisterWorkerSessions(ctx, accepted.State.Fence, []WorkerIdentity{
		{Node: "node-b", Worker: "changer", Session: "new"},
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("registry accepted a session while halting: %v", err)
	}
	ack := func(ctx context.Context, worker WorkerIdentity) {
		t.Helper()
		if err := store.AcknowledgeStop(ctx, command.ID, Confirmation{
			Worker: worker, Fence: accepted.State.Fence, QueueDrained: true,
		}); err != nil {
			t.Fatal(err)
		}
	}
	ack(ctx, replacement)
	observed, err := store.Inspect(ctx, command.ID)
	if err != nil || len(observed.Sessions) != 2 || observed.State.Mode != HaltImmediate ||
		observed.Sessions[0].Worker != old || observed.Sessions[0].Acknowledgment != nil ||
		observed.Sessions[1].Acknowledgment == nil || observed.Sessions[1].Acknowledgment.Worker != replacement {
		t.Fatalf("partial live acknowledgments were not reflected accurately: %+v, %v", observed, err)
	}
	if _, err := store.FinalizeHalt(ctx, command.ID, accepted.State.Fence); !errors.Is(err, ErrDenied) {
		t.Fatalf("new session acknowledgement substituted for old session: %v", err)
	}
	ack(ctx, old)
	if result, err := store.FinalizeHalt(ctx, command.ID, accepted.State.Fence); err != nil || result.Mode != Halted {
		t.Fatalf("fully acknowledged stop did not finalize: %+v, %v", result, err)
	}
	observed, err = store.Inspect(ctx, command.ID)
	if err != nil || observed.State.Mode != Halted || len(observed.Sessions) != 2 ||
		observed.Sessions[0].Acknowledgment == nil || observed.Sessions[1].Acknowledgment == nil {
		t.Fatalf("completed stop evidence was not reflected accurately: %+v, %v", observed, err)
	}
	if _, err := store.Inspect(ctx, "unknown-stop-id"); !errors.Is(err, ErrConflict) {
		t.Fatalf("unknown stop ID returned valid evidence: %v", err)
	}
}
