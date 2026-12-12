package safety

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
)

func seedEtcdSafety(t *testing.T, ctx context.Context, store *EtcdStops, state State) {
	t.Helper()
	data, _ := json.Marshal(state)
	reply, err := store.txn(ctx, gatewayTxn{Success: []gatewayOperation{
		{Put: &gatewayPut{Key: []byte(store.prefix + "state"), Value: data}},
	}})
	if err != nil || !reply.Succeeded {
		t.Fatalf("seed safety state: %+v, %v", reply, err)
	}
}

func TestEtcdScopedHalt(t *testing.T) {
	ctx, address, client, start := isolatedEtcd(t)
	stop := start()
	store, err := NewEtcdStops(address, "scoped-halt", client)
	if err != nil {
		t.Fatal(err)
	}
	faulted, err := NewEtcdStops(address, "scoped-halt", loseCASReply())
	if err != nil {
		t.Fatal(err)
	}
	fence := Fence{Incarnation: "inc-alfa", Epoch: 20}
	running := State{Fence: fence, Mode: Running}
	seedEtcdSafety(t, ctx, store, running)
	a := WorkerIdentity{Node: "node-a", Worker: "tape", Session: "test-session"}
	b := WorkerIdentity{Node: "node-b", Worker: "tape", Session: "test-session"}
	if err := store.RegisterWorkerSessions(ctx, fence, []WorkerIdentity{a, b}); err != nil {
		t.Fatal(err)
	}
	drain, err := store.ApplyStop(ctx, StopCommand{
		ID: "stop-scheduling", Actor: "operator", Reason: "lease transition",
		Fence: fence, Target: DrainScheduling,
	})
	if err != nil {
		t.Fatal(err)
	}
	halt := StopCommand{ID: "halt-21", Actor: "operator", Reason: "test enclosure", Fence: drain.State.Fence, Target: HaltImmediate}
	for _, invalid := range [][]WorkerIdentity{nil, {a, a}, {{Node: "node/a", Worker: "tape", Session: "1"}}} {
		if _, err := store.ApplyScopedHalt(ctx, halt, invalid); !errors.Is(err, ErrDenied) {
			t.Fatalf("accepted invalid roster %v: %v", invalid, err)
		}
	}
	if current, err := store.ReadSafety(ctx); err != nil || current != drain.State {
		t.Fatalf("invalid intents changed durable state: %+v, %v", current, err)
	}
	if _, err := faulted.ApplyScopedHalt(ctx, halt, []WorkerIdentity{b, a}); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("lost halt reply returned %v", err)
	}
	result, err := store.ApplyScopedHalt(ctx, halt, []WorkerIdentity{a, b})
	if err != nil || result.State != (State{Fence: Fence{"inc-alfa", 22}, Mode: HaltImmediate}) {
		t.Fatalf("halt, receipt, and roster not durable after lost reply: %+v, %v", result, err)
	}
	if _, err := store.ApplyScopedHalt(ctx, halt, []WorkerIdentity{a}); !errors.Is(err, ErrConflict) {
		t.Fatalf("roster truncated on replay: %v", err)
	}
	ackA := Confirmation{Worker: a, Fence: result.State.Fence, QueueDrained: true}
	ackB := Confirmation{Worker: b, Fence: result.State.Fence, PhysicallyFenced: true}
	stale := ackA
	stale.Worker.Session = "old-session"
	if err := store.AcknowledgeStop(ctx, halt.ID, stale); !errors.Is(err, ErrDenied) {
		t.Fatalf("old worker session counted: %v", err)
	}
	stale = ackA
	stale.Fence.Epoch--
	if err := store.AcknowledgeStop(ctx, halt.ID, stale); !errors.Is(err, ErrConflict) {
		t.Fatalf("old Stop Epoch counted: %v", err)
	}
	withoutEvidence := ackB
	withoutEvidence.PhysicallyFenced = false
	if err := store.AcknowledgeStop(ctx, halt.ID, withoutEvidence); !errors.Is(err, ErrDenied) {
		t.Fatalf("missing stop evidence counted: %v", err)
	}
	if err := faulted.AcknowledgeStop(ctx, halt.ID, ackA); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("lost acknowledgement reply: %v", err)
	}

	stop()
	start()
	if _, err := store.FinalizeHalt(ctx, halt.ID, ackA.Fence); !errors.Is(err, ErrDenied) {
		t.Fatalf("one ACK covered two same-name Workers: %v", err)
	}
	if current, err := store.ReadSafety(ctx); err != nil || current != result.State {
		t.Fatalf("premature completion changed state: %+v, %v", current, err)
	}
	if err := store.AcknowledgeStop(ctx, halt.ID, ackA); err != nil {
		t.Fatalf("ACK unavailable after restart: %v", err)
	}
	if err := store.AcknowledgeStop(ctx, halt.ID, ackB); err != nil {
		t.Fatal(err)
	}
	if _, err := faulted.FinalizeHalt(ctx, halt.ID, ackA.Fence); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("lost final CAS reply returned %v", err)
	}
	want := State{Fence: ackA.Fence, Mode: Halted}
	done, err := store.FinalizeHalt(ctx, halt.ID, ackA.Fence)
	if err != nil || done != want {
		t.Fatalf("did not reconcile final CAS: %+v, %v", done, err)
	}
	if err := store.AcknowledgeStop(ctx, halt.ID, ackA); err != nil {
		t.Fatalf("identical ACK replay after completion: %v", err)
	}
	changed := ackA
	changed.PhysicallyFenced = true
	if err := store.AcknowledgeStop(ctx, halt.ID, changed); !errors.Is(err, ErrConflict) {
		t.Fatalf("durable ACK could be rewritten: %v", err)
	}
	if current, err := store.ReadSafety(ctx); err != nil || current != want {
		t.Fatalf("final mode or epoch changed unexpectedly: %+v, %v", current, err)
	}

	next := State{Fence: Fence{Incarnation: "inc-beta", Epoch: want.Fence.Epoch}, Mode: RecoveryReadonly}
	seedEtcdSafety(t, ctx, store, next)
	if err := store.AcknowledgeStop(ctx, halt.ID, ackA); !errors.Is(err, ErrConflict) {
		t.Fatalf("obsolete incarnation ACK accepted: %v", err)
	}
	if _, err := store.FinalizeHalt(ctx, halt.ID, ackA.Fence); !errors.Is(err, ErrConflict) {
		t.Fatalf("obsolete incarnation could finalize stop: %v", err)
	}
	if current, err := store.ReadSafety(ctx); err != nil || current != next {
		t.Fatalf("legacy evidence changed restored safety mode: %+v, %v", current, err)
	}
}

func TestEtcdLegacyStopDoesNotGainScopedRoster(t *testing.T) {
	ctx, address, client, start := isolatedEtcd(t)
	start()
	store, err := NewEtcdStops(address, "legacy", client)
	if err != nil {
		t.Fatal(err)
	}
	fence := Fence{Incarnation: "current", Epoch: 5}
	seedEtcdSafety(t, ctx, store, State{Fence: fence, Mode: Running})
	command := StopCommand{
		ID: "unscoped-halt", Actor: "operator", Reason: "test legacy caller", Fence: fence, Target: HaltImmediate,
	}
	result, err := store.ApplyStop(ctx, command)
	if err != nil {
		t.Fatal(err)
	}
	worker := WorkerIdentity{Node: "node-a", Worker: "tape", Session: "test-session"}
	if _, err := store.ApplyScopedHalt(ctx, command, []WorkerIdentity{worker}); !errors.Is(err, ErrConflict) {
		t.Fatalf("legacy halt was retroactively scoped: %v", err)
	}
	if err := store.AcknowledgeStop(ctx, command.ID, Confirmation{
		Worker: worker, Fence: result.State.Fence, QueueDrained: true,
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("legacy halt accepted a scoped ACK: %v", err)
	}
	if _, err := store.FinalizeHalt(ctx, command.ID, result.State.Fence); !errors.Is(err, ErrConflict) {
		t.Fatalf("unscoped halt could reach HALTED: %v", err)
	}
}

func TestEtcdScopedHaltFullRoster(t *testing.T) {
	ctx, address, client, start := isolatedEtcd(t)
	start()
	store, err := NewEtcdStops(address, "full-roster", client)
	if err != nil {
		t.Fatal(err)
	}
	fence := Fence{Incarnation: "current", Epoch: 7}
	seedEtcdSafety(t, ctx, store, State{Fence: fence, Mode: Running})
	command := StopCommand{ID: "full-halt", Actor: "operator", Reason: "test configured roster limit",
		Fence: fence, Target: HaltImmediate}
	var roster []WorkerIdentity
	for i := range maxStopWorkers + 1 {
		roster = append(roster, WorkerIdentity{Node: fmt.Sprintf("node-%d", i), Worker: "tape", Session: "one"})
	}
	if _, err := store.ApplyScopedHalt(ctx, command, roster); !errors.Is(err, ErrDenied) {
		t.Fatalf("accepted an oversized roster: %v", err)
	}
	roster = roster[:maxStopWorkers]
	if _, err := store.ApplyScopedHalt(ctx, command, roster); !errors.Is(err, ErrDenied) {
		t.Fatalf("accepted a scoped stop before registry initialization: %v", err)
	}
	if err := store.RegisterWorkerSessions(ctx, fence, roster); err != nil {
		t.Fatal(err)
	}
	result, err := store.ApplyScopedHalt(ctx, command, roster)
	if err != nil {
		t.Fatal(err)
	}
	for _, worker := range roster {
		if err := store.AcknowledgeStop(ctx, command.ID, Confirmation{
			Worker: worker, Fence: result.State.Fence, QueueDrained: true,
		}); err != nil {
			t.Fatal(err)
		}
	}
	want := State{Fence: result.State.Fence, Mode: Halted}
	end := make(chan error, 2)
	for range 2 {
		go func() {
			state, err := store.FinalizeHalt(ctx, command.ID, want.Fence)
			if err == nil && state != want {
				err = fmt.Errorf("final state %+v does not match %+v", state, want)
			}
			end <- err
		}()
	}
	for range 2 {
		if err := <-end; err != nil {
			t.Fatal(err)
		}
	}
}
