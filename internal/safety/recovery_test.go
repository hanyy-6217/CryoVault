package safety

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func prepareRecoveryStop(t *testing.T, ctx context.Context, store *EtcdStops) (State, StopCommand, [2]Confirmation) {
	t.Helper()
	seed := State{Fence: Fence{Incarnation: "recovery-inc", Epoch: 25}, Mode: Running}
	seedEtcdSafety(t, ctx, store, seed)
	command := StopCommand{ID: "original-halt", Actor: "operator", Reason: "inspect stopped equipment",
		Fence: seed.Fence, Target: HaltImmediate}
	workers := []WorkerIdentity{
		{Node: "node-a", Worker: "tape", Session: "session-a"},
		{Node: "node-b", Worker: "tape", Session: "session-b"},
	}
	if err := store.RegisterWorkerSessions(ctx, seed.Fence, workers); err != nil {
		t.Fatal(err)
	}
	accepted, err := store.ApplyScopedHalt(ctx, command, workers)
	if err != nil {
		t.Fatal(err)
	}
	acks := [2]Confirmation{
		{Worker: workers[0], Fence: accepted.State.Fence, QueueDrained: true},
		{Worker: workers[1], Fence: accepted.State.Fence, PhysicallyFenced: true},
	}
	return State{Fence: accepted.State.Fence, Mode: Halted}, command, acks
}

func requestRecovery(store *EtcdStops, command StopCommand, halted State, id string) (RecoveryRequest, [2]RecoveryApproval) {
	request := RecoveryRequest{
		ID: id, StopID: command.ID, Scope: store.cluster, Fence: halted.Fence,
		DeviceSHA256: strings.Repeat("a", 64), UnknownOperationsSHA256: strings.Repeat("b", 64),
		Reason: "verified device and operation evidence", ExpiresAt: time.Now().Add(2 * time.Minute).Unix(),
	}
	approvals := [2]RecoveryApproval{{Approver: "operator-a", Request: request},
		{Approver: "operator-b", Request: request}}
	return request, approvals
}

func verifyHalted(t *testing.T, ctx context.Context, store *EtcdStops, wanted State) {
	t.Helper()
	if got, err := store.ReadSafety(ctx); err != nil || got != wanted {
		t.Fatalf("unsafe state change: %+v, %v, wanted %+v", got, err, wanted)
	}
}

func TestEtcdAuthorizedRecovery(t *testing.T) {
	ctx, address, client, start := isolatedEtcd(t)
	stop := start()
	const cluster = "recover-authority"
	store, err := NewEtcdStops(address, cluster, client)
	if err != nil {
		t.Fatal(err)
	}
	faulted, err := NewEtcdStops(address, cluster, loseCASReply())
	if err != nil {
		t.Fatal(err)
	}
	halted, command, acks := prepareRecoveryStop(t, ctx, store)
	req, approvals := requestRecovery(store, command, halted, "recover-1")
	mirror := reading(halted)
	if _, err := store.AuthorizeRecovery(ctx, req, approvals, mirror); !errors.Is(err, ErrConflict) {
		t.Fatalf("authorized before HALTED: %v", err)
	}
	for _, ack := range acks {
		if err := store.AcknowledgeStop(ctx, command.ID, ack); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := store.FinalizeHalt(ctx, command.ID, halted.Fence); err != nil || got != halted {
		t.Fatalf("could not establish HALTED: %+v, %v", got, err)
	}

	if _, err := store.ApplyRecovery(ctx, req, mirror); !errors.Is(err, ErrDenied) {
		t.Fatalf("applied without a permit: %v", err)
	}
	duplicate := [2]RecoveryApproval{approvals[0], approvals[0]}
	changed := approvals
	changed[1].Request.DeviceSHA256 = strings.Repeat("c", 64)
	for _, unsupported := range [][2]RecoveryApproval{duplicate, changed, {approvals[0]}} {
		if _, err := store.AuthorizeRecovery(ctx, req, unsupported, mirror); !errors.Is(err, ErrDenied) {
			t.Fatalf("accepted missing, duplicate, or changed approval: %v", err)
		}
	}
	wrongScope := req
	wrongScope.Scope = "single-worker"
	if _, err := store.AuthorizeRecovery(ctx, wrongScope, [2]RecoveryApproval{
		{Approver: "operator-a", Request: wrongScope}, {Approver: "operator-b", Request: wrongScope},
	}, mirror); !errors.Is(err, ErrDenied) {
		t.Fatalf("partial scope would activate the entire cluster: %v", err)
	}
	expired := req
	expired.ExpiresAt = time.Now().Add(-1 * time.Second).Unix()
	if _, err := store.AuthorizeRecovery(ctx, expired, [2]RecoveryApproval{
		{Approver: "operator-a", Request: expired}, {Approver: "operator-b", Request: expired},
	}, mirror); !errors.Is(err, ErrExpired) {
		t.Fatalf("expired proof authorized: %v", err)
	}
	stale := halted
	stale.Mode = HaltImmediate
	if _, err := store.AuthorizeRecovery(ctx, req, approvals, reading(stale)); !errors.Is(err, ErrMismatch) {
		t.Fatalf("stale FDB mirror authorized: %v", err)
	}
	if _, err := faulted.AuthorizeRecovery(ctx, req, approvals, mirror); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("unknown permit outcome: %v", err)
	}
	stop()
	start()
	permit, err := store.AuthorizeRecovery(ctx, req, [2]RecoveryApproval{approvals[1], approvals[0]}, mirror)
	if err != nil || permit.Request != req || permit.Approvals != approvals {
		t.Fatalf("durable permit after restart: %+v, %v", permit, err)
	}
	verifyHalted(t, ctx, store, halted)
	if _, err := store.ApplyRecovery(ctx, req, reading(stale)); !errors.Is(err, ErrMismatch) {
		t.Fatalf("application ignored mirror drift: %v", err)
	}
	changedReq := req
	changedReq.UnknownOperationsSHA256 = strings.Repeat("c", 64)
	if _, err := store.ApplyRecovery(ctx, changedReq, mirror); !errors.Is(err, ErrConflict) {
		t.Fatalf("application changed approved evidence: %v", err)
	}
	if _, err := store.ReadRecovery(ctx, req.ID); !errors.Is(err, ErrDenied) {
		t.Fatalf("permit passed as committed recovery: %v", err)
	}
	if _, err := faulted.ApplyRecovery(ctx, req, mirror); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("unknown application outcome: %v", err)
	}
	running := State{Fence: Fence{Incarnation: halted.Fence.Incarnation, Epoch: halted.Fence.Epoch + 1}, Mode: Running}
	wanted := RecoveryResult{Request: req, State: running}
	if got, err := store.ReadRecovery(ctx, req.ID); err != nil || got != wanted {
		t.Fatalf("could not recover authoritative committed receipt: %+v, %v", got, err)
	}
	if got, err := store.ApplyRecovery(ctx, req, mirror); err != nil || got != wanted {
		t.Fatalf("application replay advanced the epoch again: %+v, %v", got, err)
	}
	if err := Check(ctx, store, reading(running), Admission{
		OperationID: "old-token", Fence: halted.Fence, Action: Write, Deadline: time.Now().Add(time.Minute),
	}, time.Now); !errors.Is(err, ErrMismatch) {
		t.Fatalf("prior epoch authorized command after recovery: %v", err)
	}
	if _, err := store.ApplyStop(ctx, StopCommand{ID: "new-drain", Actor: "operator", Reason: "new stop cycle",
		Fence: running.Fence, Target: DrainScheduling}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ReadRecovery(ctx, req.ID); !errors.Is(err, ErrConflict) {
		t.Fatalf("superseded recovery receipt still authorizes a mirror: %v", err)
	}
}

func TestEtcdRecoveryRequiresExactDurableAcks(t *testing.T) {
	ctx, address, client, start := isolatedEtcd(t)
	start()
	store, err := NewEtcdStops(address, "recover-evidence", client)
	if err != nil {
		t.Fatal(err)
	}
	halted, command, acks := prepareRecoveryStop(t, ctx, store)
	req, approvals := requestRecovery(store, command, halted, "recover-proof")
	mirror := reading(halted)
	// Seed a premature HALTED marker into this disposable fixture, leaving the
	// scoped roster in place and one worker unacknowledged.
	if err := store.AcknowledgeStop(ctx, command.ID, acks[0]); err != nil {
		t.Fatal(err)
	}
	seedEtcdSafety(t, ctx, store, halted)
	if _, err := store.AuthorizeRecovery(ctx, req, approvals, mirror); !errors.Is(err, ErrDenied) {
		t.Fatalf("HALTED marker overruled missing worker evidence: %v", err)
	}
	// Restore only the fixture's real stop mode to finish both ACKs properly.
	seedEtcdSafety(t, ctx, store, State{Fence: halted.Fence, Mode: HaltImmediate})
	if err := store.AcknowledgeStop(ctx, command.ID, acks[1]); err != nil {
		t.Fatal(err)
	}
	if _, err := store.FinalizeHalt(ctx, command.ID, halted.Fence); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AuthorizeRecovery(ctx, req, approvals, mirror); err != nil {
		t.Fatal(err)
	}
	replaceAck := func(ack Confirmation) {
		t.Helper()
		data, _ := json.Marshal(ack)
		key := store.ackKey(command.ID, acks[1].Worker)
		got, err := store.txn(ctx, gatewayTxn{Success: []gatewayOperation{
			{Put: &gatewayPut{Key: []byte(key), Value: data}},
		}})
		if err != nil || !got.Succeeded {
			t.Fatalf("fixture rewrote ACK: %+v, %v", got, err)
		}
	}
	wrong := acks[1]
	wrong.Worker.Session = "stale-session"
	replaceAck(wrong)
	if _, err := store.ApplyRecovery(ctx, req, mirror); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("corrupt ACK used for activation: %v", err)
	}
	replaceAck(acks[1])
	if _, err := store.ApplyRecovery(ctx, req, mirror); !errors.Is(err, ErrConflict) {
		t.Fatalf("second CAS did not bind original ACK revisions: %v", err)
	}
	verifyHalted(t, ctx, store, halted)
	during, duringApprovals := requestRecovery(store, command, halted, "recover-witness-race")
	if _, err := store.AuthorizeRecovery(ctx, during, duringApprovals, mirror); err != nil {
		t.Fatal(err)
	}
	changedDuringWitness := false
	tearingMirror := readFunc(func(context.Context) (State, error) {
		replaceAck(acks[1])
		changedDuringWitness = true
		return halted, nil
	})
	if _, err := store.ApplyRecovery(ctx, during, tearingMirror); !errors.Is(err, ErrConflict) || !changedDuringWitness {
		t.Fatalf("an ACK changed during the mirror witness escaped CAS: changed=%v err=%v", changedDuringWitness, err)
	}
	verifyHalted(t, ctx, store, halted)

	// Distinct authorized requests may refer to the same HALTED snapshot.
	// Their final CAS must allow only one to advance the underlying fence.
	type outcome struct {
		request RecoveryRequest
		state   State
		err     error
	}
	competing := make(chan outcome, 2)
	startCAS := make(chan struct{})
	var racers []RecoveryRequest
	for _, id := range []string{"recover-race-a", "recover-race-b"} {
		racer, approvals := requestRecovery(store, command, halted, id)
		if _, err := store.AuthorizeRecovery(ctx, racer, approvals, mirror); err != nil {
			t.Fatal(err)
		}
		racers = append(racers, racer)
	}
	for _, racer := range racers {
		go func() {
			<-startCAS
			result, err := store.ApplyRecovery(ctx, racer, mirror)
			competing <- outcome{racer, result.State, err}
		}()
	}
	close(startCAS)
	var winners int
	for range 2 {
		out := <-competing
		if out.err == nil {
			winners++
			if out.state != out.request.runningState() {
				t.Fatalf("competing recovery advanced the wrong fence: %+v", out)
			}
		} else if !errors.Is(out.err, ErrConflict) {
			t.Fatal(out.err)
		} else if _, err := store.ReadRecovery(ctx, out.request.ID); !errors.Is(err, ErrDenied) {
			t.Fatalf("losing recovery fabricated a receipt: %v", err)
		}
	}
	if winners != 1 {
		t.Fatalf("wanted one successful recovery CAS, got %d", winners)
	}
	recoveryReadonly := State{Fence: Fence{Incarnation: "new-incarnation", Epoch: halted.Fence.Epoch},
		Mode: RecoveryReadonly}
	seedEtcdSafety(t, ctx, store, recoveryReadonly)
	if _, err := store.ApplyRecovery(ctx, req, mirror); !errors.Is(err, ErrConflict) {
		t.Fatalf("prior-incarnation permit bypassed recovery read-only: %v", err)
	}
	verifyHalted(t, ctx, store, recoveryReadonly)
}
