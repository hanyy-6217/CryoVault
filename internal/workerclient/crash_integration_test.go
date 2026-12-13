//go:build foundationdb && cgo

package workerclient_test

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"cryovault/api/workerpb"
	"cryovault/internal/operation"
	"cryovault/internal/safety"
	"cryovault/internal/safety/fdbmirror"
	"cryovault/internal/workerclient"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
)

func exerciseCrashedWorker(t *testing.T, db fdb.Database, endpoint, bins string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 9*time.Second)
	defer cancel()
	const cluster = "worker-crash-integration"
	control, err := safety.NewEtcdStops(endpoint, cluster, &http.Client{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	mirror, err := fdbmirror.New(db, cluster)
	if err != nil {
		t.Fatal(err)
	}
	running, err := control.ReadSafety(ctx)
	if err != nil || running.Mode != safety.Running {
		t.Fatalf("invalid crash fixture state: %+v, %v", running, err)
	}
	_, err = db.Transact(func(tr fdb.Transaction) (interface{}, error) {
		tr.Set(fdb.Key(tuple.Tuple{"safety_admission", cluster}.Pack()),
			tuple.Tuple{running.Fence.Incarnation, running.Fence.Epoch, string(running.Mode)}.Pack())
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	const kind = workerpb.DeviceKind_DEVICE_KIND_TAPE
	executable := filepath.Join(bins, "cryo-tape-worker")
	original := startSimulation(t, ctx, executable, kind, "crash-node", "tape-worker", running.Fence)
	if err := control.RegisterWorkerSessions(ctx, running.Fence, []safety.WorkerIdentity{original.Identity()}); err != nil {
		t.Fatal(err)
	}
	journal := operation.Journal{Directory: t.TempDir()}
	request := safety.Admission{OperationID: "crashed-in-flight", Action: safety.Write,
		Fence: running.Fence, Deadline: time.Now().Add(7 * time.Second)}
	const duration = 2 * time.Second
	type invocation struct {
		outcome operation.Outcome
		err     error
	}
	result := make(chan invocation, 1)
	go func() {
		outcome, err := original.InvokeJournaled(ctx, journal, control, mirror, request, duration)
		result <- invocation{outcome, err}
	}()
	waitInFlight(t, ctx, original)
	if err := original.killAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	lost := <-result
	if lost.outcome.State != operation.Unknown || !errors.Is(lost.err, workerclient.ErrSimulationOutcomeUnknown) {
		t.Fatalf("killed command produced a terminal outcome: %+v, %v", lost.outcome, lost.err)
	}

	replacement := startSimulation(t, ctx, executable, kind, "crash-node", "tape-worker", running.Fence)
	oldID, newID := original.Identity(), replacement.Identity()
	if oldID.Session == newID.Session {
		t.Fatal("replacement reused the killed Worker session")
	}
	if err := control.RegisterWorkerSessions(ctx, running.Fence, []safety.WorkerIdentity{newID}); err != nil {
		t.Fatal(err)
	}
	reopened := operation.Journal{Directory: journal.Directory}
	if got, err := replacement.InvokeJournaled(ctx, reopened, control, mirror, request, duration); got != lost.outcome ||
		!errors.Is(err, workerclient.ErrSimulationOutcomeUnknown) {
		t.Fatalf("replacement retried an unresolved operation: %+v, %v", got, err)
	}
	if got, err := replacement.Status(ctx); err != nil || got.InFlight != 0 || got.EntranceClosed {
		t.Fatalf("replacement did not remain healthy and idle: %+v, %v", got, err)
	}

	roster, err := control.ReadRegisteredWorkers(ctx)
	if err != nil || len(roster) != 2 {
		t.Fatalf("registration must retain both original and replacement sessions: %+v, %v", roster, err)
	}
	halt := safety.StopCommand{ID: "halt-after-worker-crash", Actor: "fixture",
		Reason: "unresolved device outcome", Fence: running.Fence, Target: safety.HaltImmediate}
	coordinator := workerclient.Coordinator{Control: control, Mirror: mirror}
	endpoints := map[safety.WorkerIdentity]workerclient.DrainEndpoint{oldID: original, newID: replacement}
	stopping, err := coordinator.Halt(ctx, halt, roster, endpoints)
	if err == nil || stopping.Mode != safety.HaltImmediate || stopping.Fence.Epoch != running.Fence.Epoch+1 {
		t.Fatalf("crashed session was treated as drained: %+v, %v", stopping, err)
	}
	endpoints[oldID] = replacement
	if retried, err := coordinator.Halt(ctx, halt, roster, endpoints); retried != stopping || !errors.Is(err, safety.ErrMismatch) {
		t.Fatalf("replacement queue proof was accepted for the crashed session: %+v, %v", retried, err)
	}
	report, err := control.Inspect(ctx, halt.ID)
	if err != nil || report.State != stopping || len(report.Sessions) != 2 {
		t.Fatalf("inspect frozen sessions: %+v, %v", report, err)
	}
	for _, session := range report.Sessions {
		switch session.Worker {
		case oldID:
			if session.Acknowledgment != nil {
				t.Fatalf("crashed session acquired a drain acknowledgment: %+v", session)
			}
		case newID:
			if session.Acknowledgment == nil || !session.Acknowledgment.QueueDrained {
				t.Fatalf("replacement lacked independent drain proof: %+v", session)
			}
		default:
			t.Fatalf("unexpected session in frozen roster: %+v", session)
		}
	}
	if reflected, err := mirror.ReadSafety(ctx); err != nil || reflected != stopping {
		t.Fatalf("crashed session was lost from FDB stop admission: %+v, %v", reflected, err)
	}
	if got, err := replacement.InvokeJournaled(ctx, reopened, control, mirror, request, duration); got != lost.outcome ||
		!errors.Is(err, workerclient.ErrSimulationOutcomeUnknown) {
		t.Fatalf("stop retry resolved the journal without device evidence: %+v, %v", got, err)
	}
	t.Log("SIGKILL of in-flight C++ Tape Worker retained UNKNOWN; replacement did not reissue it, and both databases stayed HALT_IMMEDIATE without original session proof")
}
