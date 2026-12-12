//go:build foundationdb && cgo

package workerclient_test

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"cryovault/api/workerpb"
	"cryovault/internal/operation"
	"cryovault/internal/safety"
	"cryovault/internal/safety/fdbmirror"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
)

func exerciseWorkerDrainScheduling(t *testing.T, db fdb.Database, endpoint, bins string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	const cluster = "worker-drain-integration"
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
		t.Fatalf("invalid initial drain state: %+v, %v", running, err)
	}
	_, err = db.Transact(func(tr fdb.Transaction) (interface{}, error) {
		tr.Set(fdb.Key(tuple.Tuple{"safety_admission", cluster}.Pack()),
			tuple.Tuple{running.Fence.Incarnation, running.Fence.Epoch, string(running.Mode)}.Pack())
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	worker := startSimulation(t, ctx, filepath.Join(bins, "cryo-tape-worker"),
		workerpb.DeviceKind_DEVICE_KIND_TAPE, "node-drain", "tape-drain", running.Fence)
	if err := control.RegisterWorkerSessions(ctx, running.Fence, []safety.WorkerIdentity{worker.Identity()}); err != nil {
		t.Fatal(err)
	}
	accepted := safety.Admission{OperationID: "accepted-before-drain", Action: safety.Write,
		Fence: running.Fence, Deadline: time.Now().Add(8 * time.Second)}
	admittedJournal := operation.Journal{Directory: t.TempDir()}
	type invocation struct {
		outcome operation.Outcome
		err     error
	}
	inFlight := make(chan invocation, 1)
	go func() {
		outcome, err := worker.InvokeJournaled(ctx, admittedJournal, control, mirror, accepted, 1300*time.Millisecond)
		inFlight <- invocation{outcome: outcome, err: err}
	}()
	waitInFlight(t, ctx, worker)

	command := safety.StopCommand{ID: "default-drain", Actor: "test-operator",
		Reason: "finish admitted work without new scheduling", Fence: running.Fence, Target: safety.DrainScheduling}
	drain, err := control.ApplyStop(ctx, command)
	if err != nil || drain.State.Mode != safety.DrainScheduling ||
		drain.State.Fence.Incarnation != running.Fence.Incarnation ||
		drain.State.Fence.Epoch != running.Fence.Epoch+1 {
		t.Fatalf("native etcd did not enter the next drain epoch: %+v, %v", drain, err)
	}

	rejectedJournal := operation.Journal{Directory: t.TempDir()}
	verifyDenied := func(phase string, fence safety.Fence, mismatch bool) {
		t.Helper()
		for _, action := range []safety.Action{safety.Schedule, safety.Upload, safety.Load, safety.Read, safety.Write, safety.Destroy} {
			admission := safety.Admission{OperationID: phase + "-" + string(action),
				Action: action, Fence: fence, Deadline: time.Now().Add(5 * time.Second)}
			expected := safety.ErrDenied
			// Destroy is rejected before any generic dispatch authority lookup.
			if mismatch && action != safety.Destroy {
				expected = safety.ErrMismatch
			}
			outcome, err := worker.InvokeJournaled(ctx, rejectedJournal, control, mirror, admission, 20*time.Millisecond)
			if !errors.Is(err, expected) || outcome != (operation.Outcome{}) {
				t.Fatalf("%s unexpectedly admitted %s: %+v, %v", phase, action, outcome, err)
			}
		}
	}
	if reflected, err := mirror.ReadSafety(ctx); err != nil || reflected != running {
		t.Fatalf("expected the real FDB mirror to lag admission: %+v, %v", reflected, err)
	}
	verifyDenied("stale-mirror-old-fence", running.Fence, true)
	verifyDenied("stale-mirror-new-fence", drain.State.Fence, true)

	if mirrored, err := mirror.ReconcileStop(ctx, control); err != nil || mirrored != drain.State {
		t.Fatalf("reconcile drain to native FDB: %+v, %v", mirrored, err)
	}
	verifyDenied("synced-mirror-old-fence", running.Fence, true)
	verifyDenied("synced-mirror-new-fence", drain.State.Fence, false)

	result := <-inFlight
	if result.err != nil || result.outcome.State != operation.Succeeded {
		t.Fatalf("already admitted simulator operation did not finish: %+v", result)
	}
	replayContext, cancelReplay := context.WithTimeout(ctx, 300*time.Millisecond)
	prior, err := worker.InvokeJournaled(replayContext, admittedJournal, control, mirror, accepted, 1300*time.Millisecond)
	cancelReplay()
	if err != nil || prior != result.outcome {
		t.Fatalf("existing operation could not replay its durable receipt under drain: %+v, %v", prior, err)
	}
	health, err := worker.Status(ctx)
	if err != nil || health.InFlight != 0 {
		t.Fatalf("old command remained in flight after its acknowledged completion: %+v, %v", health, err)
	}
	if entries, err := os.ReadDir(rejectedJournal.Directory); err != nil || len(entries) != 0 {
		t.Fatalf("denied dispatch wrote a command intent: %v, %v", entries, err)
	}
	if replay, err := control.ApplyStop(ctx, command); err != nil || replay != drain {
		t.Fatalf("same drain identity did not return original epoch: %+v, %v", replay, err)
	}
	if current, err := control.ReadSafety(ctx); err != nil || current != drain.State {
		t.Fatalf("drain mode changed after existing work completed: %+v, %v", current, err)
	}
	if current, err := mirror.ReadSafety(ctx); err != nil || current != drain.State {
		t.Fatalf("native FDB drain mode changed after existing work completed: %+v, %v", current, err)
	}
	t.Log("AT-040 native DRAIN_SCHEDULING: 24 denied admission attempts, zero new command intents, prior work completed once at the same drain epoch")
}
