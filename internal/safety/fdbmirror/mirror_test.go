//go:build foundationdb && cgo

package fdbmirror

import (
	"context"
	"errors"
	"math"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"cryovault/internal/safety"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
)

type fixedAuthority safety.State

func (authority fixedAuthority) ReadSafety(context.Context) (safety.State, error) {
	return safety.State(authority), nil
}

type fixedRecovery safety.RecoveryResult

func (result fixedRecovery) ReadRecovery(context.Context, string) (safety.RecoveryResult, error) {
	return safety.RecoveryResult(result), nil
}

func TestMirrorTuple(t *testing.T) {
	for _, epoch := range []uint64{0, 1, math.MaxInt64, math.MaxUint64} {
		want := safety.State{Fence: safety.Fence{Incarnation: "inc-a", Epoch: epoch}, Mode: safety.HaltImmediate}
		if got, err := decode(encode(want)); err != nil || got != want {
			t.Fatalf("epoch %d round trip: %+v, %v", epoch, got, err)
		}
	}
	for _, raw := range [][]byte{
		nil, {0xff}, {0x02}, {0x15}, tuple.Tuple{"a", nil, "RUNNING"}.Pack(),
		tuple.Tuple{"a", -1, "RUNNING"}.Pack(), tuple.Tuple{"a", 0, "UNKNOWN"}.Pack(),
	} {
		if _, err := decode(raw); err == nil {
			t.Fatalf("accepted malformed mirror %x", raw)
		}
	}
	golden := encode(safety.State{Fence: safety.Fence{Incarnation: "golden", Epoch: 88}, Mode: safety.Halted})
	for end := 0; end < len(golden); end++ {
		if _, err := decode(golden[:end]); err == nil {
			t.Fatalf("accepted a tuple truncated at byte %d", end)
		}
	}
}

func TestMirrorRequiresDatabaseHandle(t *testing.T) {
	if _, err := New(fdb.Database{}, "valid-identity"); err == nil {
		t.Fatal("constructed mirror without a native database handle")
	}
}

func TestRealSafetyMirror(t *testing.T) {
	file, endpoint := os.Getenv("CRYOVAULT_TEST_FDB_CLUSTER"), os.Getenv("CRYOVAULT_TEST_ETCD_URL")
	if file == "" || endpoint == "" {
		t.Skip("use tests.poc_safety.run_go_mirror on disposable FDB and etcd")
	}
	clusterFile, err := os.ReadFile(file)
	if err != nil || !strings.HasPrefix(string(clusterFile), "cryovault:poc4@127.0.0.1:") {
		t.Fatalf("unexpected cluster file: %v", err)
	}
	if err := fdb.APIVersion(740); err != nil {
		t.Fatal(err)
	}
	db, err := fdb.OpenDatabase(file)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mirror, err := New(db, "mirror-integration")
	if err != nil {
		t.Fatal(err)
	}
	control, err := safety.NewEtcdStops(endpoint, "mirror-integration", &http.Client{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := mirror.ReadSafety(ctx); !errors.Is(err, safety.ErrUnavailable) {
		t.Fatalf("absent FDB mirror: %v", err)
	}
	running, err := control.ReadSafety(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mirror.ReconcileStop(ctx, control); !errors.Is(err, safety.ErrDenied) {
		t.Fatalf("RUNNING bootstrap through stop reconciler: %v", err)
	}
	tr, done, err := mirror.transaction(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer done()
	tr.Set(mirror.key, encode(running))
	if err := tr.Commit().Get(); err != nil {
		t.Fatal(err)
	}

	ticket := safety.Admission{OperationID: "dispatch", Action: safety.Read, Fence: running.Fence, Deadline: time.Now().Add(time.Minute)}
	if err := safety.Check(ctx, control, mirror, ticket, time.Now); err != nil {
		t.Fatalf("running admission: %v", err)
	}
	roster := []safety.WorkerIdentity{
		{Node: "node-a", Worker: "tape", Session: "session-a"},
		{Node: "node-b", Worker: "tape", Session: "session-b"},
	}
	if err := control.RegisterWorkerSessions(ctx, running.Fence, roster); err != nil {
		t.Fatal(err)
	}
	drain, err := control.ApplyStop(ctx, safety.StopCommand{ID: "request-drain", Actor: "test",
		Reason: "verify stale mirror", Fence: running.Fence, Target: safety.DrainScheduling})
	if err != nil {
		t.Fatal(err)
	}
	if err := safety.Check(ctx, control, mirror, ticket, time.Now); !errors.Is(err, safety.ErrMismatch) {
		t.Fatalf("old mirror admitted a request: %v", err)
	}
	if got, err := mirror.ReconcileStop(ctx, control); err != nil || got != drain.State {
		t.Fatalf("mirror drain: %+v, %v", got, err)
	}

	olderWriter, abortWriter, err := mirror.transaction(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer abortWriter()
	if _, err = mirror.read(olderWriter); err != nil {
		t.Fatal(err)
	}
	olderWriter.Set(mirror.key, encode(drain.State))
	command := safety.StopCommand{ID: "request-halt", Actor: "test",
		Reason: "verify escalation", Fence: drain.State.Fence, Target: safety.HaltImmediate}
	halt, err := control.ApplyScopedHalt(ctx, command, roster)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if got, err := mirror.ReconcileStop(ctx, control); err != nil || got != halt.State {
			t.Fatalf("mirror halt and retry: %+v, %v", got, err)
		}
	}
	var conflict fdb.Error
	if err := olderWriter.Commit().Get(); !errors.As(err, &conflict) || conflict.Code != 1020 {
		t.Fatalf("old writer did not conflict: %v", err)
	}
	if _, err := mirror.ReconcileStop(ctx, fixedAuthority(drain.State)); !errors.Is(err, safety.ErrConflict) {
		t.Fatalf("accepted old stop: %v", err)
	}
	foreign := halt.State
	foreign.Fence = safety.Fence{Incarnation: "other-cluster", Epoch: 9}
	if _, err := mirror.ReconcileStop(ctx, fixedAuthority(foreign)); !errors.Is(err, safety.ErrConflict) {
		t.Fatalf("accepted foreign incarnation: %v", err)
	}

	for i, worker := range roster {
		if err := control.AcknowledgeStop(ctx, command.ID, safety.Confirmation{
			Worker: worker, Fence: halt.State.Fence, QueueDrained: true,
		}); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			if state, err := control.FinalizeHalt(ctx, command.ID, halt.State.Fence); err == nil || state.Mode == safety.Halted {
				t.Fatalf("finalized without the second worker: %+v, %v", state, err)
			}
		}
	}
	halted, err := control.FinalizeHalt(ctx, command.ID, halt.State.Fence)
	if err != nil || halted.Mode != safety.Halted || halted.Fence != halt.State.Fence {
		t.Fatalf("real etcd finalization: %+v, %v", halted, err)
	}
	if got, err := mirror.ReconcileStop(ctx, control); err != nil || got != halted {
		t.Fatalf("mirror final stop without epoch change: %+v, %v", got, err)
	}
	if _, err := mirror.ReconcileStop(ctx, fixedAuthority(halt.State)); !errors.Is(err, safety.ErrConflict) {
		t.Fatalf("accepted same-epoch regression to HALT_IMMEDIATE: %v", err)
	}
	dead, release := context.WithCancel(ctx)
	release()
	if _, err := mirror.ReadSafety(dead); !errors.Is(err, context.Canceled) {
		t.Fatalf("expired FDB read did not stop: %v", err)
	}
	testAtomicRecoveryAudit(t, ctx, mirror, halted, command.ID)
}

func testAtomicRecoveryAudit(t *testing.T, ctx context.Context, mirror *Mirror, halted safety.State, stopID string) {
	t.Helper()
	receipt := safety.RecoveryResult{
		Request: safety.RecoveryRequest{ID: "recovery-test", StopID: stopID, Scope: "mirror-integration", Fence: halted.Fence},
		State: safety.State{Fence: safety.Fence{Incarnation: halted.Fence.Incarnation, Epoch: halted.Fence.Epoch + 1},
			Mode: safety.Running},
	}
	wrongScope := receipt
	wrongScope.Request.Scope = "other"
	if _, err := mirror.ReconcileRecovery(ctx, fixedRecovery(wrongScope), receipt.Request.ID); !errors.Is(err, safety.ErrMismatch) {
		t.Fatalf("accepted a recovery from another cluster: %v", err)
	}
	for range 2 {
		got, err := mirror.ReconcileRecovery(ctx, fixedRecovery(receipt), receipt.Request.ID)
		if err != nil || got != receipt.State {
			t.Fatalf("atomic publish or exact recovery replay: %+v, %v", got, err)
		}
	}
	changed := receipt
	changed.Request.Reason = "different recovery reason"
	if _, err := mirror.ReconcileRecovery(ctx, fixedRecovery(changed), receipt.Request.ID); !errors.Is(err, safety.ErrConflict) {
		t.Fatalf("running mirror accepted a changed receipt: %v", err)
	}
	later := safety.State{Fence: safety.Fence{Incarnation: halted.Fence.Incarnation, Epoch: halted.Fence.Epoch + 2},
		Mode: safety.HaltImmediate}
	if _, err := mirror.ReconcileStop(ctx, fixedAuthority(later)); err != nil {
		t.Fatal(err)
	}
	if _, err := mirror.ReconcileRecovery(ctx, fixedRecovery(receipt), receipt.Request.ID); !errors.Is(err, safety.ErrConflict) {
		t.Fatalf("old recovery regressed a later stop: %v", err)
	}
}
