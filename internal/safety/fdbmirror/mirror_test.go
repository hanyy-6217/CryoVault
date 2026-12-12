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

func TestMirrorTuple(t *testing.T) {
	for _, epoch := range []uint64{0, 1, math.MaxInt64, math.MaxUint64} {
		want := safety.State{Fence: safety.Fence{Incarnation: "inc-a", Epoch: epoch}, Mode: safety.HaltImmediate}
		if got, err := decode(encode(want)); err != nil || got != want {
			t.Fatalf("epoch %d round trip: %+v, %v", epoch, got, err)
		}
	}
	for _, raw := range [][]byte{
		nil, {0xff}, tuple.Tuple{"a", nil, "RUNNING"}.Pack(),
		tuple.Tuple{"a", -1, "RUNNING"}.Pack(), tuple.Tuple{"a", 0, "UNKNOWN"}.Pack(),
	} {
		if _, err := decode(raw); err == nil {
			t.Fatalf("accepted malformed mirror %x", raw)
		}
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
	halt, err := control.ApplyStop(ctx, safety.StopCommand{ID: "request-halt", Actor: "test",
		Reason: "verify escalation", Fence: drain.State.Fence, Target: safety.HaltImmediate})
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

	// HALTED produced by the scoped confirmation protocol retains the same fence.
	halted := halt.State
	halted.Mode = safety.Halted
	if got, err := mirror.ReconcileStop(ctx, fixedAuthority(halted)); err != nil || got != halted {
		t.Fatalf("mirror final stop without epoch change: %+v, %v", got, err)
	}
	if _, err := mirror.ReconcileStop(ctx, control); !errors.Is(err, safety.ErrConflict) {
		t.Fatalf("accepted same-epoch regression to HALT_IMMEDIATE: %v", err)
	}
	dead, release := context.WithCancel(ctx)
	release()
	if _, err := mirror.ReadSafety(dead); !errors.Is(err, context.Canceled) {
		t.Fatalf("expired FDB read did not stop: %v", err)
	}
}
