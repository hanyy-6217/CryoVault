//go:build foundationdb && cgo

package workerclient

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"cryovault/api/workerpb"
	"cryovault/internal/safety"
	"cryovault/internal/safety/fdbmirror"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
)

type afterAcceptReadFailure struct{ ControlStore }

func (afterAcceptReadFailure) ReadSafety(context.Context) (safety.State, error) {
	return safety.State{}, safety.ErrUnavailable
}

func startSimulation(t *testing.T, ctx context.Context, executable string,
	kind workerpb.DeviceKind, node, worker string) *SimulationSession {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	sysfs, socket := filepath.Join(dir, "sysfs"), filepath.Join(dir, "worker.sock")
	if err := os.Mkdir(sysfs, 0o700); err != nil {
		t.Fatal(err)
	}
	log, err := os.Create(filepath.Join(dir, "worker.log"))
	if err != nil {
		t.Fatal(err)
	}
	proc := exec.Command(executable, "--socket", socket, "--sysfs", sysfs, "--simulator",
		"--node", node, "--worker", worker, "--incarnation", "scope-inc", "--epoch", "4")
	proc.Stdout, proc.Stderr = log, log
	if err := proc.Start(); err != nil {
		log.Close()
		t.Fatal(err)
	}
	finished := make(chan error, 1)
	go func() { finished <- proc.Wait() }()
	t.Cleanup(func() {
		_ = proc.Process.Signal(syscall.SIGTERM)
		select {
		case <-finished:
		case <-time.After(4 * time.Second):
			_ = proc.Process.Kill()
			<-finished
			t.Error("worker process did not shut down normally")
		}
		_ = log.Close()
	})
	deadline, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	var last error
	for deadline.Err() == nil {
		if _, err := os.Lstat(socket); err == nil {
			attempt, cancel := context.WithTimeout(deadline, 250*time.Millisecond)
			var session *SimulationSession
			session, last = OpenSimulation(attempt, socket, kind)
			cancel()
			if last == nil {
				t.Cleanup(func() { _ = session.Close() })
				return session
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	body, _ := os.ReadFile(log.Name())
	t.Fatalf("worker readiness: %v\n%s", last, body)
	return nil
}

func waitInFlight(t *testing.T, parent context.Context, worker *SimulationSession) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 3*time.Second)
	defer cancel()
	for ctx.Err() == nil {
		state, err := worker.Status(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if state.InFlight == 1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("simulator command did not enter the worker")
}

func TestRealWorkerScopedStop(t *testing.T) {
	file, endpoint, bins := os.Getenv("CRYOVAULT_TEST_FDB_CLUSTER"), os.Getenv("CRYOVAULT_TEST_ETCD_URL"),
		os.Getenv("CRYOVAULT_TEST_WORKER_BIN")
	if file == "" || endpoint == "" || bins == "" {
		t.Skip("use tests.poc_safety.run_go_mirror --worker-bin for the disposable service integration")
	}
	cfg, err := os.ReadFile(file)
	if err != nil || !strings.HasPrefix(string(cfg), "cryovault:poc4@127.0.0.1:") {
		t.Fatalf("expected a disposable loopback FoundationDB cluster: %v", err)
	}
	if err := fdb.APIVersion(740); err != nil {
		t.Fatal(err)
	}
	db, err := fdb.OpenDatabase(file)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const cluster = "worker-integration"
	mirror, err := fdbmirror.New(db, cluster)
	if err != nil {
		t.Fatal(err)
	}
	control, err := safety.NewEtcdStops(endpoint, cluster, &http.Client{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	running, err := control.ReadSafety(ctx)
	if err != nil || running.Mode != safety.Running {
		t.Fatalf("invalid fixture control state: %+v, %v", running, err)
	}
	_, err = db.Transact(func(tr fdb.Transaction) (interface{}, error) {
		tr.Set(fdb.Key(tuple.Tuple{"safety_admission", cluster}.Pack()),
			tuple.Tuple{running.Fence.Incarnation, running.Fence.Epoch, string(running.Mode)}.Pack())
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	tape := startSimulation(t, ctx, filepath.Join(bins, "cryo-tape-worker"),
		workerpb.DeviceKind_DEVICE_KIND_TAPE, "node-a", "tape-worker")
	changer := startSimulation(t, ctx, filepath.Join(bins, "cryo-changer-worker"),
		workerpb.DeviceKind_DEVICE_KIND_CHANGER, "node-b", "changer-worker")
	roster := []safety.WorkerIdentity{tape.Identity(), changer.Identity()}
	endpoints := map[safety.WorkerIdentity]DrainEndpoint{roster[0]: tape, roster[1]: changer}
	coordinator := Coordinator{Control: control, Mirror: mirror}
	admitted := safety.Admission{OperationID: "test-in-flight", Action: safety.Write,
		Fence: running.Fence, Deadline: time.Now().Add(8 * time.Second)}
	active := make(chan error, 1)
	go func() { active <- tape.Invoke(ctx, control, mirror, admitted, 1800*time.Millisecond) }()
	waitInFlight(t, ctx, tape)

	halt := safety.StopCommand{ID: "queue-halt", Actor: "test-operator", Reason: "simulated worker stop",
		Fence: running.Fence, Target: safety.HaltImmediate}
	short, stop := context.WithTimeout(ctx, 450*time.Millisecond)
	// Drop the coordinator's read after etcd has accepted the scoped stop.
	// Real worker endpoints still close and a durable ACK still uses etcd CAS.
	lostRead := Coordinator{Control: afterAcceptReadFailure{ControlStore: control}, Mirror: mirror}
	initial, err := lostRead.Halt(short, halt, roster, endpoints)
	stop()
	if !errors.Is(err, safety.ErrUnavailable) || initial.Mode != safety.HaltImmediate {
		t.Fatalf("reported success before worker queue drained: %+v, %v", initial, err)
	}
	current, err := control.ReadSafety(ctx)
	if err != nil || current != initial {
		t.Fatalf("first stop must remain active: %+v, %v", current, err)
	}
	observed, err := tape.Status(ctx)
	if err != nil || !observed.EntranceClosed || observed.Fence != initial.Fence {
		t.Fatalf("worker entrance was not durably scoped for the life of this process: %+v, %v", observed, err)
	}

	late := admitted
	late.OperationID = "queued-after-stop"
	if err := tape.Invoke(ctx, control, mirror, late, 10*time.Millisecond); err == nil {
		t.Fatal("Go admission sent a command from an old running epoch")
	}
	if _, err := tape.rpc.SimulateCommand(ctx, &workerpb.SimulateCommandRequest{
		Identity: encodeIdentity(tape.Identity()), Fence: encodeFence(initial.Fence),
		OperationId: "late-direct", DurationMs: 20,
	}); err == nil {
		t.Fatal("worker accepted a direct command after closing its entrance")
	}

	if err := <-active; err != nil {
		t.Fatalf("accepted in-flight command failed to reach its safe point: %v", err)
	}
	for range 2 {
		final, err := coordinator.Halt(ctx, halt, roster, endpoints)
		if err != nil || final.Mode != safety.Halted || final.Fence != initial.Fence {
			t.Fatalf("resume the same stop after queue drain: %+v, %v", final, err)
		}
	}
	observedMirror, err := mirror.ReadSafety(ctx)
	if err != nil || observedMirror.Mode != safety.Halted || observedMirror.Fence != initial.Fence {
		t.Fatalf("final stop was not mirrored to FDB: %+v, %v", observedMirror, err)
	}
	proof, err := changer.DrainStop(ctx, initial.Fence)
	if err != nil || proof.Worker != changer.Identity() || proof.Fence != initial.Fence || !proof.QueueDrained {
		t.Fatalf("second worker did not retain the stop: %+v, %v", proof, err)
	}
	forged := tape.Identity()
	forged.Session += "-obsolete"
	if _, err := tape.rpc.Drain(ctx, &workerpb.DrainRequest{
		Identity: encodeIdentity(forged), Fence: encodeFence(initial.Fence),
	}); err == nil {
		t.Fatal("stale worker session produced a drain ACK")
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Fatal(ctx.Err())
	}
}
