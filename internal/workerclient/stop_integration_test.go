//go:build foundationdb && cgo

package workerclient_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"cryovault/api/workerpb"
	"cryovault/internal/operation"
	"cryovault/internal/safety"
	"cryovault/internal/safety/fdbmirror"
	"cryovault/internal/workerclient"
	"cryovault/internal/workerregistry"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type pauseAfterAccept struct {
	workerclient.ControlStore
	pause func() error
}

func (a pauseAfterAccept) ApplyScopedHalt(ctx context.Context, stop safety.StopCommand, roster []safety.WorkerIdentity) (safety.StopResult, error) {
	accepted, err := a.ControlStore.ApplyScopedHalt(ctx, stop, roster)
	if err != nil {
		return accepted, err
	}
	return accepted, a.pause()
}

func fixtureEtcdProcess(t *testing.T) func(string) error {
	t.Helper()
	fd, err := strconv.Atoi(os.Getenv("CRYOVAULT_TEST_ETCD_FAULT_FD"))
	if err != nil || fd < 3 {
		t.Fatal("use the disposable Worker harness with its private etcd control socket")
	}
	file := os.NewFile(uintptr(fd), "disposable etcd control")
	if file == nil {
		t.Fatal("invalid disposable etcd control socket")
	}
	connection, err := net.FileConn(file)
	_ = file.Close()
	if err != nil {
		t.Fatalf("open disposable etcd control socket: %v", err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	replies := bufio.NewReader(connection)
	return func(action string) error {
		if err := connection.SetDeadline(time.Now().Add(4 * time.Second)); err != nil {
			return err
		}
		if _, err := io.WriteString(connection, action+"\n"); err != nil {
			return err
		}
		reply, err := replies.ReadString('\n')
		if err != nil {
			return err
		}
		if reply != "ok\n" {
			return fmt.Errorf("unexpected disposable etcd control reply: %q", reply)
		}
		return nil
	}
}

type simulatorFixture struct {
	*workerclient.SimulationSession
	socket   string
	process  *exec.Cmd
	finished <-chan struct{}
}

func (s *simulatorFixture) killAndWait(ctx context.Context) error {
	if err := s.process.Process.Kill(); err != nil {
		return err
	}
	select {
	case <-s.finished:
		status := s.process.ProcessState.Sys().(syscall.WaitStatus)
		if status.Signal() != syscall.SIGKILL {
			return fmt.Errorf("expected SIGKILL, got %v", s.process.ProcessState)
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func startSimulation(t *testing.T, ctx context.Context, executable string,
	kind workerpb.DeviceKind, node, worker string, fence safety.Fence) *simulatorFixture {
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
		"--node", node, "--worker", worker, "--incarnation", fence.Incarnation, "--epoch", strconv.FormatUint(fence.Epoch, 10))
	proc.Stdout, proc.Stderr = log, log
	if err := proc.Start(); err != nil {
		log.Close()
		t.Fatal(err)
	}
	finished := make(chan struct{})
	go func() {
		_ = proc.Wait()
		close(finished)
	}()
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
			var session *workerclient.SimulationSession
			session, last = workerclient.OpenSimulation(attempt, socket, kind)
			cancel()
			if last == nil {
				t.Cleanup(func() { _ = session.Close() })
				return &simulatorFixture{SimulationSession: session, socket: socket, process: proc, finished: finished}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	body, _ := os.ReadFile(log.Name())
	t.Fatalf("worker readiness: %v\n%s", last, body)
	return nil
}

func waitInFlight(t *testing.T, parent context.Context, worker *simulatorFixture) {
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
	etcdProcess := fixtureEtcdProcess(t)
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
		workerpb.DeviceKind_DEVICE_KIND_TAPE, "node-a", "tape-worker", running.Fence)
	changer := startSimulation(t, ctx, filepath.Join(bins, "cryo-changer-worker"),
		workerpb.DeviceKind_DEVICE_KIND_CHANGER, "node-b", "changer-worker", running.Fence)
	registry, err := workerregistry.New([]workerregistry.Member{
		{Role: workerpb.DeviceKind_DEVICE_KIND_TAPE, Identity: tape.Identity(), Socket: tape.socket},
		{Role: workerpb.DeviceKind_DEVICE_KIND_CHANGER, Identity: changer.Identity(), Socket: changer.socket},
	})
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := registry.Resolve(ctx, running.Fence)
	if err != nil {
		t.Fatalf("resolve complete private Worker registry: %v", err)
	}
	defer snapshot.Close()
	roster, err := snapshot.Roster()
	if err != nil || len(roster) != 2 {
		t.Fatalf("incomplete scope before stop: %+v, %v", roster, err)
	}
	halt := safety.StopCommand{ID: "queue-halt", Actor: "test-operator", Reason: "simulated worker stop",
		Fence: running.Fence, Target: safety.HaltImmediate}
	cli := os.Getenv("CRYOVAULT_TEST_OPERATOR_CLI")
	haltArgs := []string{"safety", "halt", "--endpoint", endpoint, "--cluster", cluster,
		"--id", halt.ID, "--actor", halt.Actor, "--reason", halt.Reason,
		"--incarnation", halt.Fence.Incarnation, "--epoch", strconv.FormatUint(halt.Fence.Epoch, 10)}
	if cli != "" {
		out, err := exec.CommandContext(ctx, cli, haltArgs...).CombinedOutput()
		if err == nil || !strings.Contains(string(out), "operation denied") {
			t.Fatalf("operator CLI accepted halt without a registered scope: %v, %s", err, out)
		}
		if observed, err := control.ReadSafety(ctx); err != nil || observed != running {
			t.Fatalf("missing-registry rejection changed authority: %+v, %v", observed, err)
		}
	}
	if err := control.RegisterWorkerSessions(ctx, running.Fence, roster); err != nil {
		t.Fatalf("publish the authenticated Worker sessions: %v", err)
	}
	registered, err := control.ReadRegisteredWorkers(ctx)
	if err != nil || len(registered) != len(roster) {
		t.Fatalf("read durable Worker sessions: %+v, %v", registered, err)
	}
	partial := safety.StopCommand{ID: "partial-roster-refused", Actor: "test-operator",
		Reason: "simulate omitted session", Fence: running.Fence, Target: safety.HaltImmediate}
	if _, err := control.ApplyScopedHalt(ctx, partial, roster[:1]); !errors.Is(err, safety.ErrDenied) {
		t.Fatalf("authority accepted a partial Worker registry: %v", err)
	}
	exerciseJournaledInvocation(t, ctx, bins, control, mirror, tape, running.Fence)
	endpoints := snapshot.Endpoints()
	coordinator := workerclient.Coordinator{Control: control, Mirror: mirror}
	admitted := safety.Admission{OperationID: "test-in-flight", Action: safety.Write,
		Fence: running.Fence, Deadline: time.Now().Add(8 * time.Second)}
	active := make(chan error, 1)
	go func() { active <- tape.Invoke(ctx, control, mirror, admitted, 1800*time.Millisecond) }()
	waitInFlight(t, ctx, tape)

	if cli != "" {
		out, err := exec.CommandContext(ctx, cli, haltArgs...).CombinedOutput()
		var receipt safety.StopResult
		if err != nil || json.Unmarshal(out, &receipt) != nil || receipt.Command != halt ||
			receipt.State.Mode != safety.HaltImmediate || receipt.State.Fence.Epoch != running.Fence.Epoch+1 {
			t.Fatalf("operator CLI did not return the scoped halt receipt: %v, %s", err, out)
		}
		accepted, err := control.Inspect(ctx, halt.ID)
		if err != nil || accepted.State != receipt.State || accepted.SessionsSource != "frozen_stop" ||
			len(accepted.Sessions) != 2 {
			t.Fatalf("operator CLI did not freeze both Worker sessions: %+v, %v", accepted, err)
		}
		for _, session := range accepted.Sessions {
			if session.Acknowledgment != nil {
				t.Fatalf("operator CLI manufactured drain evidence: %+v", session)
			}
		}
		if err := safety.Check(ctx, control, mirror, admitted, time.Now); !errors.Is(err, safety.ErrMismatch) {
			t.Fatalf("operator CLI halt did not fence the old RUNNING mirror: %v", err)
		}
		t.Log("operator CLI accepted HALT_IMMEDIATE, froze both C++ sessions and left ACKs pending")
	}
	// Allow for the native etcd CAS before injecting the outage. The
	// coordinator still uses a smaller bounded authority-read window.
	short, stop := context.WithTimeout(ctx, 2500*time.Millisecond)
	// The test launcher pauses its etcd process immediately after the durable
	// scoped HALT. The coordinator, admission, and workers use their real clients.
	faulted := workerclient.Coordinator{Control: pauseAfterAccept{
		ControlStore: control,
		pause:        func() error { return etcdProcess("pause") },
	}, Mirror: mirror}
	initial, err := faulted.Halt(short, halt, roster, endpoints)
	stop()
	if !errors.Is(err, safety.ErrUnavailable) || initial.Mode != safety.HaltImmediate ||
		initial.Fence.Incarnation != running.Fence.Incarnation || initial.Fence.Epoch != running.Fence.Epoch+1 {
		t.Fatalf("reported success before native authority and workers converged: %+v, %v", initial, err)
	}
	staleMirror, err := mirror.ReadSafety(ctx)
	if err != nil || staleMirror != running {
		t.Fatalf("expected the real FDB mirror to remain at its old RUNNING state: %+v, %v", staleMirror, err)
	}
	for _, worker := range []*simulatorFixture{tape, changer} {
		observed, err := worker.Status(ctx)
		if err != nil || !observed.EntranceClosed || observed.Fence != initial.Fence {
			t.Fatalf("worker entrance remained open during native etcd outage: %+v, %v", observed, err)
		}
	}

	late := admitted
	late.OperationID = "queued-after-stop"
	journal := operation.Journal{Directory: t.TempDir()}
	blocked, stopBlocked := context.WithTimeout(ctx, 300*time.Millisecond)
	outcome, err := tape.InvokeJournaled(blocked, journal, control, mirror, late, 10*time.Millisecond)
	stopBlocked()
	if !errors.Is(err, safety.ErrUnavailable) || outcome != (operation.Outcome{}) {
		t.Fatalf("native etcd outage permitted a new dispatch: %+v, %v", outcome, err)
	}
	entries, err := os.ReadDir(journal.Directory)
	if err != nil || len(entries) != 0 {
		t.Fatalf("rejected dispatch created a durable command intent: %v, %v", entries, err)
	}
	conn, err := grpc.NewClient("unix:"+tape.socket, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	raw := workerpb.NewTapeWorkerClient(conn)
	id := tape.Identity()
	probeFence := &workerpb.CommandFence{Incarnation: initial.Fence.Incarnation, Epoch: initial.Fence.Epoch}
	if _, err := raw.SimulateCommand(ctx, &workerpb.SimulateCommandRequest{
		Identity: &workerpb.WorkerIdentity{Node: id.Node, Worker: id.Worker, Session: id.Session}, Fence: probeFence,
		OperationId: "late-direct", DurationMs: 20,
	}); err == nil {
		t.Fatal("worker accepted a direct command after closing its entrance")
	}

	if err := etcdProcess("resume"); err != nil {
		t.Fatalf("resume disposable etcd: %v", err)
	}
	current, err := control.ReadSafety(ctx)
	if err != nil || current != initial {
		t.Fatalf("first stop must remain durable after native etcd resumes: %+v, %v", current, err)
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
	if cli != "" {
		out, err := exec.CommandContext(ctx, cli, haltArgs...).CombinedOutput()
		var receipt safety.StopResult
		if err != nil || json.Unmarshal(out, &receipt) != nil ||
			receipt.Command != halt || receipt.State != initial {
			t.Fatalf("operator CLI replay did not return the original acceptance: %v, %s", err, out)
		}
		now, err := control.ReadSafety(ctx)
		if err != nil || now != observedMirror {
			t.Fatalf("operator CLI replay changed completed stop: %+v, %v", now, err)
		}
	}
	t.Log("native etcd paused after HALT acceptance: two closed Worker entrances, no new journal intent, resumed same-epoch HALTED")
	proof, err := changer.DrainStop(ctx, initial.Fence)
	if err != nil || proof.Worker != changer.Identity() || proof.Fence != initial.Fence || !proof.QueueDrained {
		t.Fatalf("second worker did not retain the stop: %+v, %v", proof, err)
	}
	forged := tape.Identity()
	forged.Session += "-obsolete"
	if _, err := raw.Drain(ctx, &workerpb.DrainRequest{
		Identity: &workerpb.WorkerIdentity{Node: forged.Node, Worker: forged.Worker, Session: forged.Session}, Fence: probeFence,
	}); err == nil {
		t.Fatal("stale worker session produced a drain ACK")
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Fatal(ctx.Err())
	}
	exerciseAuthorizedRecovery(t, ctx, bins, endpoint, cluster, control, mirror, tape, halt.ID, observedMirror)
	t.Run("default-drain-scheduling", func(t *testing.T) {
		exerciseWorkerDrainScheduling(t, db, endpoint, bins)
	})
	t.Run("crashed-worker-retains-unknown", func(t *testing.T) {
		exerciseCrashedWorker(t, db, endpoint, bins)
	})
}

func exerciseJournaledInvocation(t *testing.T, ctx context.Context, bins string, control *safety.EtcdStops, mirror safety.Reader,
	worker *simulatorFixture, fence safety.Fence) {
	t.Helper()
	log := operation.Journal{Directory: t.TempDir()}
	request := safety.Admission{OperationID: "journal-confirmed", Action: safety.Write,
		Fence: fence, Deadline: time.Now().Add(8 * time.Second)}
	for _, invalid := range []struct {
		id       string
		duration time.Duration
	}{
		{"too-long-for-worker", 2001 * time.Millisecond},
		{"journal.valid:worker.invalid", 10 * time.Millisecond},
	} {
		bad := request
		bad.OperationID = invalid.id
		if err := worker.Invoke(ctx, control, mirror, bad, invalid.duration); !errors.Is(err, safety.ErrDenied) {
			t.Fatalf("invalid simulator command reached direct dispatch: %v", err)
		}
		if outcome, err := worker.InvokeJournaled(ctx, log, control, mirror, bad, invalid.duration); !errors.Is(err, safety.ErrDenied) || outcome != (operation.Outcome{}) {
			t.Fatalf("invalid simulator command acquired an intent: %+v, %v", outcome, err)
		}
	}
	if entries, err := os.ReadDir(log.Directory); err != nil || len(entries) != 0 {
		t.Fatalf("client-side dispatch rejections left journal records: %v, %v", entries, err)
	}
	if status, err := worker.Status(ctx); err != nil || status.InFlight != 0 || status.EntranceClosed {
		t.Fatalf("invalid commands changed the queue: %+v, %v", status, err)
	}
	t.Log("Go HAL preflight rejected overlong commands and unsupported IDs before dispatch or journaling")
	first, err := worker.InvokeJournaled(ctx, log, control, mirror, request, 10*time.Millisecond)
	if err != nil || first.State != operation.Succeeded {
		t.Fatalf("record acknowledged Worker command: %+v, %v", first, err)
	}
	// A replay reports the original receipt without requiring a new live
	// admission or reopening an already closed queue.
	request.Deadline = time.Now().Add(-time.Second)
	if again, err := worker.InvokeJournaled(ctx, log, control, mirror, request, 10*time.Millisecond); err != nil || again != first {
		t.Fatalf("replay acknowledged Worker command: %+v, %v", again, err)
	}
	if _, err := worker.InvokeJournaled(ctx, log, control, mirror, request, 11*time.Millisecond); !errors.Is(err, operation.ErrConflict) {
		t.Fatalf("changed command reused an existing identity: %v", err)
	}
	request.OperationID = "journal-response-lost"
	request.Deadline = time.Now().Add(8 * time.Second)
	wire, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := worker.InvokeJournaled(wire, log, control, mirror, request, 850*time.Millisecond)
		result <- err
	}()
	waitInFlight(t, ctx, worker)
	cancel()
	if err := <-result; !errors.Is(err, workerclient.ErrSimulationOutcomeUnknown) {
		t.Fatalf("command with lost RPC result was treated as terminal: %v", err)
	}
	until := time.Now().Add(3 * time.Second)
	for {
		state, err := worker.Status(ctx)
		if err != nil || time.Now().After(until) {
			t.Fatalf("simulated Worker did not complete queued work: %+v, %v", state, err)
		}
		if state.InFlight == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got, err := worker.InvokeJournaled(ctx, log, control, mirror, request, 850*time.Millisecond); got.State != operation.Unknown ||
		!errors.Is(err, workerclient.ErrSimulationOutcomeUnknown) {
		t.Fatalf("ambiguous receipt did not block redispatch: %+v, %v", got, err)
	}
	id := worker.Identity()
	replacement := startSimulation(t, ctx, filepath.Join(bins, "cryo-tape-worker"),
		workerpb.DeviceKind_DEVICE_KIND_TAPE, id.Node, id.Worker, fence)
	if replacement.Identity().Session == id.Session {
		t.Fatal("expected a new Worker process session")
	}
	if got, err := replacement.InvokeJournaled(ctx, log, control, mirror, request, 850*time.Millisecond); got.State != operation.Unknown ||
		!errors.Is(err, workerclient.ErrSimulationOutcomeUnknown) {
		t.Fatalf("new process retried an ambiguous command: %+v, %v", got, err)
	}
}

func exerciseAuthorizedRecovery(t *testing.T, ctx context.Context, bins, endpoint, cluster string,
	control *safety.EtcdStops, mirror *fdbmirror.Mirror, oldWorker *simulatorFixture, stopID string, halted safety.State) {
	t.Helper()
	// These are reviewed fixture claims about simulated sessions. The test
	// never supplies device evidence or operates physical equipment.
	request := safety.RecoveryRequest{
		ID: "recover-stop", StopID: stopID, Scope: cluster, Fence: halted.Fence,
		DeviceSHA256: strings.Repeat("1", 64), UnknownOperationsSHA256: strings.Repeat("2", 64),
		Reason: "simulated workers / 双签 <verified>", ExpiresAt: time.Now().Add(2 * time.Minute).Unix(),
	}
	recoveryCLI := os.Getenv("CRYOVAULT_TEST_RECOVERY_CLI")
	requestJSON, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	grants := make([]safety.RecoverySigner, 0, 2)
	var votes [2]safety.SignedRecoveryVote
	for i, principal := range []string{"reviewer-a", "reviewer-b"} {
		public, private, err := ed25519.GenerateKey(nil)
		if err != nil {
			t.Fatal(err)
		}
		grants = append(grants, safety.RecoverySigner{Principal: principal, Scope: cluster, Key: public})
		payload := safety.RecoveryVotePayload(request, principal)
		if recoveryCLI != "" {
			command := exec.CommandContext(ctx, recoveryCLI, "safety", "recovery-vote-payload", "--principal", principal)
			command.Stdin = bytes.NewReader(requestJSON)
			out, err := command.CombinedOutput()
			if err != nil || !bytes.Equal(out, payload) {
				t.Fatalf("offline signer CLI returned different payload bytes: %v, %q", err, out)
			}
			payload = out
		}
		votes[i] = safety.SignedRecoveryVote{Principal: principal,
			Signature: ed25519.Sign(private, payload)}
	}
	registry, err := json.Marshal(grants)
	if err != nil {
		t.Fatal(err)
	}
	var published map[string]any
	siteGateway(t, ctx, &http.Client{Timeout: time.Second}, endpoint, "/v3/kv/put", map[string][]byte{
		"key": []byte("/cryovault/safety/" + cluster + "/recovery-signers"), "value": registry,
	}, &published)
	run := func(target, action string, proof [2]safety.SignedRecoveryVote, output any) error {
		args := []string{"safety", action, "--endpoint", target, "--cluster", cluster,
			"--fdb-cluster-file", os.Getenv("CRYOVAULT_TEST_FDB_CLUSTER")}
		command := exec.CommandContext(ctx, recoveryCLI, args...)
		if action == "reconcile-recovery" {
			command.Args = append(command.Args, "--recovery-id", request.ID)
		} else {
			data, err := json.Marshal(struct {
				Request safety.RecoveryRequest
				Votes   [2]safety.SignedRecoveryVote
			}{request, proof})
			if err != nil {
				return err
			}
			command.Stdin = bytes.NewReader(data)
		}
		out, err := command.CombinedOutput()
		if err != nil {
			return fmt.Errorf("%s: %w: %s", action, err, out)
		}
		return json.Unmarshal(out, output)
	}
	authorize := func(proof [2]safety.SignedRecoveryVote) error {
		if recoveryCLI == "" {
			_, err := control.AuthorizeRegisteredRecovery(ctx, request, proof, mirror)
			return err
		}
		var permit safety.RecoveryPermit
		if err := run(endpoint, "authorize-recovery", proof, &permit); err != nil {
			return err
		}
		if permit.Request != request {
			return fmt.Errorf("operator CLI returned a different recovery permit")
		}
		return nil
	}
	apply := func() (safety.RecoveryResult, error) {
		if recoveryCLI == "" {
			return control.ApplyRegisteredRecovery(ctx, request, votes, mirror)
		}
		var result safety.RecoveryResult
		err := run(endpoint, "apply-recovery", votes, &result)
		return result, err
	}
	reconcile := func() (safety.State, error) {
		if recoveryCLI == "" {
			return mirror.ReconcileRecovery(ctx, control, request.ID)
		}
		var state safety.State
		err := run(endpoint, "reconcile-recovery", votes, &state)
		return state, err
	}
	if recoveryCLI != "" {
		if _, err := apply(); err == nil {
			t.Fatal("operator CLI applied a missing recovery permit")
		}
		if _, err := reconcile(); err == nil {
			t.Fatal("operator CLI reopened the mirror without a recovery receipt")
		}
	}
	if err := authorize([2]safety.SignedRecoveryVote{votes[0], votes[0]}); err == nil {
		t.Fatal("one principal issued a dual approval")
	}
	if err := authorize(votes); err != nil {
		t.Fatalf("authorize simulated recovery: %v", err)
	}
	inspect := func(wanted string, state safety.State) {
		t.Helper()
		cli := os.Getenv("CRYOVAULT_TEST_OPERATOR_CLI")
		if cli == "" {
			return
		}
		out, err := exec.CommandContext(ctx, cli, "safety", "status", "--endpoint", endpoint,
			"--cluster", cluster, "--recovery-id", request.ID).CombinedOutput()
		var report safety.RecoveryInspection
		if err != nil || json.Unmarshal(out, &report) != nil ||
			report.Request != request || report.AuthorityState != state || report.Status != wanted {
			t.Fatalf("recovery CLI status %s: %v, %s", wanted, err, out)
		}
	}
	inspect("pending", halted)
	if _, err := reconcile(); err == nil {
		t.Fatal("a pending permit was sufficient to recover the FDB mirror")
	}
	if fault := os.Getenv("CRYOVAULT_TEST_ETCD_LOST_RESPONSE_URL"); recoveryCLI != "" && fault != "" {
		var result safety.RecoveryResult
		err := run(fault, "apply-recovery", votes, &result)
		if err == nil || !strings.Contains(err.Error(), "inspect or retry the same signed request") {
			t.Fatalf("operator CLI did not report the ambiguous commit: %+v, %v", result, err)
		}
		persisted, err := control.ReadRecovery(ctx, request.ID)
		if err != nil || persisted.Request != request || persisted.State.Fence.Epoch != halted.Fence.Epoch+1 {
			t.Fatalf("recovery was not committed before the reply was dropped: %+v, %v", persisted, err)
		}
		if current, err := mirror.ReadSafety(ctx); err != nil || current != halted {
			t.Fatalf("an ambiguous recovery commit also reopened FDB: %+v, %v", current, err)
		}
		t.Log("CLI recovery commit reply dropped after native etcd commit; FDB remained HALTED")
	}
	result, err := apply()
	if err != nil || result.Request != request || result.State.Mode != safety.Running ||
		result.State.Fence.Epoch != halted.Fence.Epoch+1 {
		t.Fatalf("commit authorized recovery: %+v, %v", result, err)
	}
	inspect("committed", result.State)
	fresh := safety.Admission{OperationID: "after-recovery", Action: safety.Read, Fence: result.State.Fence,
		Deadline: time.Now().Add(8 * time.Second)}
	if err := safety.Check(ctx, control, mirror, fresh, time.Now); !errors.Is(err, safety.ErrMismatch) {
		t.Fatalf("old FDB HALTED mirror admitted a newly recovered epoch: %v", err)
	}
	if _, err := mirror.ReconcileStop(ctx, control); !errors.Is(err, safety.ErrDenied) {
		t.Fatalf("generic state mirror accepted RUNNING: %v", err)
	}
	for range 2 {
		if got, err := reconcile(); err != nil || got != result.State {
			t.Fatalf("publish and replay verified recovery: %+v, %v", got, err)
		}
	}
	if recoveryCLI != "" {
		if replay, err := apply(); err != nil || replay != result {
			t.Fatalf("operator CLI did not replay the committed recovery after mirror convergence: %+v, %v", replay, err)
		}
		t.Log("operator CLI generated exact offline vote payloads and authorized, applied and reconciled the dual-signed recovery")
	}
	if err := oldWorker.Invoke(ctx, control, mirror, fresh, 12*time.Millisecond); err == nil {
		t.Fatal("an old worker session executed at the recovered epoch")
	}
	newWorker := startSimulation(t, ctx, filepath.Join(bins, "cryo-tape-worker"),
		workerpb.DeviceKind_DEVICE_KIND_TAPE, "node-a", "tape-worker", result.State.Fence)
	if newWorker.Identity() == oldWorker.Identity() {
		t.Fatal("a replacement reused the old worker session")
	}
	old := fresh
	old.Fence = halted.Fence
	if err := newWorker.Invoke(ctx, control, mirror, old, 12*time.Millisecond); !errors.Is(err, safety.ErrMismatch) {
		t.Fatalf("replacement accepted an old dispatch fence: %v", err)
	}
	if err := newWorker.Invoke(ctx, control, mirror, fresh, 12*time.Millisecond); !errors.Is(err, safety.ErrDenied) {
		t.Fatalf("unregistered replacement was admitted: %v", err)
	}
	if err := control.RegisterWorkerSessions(ctx, fresh.Fence, []safety.WorkerIdentity{newWorker.Identity()}); err != nil {
		t.Fatalf("register replacement at the current epoch: %v", err)
	}
	if err := newWorker.Invoke(ctx, control, mirror, fresh, 12*time.Millisecond); err != nil {
		t.Fatalf("replacement command at the synchronized recovery fence: %v", err)
	}
	t.Log("registered two-signer recovery advanced authority and FDB mirror; only the registered replacement could dispatch")
}
