package workerregistry_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"cryovault/internal/workerclient"
	"cryovault/internal/workerregistry"
)

type process struct {
	cmd  *exec.Cmd
	done chan struct{}
	err  error
}

func (p *process) stop(t *testing.T) {
	t.Helper()
	select {
	case <-p.done:
	default:
		_ = p.cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-p.done:
		case <-time.After(5 * time.Second):
			_ = p.cmd.Process.Kill()
			<-p.done
			t.Error("Worker failed to shut down gracefully")
		}
	}
	if p.err != nil {
		t.Errorf("Worker exited unsuccessfully: %v", p.err)
	}
}

func realMember(t *testing.T, binaries string, member workerregistry.Member) (workerregistry.Member, *process) {
	t.Helper()
	name := "cryo-tape-worker"
	if member.Role == changerRole {
		name = "cryo-changer-worker"
	}
	log, err := os.CreateTemp(filepath.Dir(member.Socket), "worker-log-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	sysfs, err := os.MkdirTemp(filepath.Dir(member.Socket), "sysfs-")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(filepath.Join(binaries, name), "--socket", member.Socket, "--sysfs", sysfs, "--simulator",
		"--node", member.Identity.Node, "--worker", member.Identity.Worker,
		"--incarnation", current.Incarnation, "--epoch", strconv.FormatUint(current.Epoch, 10))
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	worker := &process{cmd: cmd, done: make(chan struct{})}
	go func() {
		worker.err = cmd.Wait()
		close(worker.done)
	}()
	t.Cleanup(func() { worker.stop(t) })

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	var last error
	for ctx.Err() == nil {
		check, end := context.WithTimeout(ctx, 250*time.Millisecond)
		session, err := workerclient.OpenSimulation(check, member.Socket, member.Role)
		end()
		if err == nil {
			identity := session.Identity()
			_ = session.Close()
			if identity.Node != member.Identity.Node || identity.Worker != member.Identity.Worker {
				t.Fatal("supervisor bootstrap observed the wrong Worker identity")
			}
			// The test launches and owns this process. Use the observed exact
			// session as the trusted supervisor's pinned expected identity.
			member.Identity = identity
			return member, worker
		}
		last = err
		select {
		case <-ticker.C:
		case <-worker.done:
			body, _ := os.ReadFile(log.Name())
			t.Fatalf("Worker exited before health: %v\n%s", worker.err, body)
		case <-ctx.Done():
		}
	}
	body, _ := os.ReadFile(log.Name())
	t.Fatalf("Worker failed to report health: %v\n%s", last, body)
	return workerregistry.Member{}, nil
}

func TestRealCPPWorkersWithConfiguredRegistry(t *testing.T) {
	binaries := os.Getenv("CRYOVAULT_TEST_WORKER_BIN")
	if binaries == "" {
		t.Skip("set CRYOVAULT_TEST_WORKER_BIN to built C++ Worker binaries")
	}
	tape, changer := configured(t)
	tape, worker := realMember(t, binaries, tape)
	changer, _ = realMember(t, binaries, changer)
	registry := setup(t, changer, tape)

	snapshot, err := registry.Resolve(t.Context(), current)
	if err != nil {
		t.Fatal(err)
	}
	roster, err := snapshot.Roster()
	if err != nil || len(roster) != 2 || roster[0] != tape.Identity || roster[1] != changer.Identity ||
		len(snapshot.Endpoints()) != 2 {
		t.Fatalf("both exact C++ Worker sessions are required: %+v (%v)", roster, err)
	}
	if err := snapshot.Close(); err != nil {
		t.Fatal(err)
	}

	worker.stop(t)
	assertIncomplete := func(expected workerregistry.Status) {
		t.Helper()
		result, err := registry.Resolve(t.Context(), current)
		if !errors.Is(err, workerregistry.ErrIncomplete) || result == nil ||
			result.Observations()[0].Status != expected || result.Observations()[1].Status != workerregistry.Ready ||
			result.Endpoints() != nil {
			t.Fatalf("old session must stay in the roster diagnostics: %+v (%v)", result, err)
		}
		if roster, err := result.Roster(); roster != nil || !errors.Is(err, workerregistry.ErrIncomplete) {
			t.Fatalf("incomplete roster was eligible for stop: %+v (%v)", roster, err)
		}
	}
	assertIncomplete(workerregistry.Missing)
	replacement, _ := realMember(t, binaries, tape)
	if replacement.Identity.Session == tape.Identity.Session {
		t.Fatal("restarted Worker reused its process session")
	}
	assertIncomplete(workerregistry.IdentityMismatch)
}
