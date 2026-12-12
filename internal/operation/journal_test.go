package operation

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"golang.org/x/sys/unix"
)

func request(id, payload string) Intent {
	sum := sha256.Sum256([]byte(payload))
	return Intent{ID: id, Fingerprint: hex.EncodeToString(sum[:])}
}

func TestDurableIntentAndReconciliation(t *testing.T) {
	dir := t.TempDir()
	intent := request("move-1", "node94:changer:7:drive0:epoch17")
	journal := Journal{Directory: dir}
	want := Outcome{State: Unknown}
	if _, err := journal.Lookup(intent); !errors.Is(err, ErrAbsent) {
		t.Fatalf("lookup before recording = %v", err)
	}
	if got, first, err := journal.Begin(intent); err != nil || !first || got != want {
		t.Fatalf("begin = %v, %v, %v", got, first, err)
	}

	// Reopen with only the directory. A crash after accepting intent can
	// leave zero physical commands or an executed command without a result.
	reopened := Journal{Directory: dir}
	if got, first, err := reopened.Begin(intent); err != nil || first || got != want {
		t.Fatalf("unresolved replay would dispatch again: %v, %v, %v", got, first, err)
	}
	changed := request(intent.ID, "node94:changer:7:drive1:epoch17")
	if _, first, err := reopened.Begin(changed); first || !errors.Is(err, ErrConflict) {
		t.Fatalf("changed parameters accepted: %v, %v", first, err)
	}
	if _, err := reopened.Resolve(intent, want); !errors.Is(err, ErrInvalid) {
		t.Fatalf("unverified result accepted: %v", err)
	}
	terminal := Outcome{State: Succeeded, Evidence: "reconcile-1"}
	if got, err := reopened.Resolve(intent, terminal); err != nil || got != terminal {
		t.Fatalf("resolve = %v, %v", got, err)
	}
	if got, err := journal.Resolve(intent, terminal); err != nil || got != terminal {
		t.Fatalf("matching result replay = %v, %v", got, err)
	}
	if got, first, err := journal.Begin(intent); err != nil || first || got != terminal {
		t.Fatalf("terminal replay = %v, %v, %v", got, first, err)
	}
	if _, err := journal.Resolve(intent, Outcome{State: Failed, Evidence: "other-proof"}); !errors.Is(err, ErrConflict) {
		t.Fatalf("conflicting result was not refused: %v", err)
	}
	if got, err := journal.Lookup(intent); err != nil || got != terminal {
		t.Fatalf("terminal result was modified: %v, %v", got, err)
	}
}

func TestConcurrentBeginsAndResolutions(t *testing.T) {
	const attempts = 12
	journal := Journal{Directory: t.TempDir()}
	intent := request("replicate-1", "attempt-A")
	firsts := make(chan bool, attempts)
	start := make(chan struct{})
	var workers sync.WaitGroup
	for i := 0; i < attempts; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			outcome, first, err := journal.Begin(intent)
			if err != nil || outcome.State != Unknown {
				t.Errorf("parallel begin = %v, %v, %v", outcome, first, err)
			}
			firsts <- first
		}()
	}
	close(start)
	workers.Wait()
	close(firsts)
	count := 0
	for first := range firsts {
		if first {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("%d callers received new-intent acknowledgement", count)
	}

	candidates := []Outcome{{State: Succeeded, Evidence: "physical-readback"}, {State: Failed, Evidence: "drive-error"}}
	type resolution struct {
		outcome Outcome
		err     error
	}
	start = make(chan struct{})
	results := make(chan resolution, len(candidates))
	for _, candidate := range candidates {
		go func() {
			<-start
			outcome, err := journal.Resolve(intent, candidate)
			results <- resolution{outcome, err}
		}()
	}
	close(start)
	var winner Outcome
	for range candidates {
		got := <-results
		if got.err == nil {
			if winner != (Outcome{}) {
				t.Fatal("a second distinct outcome was accepted")
			}
			winner = got.outcome
		} else if !errors.Is(got.err, ErrConflict) {
			t.Fatal(got.err)
		}
	}
	if winner == (Outcome{}) {
		t.Fatal("no durable resolution was accepted")
	}
	if stored, err := journal.Lookup(intent); err != nil || stored != winner {
		t.Fatalf("stored outcome = %v, %v, want %v", stored, err, winner)
	}
}

func TestMalformedEvidenceFailsClosed(t *testing.T) {
	journal := Journal{Directory: t.TempDir()}
	for _, id := range []string{"result-symlink", "result-fifo", "result-orphan", "intent-truncated"} {
		t.Run(id, func(t *testing.T) {
			intent := request(id, "immutable")
			if _, first, err := journal.Begin(intent); err != nil || !first {
				t.Fatalf("fixture begin: %v, %v", first, err)
			}
			outcome := Outcome{State: Succeeded, Evidence: "proof"}
			if _, err := journal.Resolve(intent, outcome); err != nil {
				t.Fatal(err)
			}
			result := filepath.Join(journal.Directory, recordName(id, ".result"))
			intentPath := filepath.Join(journal.Directory, recordName(id, ".intent"))
			var err error
			switch id {
			case "result-symlink":
				if err := os.Remove(result); err != nil {
					t.Fatal(err)
				}
				err = os.Symlink(filepath.Base(intentPath), result)
			case "result-orphan":
				err = os.Remove(intentPath)
			case "result-fifo":
				if err := os.Remove(result); err != nil {
					t.Fatal(err)
				}
				err = unix.Mkfifo(result, 0o600)
			case "intent-truncated":
				err = os.WriteFile(intentPath, []byte("{"), 0o600)
			}
			if err != nil {
				t.Fatal(err)
			}
			if _, first, err := journal.Begin(intent); first || !errors.Is(err, ErrCorrupt) {
				t.Fatalf("begin with invalid evidence = %v, %v", first, err)
			}
		})
	}
}

func TestInvalidInputsDoNotCreateRecords(t *testing.T) {
	dir := t.TempDir()
	journal := Journal{Directory: dir}
	for _, intent := range []Intent{request("../escape", "x"), {ID: "move", Fingerprint: "not-a-digest"}} {
		if _, first, err := journal.Begin(intent); first || !errors.Is(err, ErrInvalid) {
			t.Fatalf("invalid input = %v, %v", first, err)
		}
	}
	if _, first, err := (Journal{}).Begin(request("valid", "x")); first || !errors.Is(err, ErrInvalid) {
		t.Fatalf("empty journal path = %v, %v", first, err)
	}
	files, err := os.ReadDir(dir)
	if err != nil || len(files) != 0 {
		t.Fatalf("invalid input left records: %v, %v", files, err)
	}
}

func TestJournalRejectsDirectorySwapDuringReceipt(t *testing.T) {
	parent := t.TempDir()
	dir := filepath.Join(parent, "journal")
	moved := filepath.Join(parent, "moved-journal")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	intent := request("move-swap", "controller:owner-41")
	syncs := 0
	journal := Journal{Directory: dir, sync: func(directory *os.File) error {
		if err := directory.Sync(); err != nil {
			return err
		}
		syncs++
		if syncs == 2 {
			if err := os.Rename(dir, moved); err != nil {
				return err
			}
			return os.Mkdir(dir, 0o700)
		}
		return nil
	}}
	if _, first, err := journal.Begin(intent); first || !errors.Is(err, ErrConflict) {
		t.Fatalf("intent acknowledged after its journal directory moved: %v, %v", first, err)
	}
	if got, err := (Journal{Directory: moved}).Lookup(intent); err != nil || got.State != Unknown {
		t.Fatalf("moved intent lost: %v, %v", got, err)
	}
	if _, err := (Journal{Directory: dir}).Lookup(intent); !errors.Is(err, ErrAbsent) {
		t.Fatalf("replacement directory was modified: %v", err)
	}
}

func TestJournalRejectsRecordSwapDuringReceipt(t *testing.T) {
	dir := t.TempDir()
	intent := request("move-result-swap", "controller:owner-42")
	journal := Journal{Directory: dir}
	if _, first, err := journal.Begin(intent); err != nil || !first {
		t.Fatalf("begin fixture: %v, %v", first, err)
	}
	if _, err := journal.Resolve(intent, Outcome{State: Succeeded, Evidence: "proof-A"}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, recordName(intent.ID, ".result"))
	record, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	journal.sync = func(directory *os.File) error {
		if err := directory.Sync(); err != nil {
			return err
		}
		if err := os.Rename(path, path+".moved"); err != nil {
			return err
		}
		return os.WriteFile(path, record, 0o600)
	}
	if got, err := journal.Lookup(intent); !errors.Is(err, ErrConflict) {
		t.Fatalf("acknowledged result from the swapped inode: %v, %v", got, err)
	}
}
