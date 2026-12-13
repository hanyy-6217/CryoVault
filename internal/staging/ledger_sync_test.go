package staging

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

const (
	syncTestDirectory = "CRYOVAULT_STAGE_SYNC_TEST_DIRECTORY"
	settlementReached = "settlement renamed before directory sync\n"
)

func syncTestOwner(t *testing.T, dir string) (*Budget, BudgetConfig, Request, Blob) {
	t.Helper()
	cfg := syncTestConfig()
	b, err := CreateDurableBudget(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	req := Request{ID: "settle", Tenant: "recall", Class: Recall, Bytes: 30}
	if err := b.Reserve(req); err != nil {
		t.Fatal(err)
	}
	return b, cfg, req, syncTestReceipt()
}

func syncTestConfig() BudgetConfig {
	return BudgetConfig{Capacity: 60, RecoveryReserve: 10, HighWater: 50, LowWater: 20,
		Classes: map[Class]ClassLimit{
			Upload: {Guaranteed: 8, Hard: 30}, Recall: {Guaranteed: 10, Hard: 35},
			Replica: {Guaranteed: 4, Hard: 15},
		}, DefaultTenant: TenantLimit{Bytes: 40, Concurrent: 2}}
}

func syncTestReceipt() Blob {
	return Blob{SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte("abc"))), Size: 3}
}

// Route the first sync through the filesystem for the started intent.
// The second occurs after the settled snapshot's real Renameat succeeds.
func hookSettlementSync(b *Budget, atSettlement func(*os.File) error) {
	calls := 0
	b.ledger.syncDirectory = func(dir *os.File) error {
		calls++
		if calls == 2 {
			return atSettlement(dir)
		}
		return dir.Sync()
	}
}

func readLedgerTestSnapshot(t *testing.T, dir string) budgetSnapshot {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, ledgerName))
	if err != nil {
		t.Fatal(err)
	}
	var snapshot budgetSnapshot
	if err := json.Unmarshal(data, &snapshot); err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func checkReplacedSnapshot(t *testing.T, dir string, req Request, receipt Blob) {
	t.Helper()
	snapshot := readLedgerTestSnapshot(t, dir)
	want := ledgerRecord{Request: req, Receipt: receipt, Started: true, Staged: true}
	if got := snapshot.Reservations[req.ID]; got != want {
		t.Fatalf("new name did not reference settled snapshot: got %+v, want %+v", got, want)
	}
	if data, err := os.ReadFile(filepath.Join(dir, receipt.SHA256)); err != nil || string(data) != "abc" {
		t.Fatalf("the replaced snapshot has no matching published bytes: %q, %v", data, err)
	}
}

func checkResyncedBudget(t *testing.T, dir string, cfg BudgetConfig, req Request, receipt Blob) {
	t.Helper()
	syncCalls := 0
	b, err := openDurableBudget(dir, cfg, false, func(dir *os.File) error {
		syncCalls++
		return dir.Sync()
	})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if syncCalls != 1 {
		t.Fatalf("recovery returned an owner after %d directory syncs, want 1", syncCalls)
	}
	if got := b.Usage().OrdinaryBytes; got != 3 {
		t.Fatalf("recovered charge = %d, want 3", got)
	}
	if err := b.Reserve(req); err != nil {
		t.Fatalf("same reservation could not be replayed: %v", err)
	}
	if got, err := b.StageVerified(req.ID, nil, receipt); got != receipt || err != nil {
		t.Fatalf("settled receipt replay = %+v, %v", got, err)
	}
}

func TestDurableBudgetAfterRenameSyncError(t *testing.T) {
	dir := t.TempDir()
	b, cfg, req, receipt := syncTestOwner(t, dir)
	hookSettlementSync(b, func(*os.File) error { return syscall.EIO })
	if got, err := b.StageVerified(req.ID, strings.NewReader("abc"), receipt); got != (Blob{}) ||
		!errors.Is(err, ErrBudgetLedger) || !errors.Is(err, syscall.EIO) {
		t.Fatalf("unsynced settlement returned %+v, %v", got, err)
	}
	checkReplacedSnapshot(t, dir, req, receipt)
	if err := b.Cancel(req.ID); !errors.Is(err, ErrBudgetLedger) {
		t.Fatalf("unsynced owner permitted a mutation: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}

	if reopened, err := openDurableBudget(dir, cfg, false, func(*os.File) error { return syscall.EIO }); reopened != nil ||
		!errors.Is(err, ErrBudgetLedger) || !errors.Is(err, syscall.EIO) {
		t.Fatalf("failed reopen sync exposed an owner: %v, %v", reopened, err)
	}
	checkResyncedBudget(t, dir, cfg, req, receipt)
}

func TestDurableBudgetSIGKILLAfterRenameBeforeSync(t *testing.T) {
	dir := t.TempDir()
	child := startLedgerSyncChild(t, dir, "TestLedgerSettlementSyncHelper", settlementReached)
	cfg := syncTestConfig()
	receipt := syncTestReceipt()
	req := Request{ID: "settle", Tenant: "recall", Class: Recall, Bytes: 30}
	checkReplacedSnapshot(t, dir, req, receipt)
	killLedgerSyncChild(t, child)
	checkResyncedBudget(t, dir, cfg, req, receipt)
}

func startLedgerSyncChild(t *testing.T, dir, testName, expected string) *exec.Cmd {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+testName+"$")
	child.Env = append(os.Environ(), syncTestDirectory+"="+dir)
	child.Stderr = os.Stderr
	output, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := child.StdinPipe(); err != nil {
		t.Fatal(err)
	}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		_ = child.Wait()
	})
	if line, err := bufio.NewReader(output).ReadString('\n'); line != expected || err != nil {
		t.Fatalf("child did not reach the post-rename barrier: %q, %v", line, err)
	}
	return child
}

func killLedgerSyncChild(t *testing.T, child *exec.Cmd) {
	t.Helper()
	if err := child.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	var exit *exec.ExitError
	if err := child.Wait(); !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatalf("child did not terminate by SIGKILL: %v", err)
	}
}

func holdLedgerSyncChild(t *testing.T, status string) error {
	t.Helper()
	fmt.Print(status)
	var hold [1]byte
	_, err := os.Stdin.Read(hold[:])
	t.Fatalf("crash barrier unexpectedly returned before SIGKILL: %v", err)
	return err
}

func TestLedgerSettlementSyncHelper(t *testing.T) {
	dir := os.Getenv(syncTestDirectory)
	if dir == "" {
		return
	}
	b, _, req, receipt := syncTestOwner(t, dir)
	hookSettlementSync(b, func(*os.File) error {
		return holdLedgerSyncChild(t, settlementReached)
	})
	got, err := b.StageVerified(req.ID, strings.NewReader("abc"), receipt)
	t.Fatalf("settlement returned before SIGKILL: %+v, %v", got, err)
}

func TestDurableBudgetRejectsSnapshotChangesDuringDirectorySync(t *testing.T) {
	for _, phase := range []string{"settlement", "reopen"} {
		for _, fault := range []string{"stale replacement", "identical replacement", "in-place change"} {
			t.Run(phase+"/"+fault, func(t *testing.T) {
				dir := t.TempDir()
				b, cfg, req, receipt := syncTestOwner(t, dir)
				path := filepath.Join(dir, ledgerName)
				stale, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				var settled []byte
				inject := func(directory *os.File) error {
					var err error
					settled, err = os.ReadFile(path)
					if err != nil {
						t.Fatal(err)
					}
					switch fault {
					case "stale replacement", "identical replacement":
						if err := os.Rename(path, path+".displaced"); err != nil {
							t.Fatal(err)
						}
						payload := settled
						if fault == "stale replacement" {
							payload = stale
						}
						if err := os.WriteFile(path, payload, 0o600); err != nil {
							t.Fatal(err)
						}
					case "in-place change":
						altered := strings.Replace(string(settled), receipt.SHA256, strings.Repeat("0", 64), 1)
						if altered == string(settled) {
							t.Fatal("fixture has no settled receipt")
						}
						if err := os.WriteFile(path, []byte(altered), 0o600); err != nil {
							t.Fatal(err)
						}
					}
					return directory.Sync()
				}

				if phase == "settlement" {
					hookSettlementSync(b, inject)
					got, err := b.StageVerified(req.ID, strings.NewReader("abc"), receipt)
					if got != (Blob{}) || !errors.Is(err, ErrBudgetLedger) {
						t.Fatalf("changed settlement snapshot acknowledged: %+v, %v", got, err)
					}
					if err := b.Reserve(req); !errors.Is(err, ErrBudgetLedger) {
						t.Fatalf("owner accepted a mutation after ledger replacement: %v", err)
					}
					if err := b.Close(); err != nil {
						t.Fatal(err)
					}
				} else {
					if got, err := b.StageVerified(req.ID, strings.NewReader("abc"), receipt); err != nil || got != receipt {
						t.Fatalf("prepare settled receipt: %+v, %v", got, err)
					}
					if err := b.Close(); err != nil {
						t.Fatal(err)
					}
					reopened, err := openDurableBudget(dir, cfg, false, inject)
					if reopened != nil {
						reopened.Close()
					}
					if reopened != nil || !errors.Is(err, ErrBudgetLedger) {
						t.Fatalf("changed reopen snapshot produced an owner: %v", err)
					}
				}

				if fault == "in-place change" {
					if err := os.WriteFile(path, settled, 0o600); err != nil {
						t.Fatal(err)
					}
				} else if err := os.Rename(path+".displaced", path); err != nil {
					t.Fatal(err)
				}
				checkReplacedSnapshot(t, dir, req, receipt)
				checkResyncedBudget(t, dir, cfg, req, receipt)
			})
		}
	}
}
