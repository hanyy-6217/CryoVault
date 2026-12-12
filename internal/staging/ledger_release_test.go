package staging

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const releaseReached = "release renamed before directory sync\n"

func releaseTestInputs() (BudgetConfig, Request, Blob) {
	cfg := syncTestConfig()
	cfg.Tenants = map[string]TenantLimit{"recovering": {Bytes: 30, Concurrent: 1}}
	abandoned := Request{ID: "abandoned", Tenant: "recovering", Class: Recall, Bytes: 30}
	return cfg, abandoned, releaseTestReceipt("complete payload")
}

func releaseTestReceipt(data string) Blob {
	return Blob{SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(data))), Size: int64(len(data))}
}

func writeReleaseTestBlob(t *testing.T, b *Budget, req Request, data string) Blob {
	t.Helper()
	if err := b.Reserve(req); err != nil {
		t.Fatal(err)
	}
	expected := releaseTestReceipt(data)
	if got, err := b.StageVerified(req.ID, strings.NewReader(data), expected); got != expected || err != nil {
		t.Fatalf("could not publish %q: %+v, %v", req.ID, got, err)
	}
	return expected
}

func TestDurableBudgetRetainsReleasedIDAfterOwnerLoss(t *testing.T) {
	dir := t.TempDir()
	cfg, abandoned, failedReceipt := releaseTestInputs()
	initial, err := CreateDurableBudget(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer initial.Close()
	const liveID = "live"
	liveReceipt := writeReleaseTestBlob(t, initial, Request{ID: liveID, Tenant: "owner", Class: Recall, Bytes: 3}, "abc")
	if err := initial.Reserve(abandoned); err != nil {
		t.Fatal(err)
	}
	if got, err := initial.StageVerified(abandoned.ID, strings.NewReader("partial"), failedReceipt); got != (Blob{}) ||
		!errors.Is(err, ErrBlobMismatch) {
		t.Fatalf("interrupted write returned %+v, %v", got, err)
	}
	if err := initial.Close(); err != nil {
		t.Fatal(err)
	}

	child := startLedgerSyncChild(t, dir, "TestLedgerReleaseSyncHelper", releaseReached)
	snapshot := readLedgerTestSnapshot(t, dir)
	want := ledgerRecord{Request: abandoned, Receipt: failedReceipt, Started: true, Closed: true}
	if got := snapshot.Reservations[abandoned.ID]; got != want {
		t.Fatalf("release snapshot lost the receipt or tombstone: %+v", got)
	}
	replacement := Request{ID: "replacement", Tenant: abandoned.Tenant, Class: Recall, Bytes: abandoned.Bytes}
	if err := initial.Reserve(replacement); !errors.Is(err, ErrBudgetClosed) {
		t.Fatalf("stale owner could change the new owner's ledger: %v", err)
	}
	if candidate, err := OpenDurableBudget(dir, cfg); !errors.Is(err, ErrBudgetOwned) {
		t.Fatalf("new process lost exclusivity before release acknowledgement: %v, %v", candidate, err)
	}
	killLedgerSyncChild(t, child)

	syncs := 0
	recovered, err := openDurableBudget(dir, cfg, false, func(dir *os.File) error {
		syncs++
		return dir.Sync()
	})
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	if got := recovered.Usage().OrdinaryBytes; syncs != 1 || got != 3 {
		t.Fatalf("reopen returned %d charged bytes after %d directory syncs", got, syncs)
	}
	ledger := filepath.Join(dir, ledgerName)
	before, err := os.Stat(ledger)
	if err != nil {
		t.Fatal(err)
	}
	if err := recovered.ConfirmReleased(abandoned.ID); err != nil {
		t.Fatalf("release replay failed: %v", err)
	}
	after, err := os.Stat(ledger)
	if err != nil || !os.SameFile(before, after) {
		t.Fatalf("release replay rewrote the recovered snapshot: %v", err)
	}

	replacementReceipt := writeReleaseTestBlob(t, recovered, replacement, "later")
	if err := recovered.Close(); err != nil {
		t.Fatal(err)
	}
	final, err := OpenDurableBudget(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer final.Close()
	if err := final.Reserve(abandoned); !errors.Is(err, ErrReservationClosed) {
		t.Fatalf("repeated reopen allowed reuse of the released ID: %v", err)
	}
	if _, err := final.StageVerified(abandoned.ID, nil, failedReceipt); !errors.Is(err, ErrReservationClosed) {
		t.Fatalf("old write could be replayed: %v", err)
	}
	if got := final.Usage().OrdinaryBytes; got != liveReceipt.Size+replacementReceipt.Size {
		t.Fatalf("repeated restart changed live charges: %d", got)
	}
	for id, expected := range map[string]Blob{liveID: liveReceipt, replacement.ID: replacementReceipt} {
		if got, err := final.StageVerified(id, nil, expected); got != expected || err != nil {
			t.Fatalf("replay of %q after another reopen returned %+v, %v", id, got, err)
		}
	}
}

func TestLedgerReleaseSyncHelper(t *testing.T) {
	dir := os.Getenv(syncTestDirectory)
	if dir == "" {
		return
	}
	cfg, abandoned, receipt := releaseTestInputs()
	b, err := OpenDurableBudget(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	report, err := b.InspectDirectory()
	if err != nil {
		t.Fatal(err)
	}
	// The isolated short-input fixture leaves no data for this operation.
	// The only file belongs to the other live, settled reservation.
	if report.Usage.OrdinaryBytes != 33 || len(report.Reservations) != 2 ||
		report.Reservations[0] != (ReservationObservation{Request: abandoned, Status: ReservationUncertain,
			ChargedBytes: 30, Receipt: receipt, Published: PublishedMissing}) ||
		len(report.Files) != 1 || report.Files[0].Status != FileReferencedBlob ||
		report.Files[0].Name != releaseTestReceipt("abc").SHA256 {
		t.Fatalf("missing fixture evidence to release uncertain bytes: %+v", report)
	}
	b.ledger.syncDirectory = func(*os.File) error { return holdLedgerSyncChild(t, releaseReached) }
	t.Fatalf("release returned before SIGKILL: %v", b.ConfirmReleased(abandoned.ID))
}
