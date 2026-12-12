package staging_test

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"cryovault/internal/staging"
)

func checkRestartDirectoryReport(t *testing.T, dir string, b *staging.Budget, pending []byte) {
	t.Helper()
	// Fixture-only entries with no live ledger record. The real .incoming-*
	// is left by the killed process; the audit must leave all entries intact.
	unclaimed, err := staging.Store(dir, strings.NewReader("unclaimed"))
	if err != nil {
		t.Fatal(err)
	}
	const snapshotCandidate = ".budget-tmp-unclaimed"
	if err := os.WriteFile(filepath.Join(dir, snapshotCandidate), []byte("incomplete"), 0o600); err != nil {
		t.Fatal(err)
	}
	before := directoryContents(t, dir)
	report, err := b.InspectDirectory()
	if err != nil {
		t.Fatal(err)
	}
	want := []staging.ReservationObservation{
		{Request: staging.Request{ID: "cancelled", Tenant: "settled", Class: staging.Upload, Bytes: 1},
			Status: staging.ReservationClosed},
		{Request: staging.Request{ID: "pending", Tenant: "pending", Class: staging.Recall, Bytes: 30},
			Status: staging.ReservationUncertain, ChargedBytes: 30, Receipt: receiptFor("partial rest"),
			Published: staging.PublishedMissing},
		{Request: staging.Request{ID: "settled", Tenant: "settled", Class: staging.Upload, Bytes: 20},
			Status: staging.ReservationSettled, ChargedBytes: 3, Receipt: receiptFor("abc"),
			Published: staging.PublishedVerified},
		{Request: staging.Request{ID: "unused", Tenant: "replica", Class: staging.Replica, Bytes: 9},
			Status: staging.ReservationReserved, ChargedBytes: 9},
	}
	if report.Usage != b.Usage() || !reflect.DeepEqual(report.Reservations, want) {
		t.Fatalf("unexpected reopened reservation report: %+v", report)
	}
	observed := make(map[staging.FileStatus]staging.FileObservation)
	for _, file := range report.Files {
		observed[file.Status] = file
	}
	candidate := observed[staging.FilePayloadCandidate]
	if len(report.Files) != 4 || !candidate.Regular || candidate.Size != int64(len(pending)) ||
		before[candidate.Name] != string(pending) ||
		observed[staging.FileReferencedBlob].Name != abcSHA256 ||
		observed[staging.FileUnclaimedBlob].Name != unclaimed.SHA256 ||
		observed[staging.FileLedgerCandidate].Name != snapshotCandidate {
		t.Fatalf("unexpected reopened file report: %+v", report.Files)
	}
	second, err := b.InspectDirectory()
	if err != nil || !reflect.DeepEqual(second, report) {
		t.Fatalf("repeat inspection changed observations: %+v, %v", second, err)
	}
	if !reflect.DeepEqual(directoryContents(t, dir), before) {
		t.Fatal("inspection changed directory entries, payload, or ledger")
	}
}

func directoryContents(t *testing.T, dir string) map[string]string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	files := make(map[string]string, len(entries))
	for _, entry := range entries {
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		files[entry.Name()] = string(data)
	}
	return files
}

func TestDurableBudgetInspectionRequiresQuiescenceAndChecksDigest(t *testing.T) {
	dir := t.TempDir()
	b, err := staging.CreateDurableBudget(dir, durableConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	reserve(t, b, "settled", "pending", staging.Recall, 30, nil)
	source := &onRead{Reader: strings.NewReader("abc"), beforeRead: func() {
		if report, err := b.InspectDirectory(); !errors.Is(err, staging.ErrReservationBusy) ||
			len(report.Reservations) != 0 || len(report.Files) != 0 {
			t.Fatalf("inspection exposed an active write: %+v, %v", report, err)
		}
	}}
	receipt := receiptFor("abc")
	if _, err := b.StageVerified("settled", source, receipt); err != nil {
		t.Fatal(err)
	}
	// Equal-length corruption must be found by the digest check and must
	// keep the operation settled and the original capacity charge in place.
	if err := os.WriteFile(filepath.Join(dir, receipt.SHA256), []byte("bad"), 0o600); err != nil {
		t.Fatal(err)
	}
	report, err := b.InspectDirectory()
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Reservations) != 1 || report.Reservations[0].Published != staging.PublishedUnverified ||
		report.Reservations[0].Status != staging.ReservationSettled || report.Reservations[0].ChargedBytes != 3 {
		t.Fatalf("inspection treated corrupt bytes as verified or updated the charge: %+v", report)
	}
}
