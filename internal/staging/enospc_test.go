package staging_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"cryovault/internal/staging"
	"golang.org/x/sys/unix"
)

const miB = 1 << 20

func TestDurableBudgetNativeENOSPC(t *testing.T) {
	mountpoint := os.Getenv("CRYOVAULT_ENOSPC_TMPFS")
	if mountpoint == "" {
		t.Skip("run tests/staging/native-enospc.sh for a private tmpfs")
	}
	parent := os.Getenv("CRYOVAULT_ENOSPC_PARENT_MNT_NS")
	self, err := os.Readlink("/proc/self/ns/mnt")
	if err != nil || self == "" || parent == "" || self == parent {
		t.Fatalf("refuse to fill a filesystem without a private mount namespace: %q, %q, %v", parent, self, err)
	}
	var fs unix.Statfs_t
	if err := unix.Statfs(mountpoint, &fs); err != nil {
		t.Fatal(err)
	}
	if fs.Type != unix.TMPFS_MAGIC || fs.Blocks*uint64(fs.Bsize) != miB {
		t.Fatalf("refuse to fill filesystem type %#x with %d blocks of %d bytes", fs.Type, fs.Blocks, fs.Bsize)
	}

	for _, tc := range []struct {
		name string
		run  func(*testing.T, string)
	}{
		{"payload write", verifyPayloadENOSPC},
		{"reservation ledger", verifyLedgerENOSPC},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, err := os.MkdirTemp(mountpoint, "cryo-enospc-")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := os.RemoveAll(dir); err != nil {
					t.Error(err)
				}
			})
			tc.run(t, dir)
		})
	}
}

func enospcConfig() staging.BudgetConfig {
	return staging.BudgetConfig{Capacity: 4 * miB, RecoveryReserve: miB, HighWater: 3 * miB, LowWater: miB,
		Classes: map[staging.Class]staging.ClassLimit{
			staging.Upload:  {Guaranteed: miB, Hard: 2 * miB},
			staging.Recall:  {Guaranteed: miB / 2, Hard: miB},
			staging.Replica: {Guaranteed: miB / 2, Hard: miB},
		}, DefaultTenant: staging.TenantLimit{Bytes: 3 * miB, Concurrent: 2}}
}

func verifyPayloadENOSPC(t *testing.T, dir string) {
	cfg := enospcConfig()
	b, err := staging.CreateDurableBudget(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	stageTinyBlob(t, b, "settled", "abc")
	reserve(t, b, "oversized-for-filesystem", "tenant", staging.Upload, 2*miB, nil)
	data := strings.Repeat("p", 2*miB)
	expected := receiptFor(data)
	if got, err := b.StageVerified("oversized-for-filesystem", strings.NewReader(data), expected); got != (staging.Blob{}) ||
		!errors.Is(err, unix.ENOSPC) || errors.Is(err, staging.ErrBudgetLedger) {
		t.Fatalf("expected ENOSPC from payload with a recoverable ledger, got %+v, %v", got, err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}

	b, err = staging.OpenDurableBudget(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	report, err := b.InspectDirectory()
	if err != nil {
		t.Fatal(err)
	}
	if report.Usage.OrdinaryBytes != 2*miB+3 || len(report.Files) != 1 ||
		report.Files[0].Name != abcSHA256 || len(report.Reservations) != 2 ||
		report.Reservations[0].Status != staging.ReservationUncertain ||
		report.Reservations[0].Receipt != expected || report.Reservations[0].Published != staging.PublishedMissing {
		t.Fatalf("unexpected reboot state after payload ENOSPC: %+v", report)
	}
	if err := b.Cancel("oversized-for-filesystem"); !errors.Is(err, staging.ErrReleaseEvidence) {
		t.Fatalf("cancellation released an uncertain reservation: %v", err)
	}
	noRead := &onRead{beforeRead: func() { t.Fatal("uncertain retry consumed its input") }}
	if _, err := b.StageVerified("oversized-for-filesystem", noRead, expected); !errors.Is(err, staging.ErrReservationUncertain) {
		t.Fatalf("unexpected retry response: %v", err)
	}
	if got, err := b.StageVerified("settled", nil, receiptFor("abc")); got != receiptFor("abc") || err != nil {
		t.Fatalf("settled receipt failed replay: %+v, %v", got, err)
	}
	stageTinyBlob(t, b, "independent", "later")
	if got := b.Usage().OrdinaryBytes; got != 2*miB+3+5 {
		t.Fatalf("independent writes changed uncertain charge: %d", got)
	}
}

func stageTinyBlob(t *testing.T, b *staging.Budget, id, data string) {
	t.Helper()
	expected := receiptFor(data)
	reserve(t, b, id, "tenant", staging.Recall, expected.Size, nil)
	if got, err := b.StageVerified(id, strings.NewReader(data), expected); got != expected || err != nil {
		t.Fatalf("stage %q: %+v, %v", id, got, err)
	}
}

func verifyLedgerENOSPC(t *testing.T, dir string) {
	cfg := enospcConfig()
	b, err := staging.CreateDurableBudget(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	reserve(t, b, "prior", "tenant", staging.Recall, 64, nil)

	// Fill only the private tmpfs and verify that the kernel has no free
	// data blocks before the next reservation reaches ledger persistence.
	filler := filepath.Join(dir, "test-capacity-filler")
	if err := os.WriteFile(filler, bytes.Repeat([]byte{1}, miB), 0o600); !errors.Is(err, unix.ENOSPC) {
		t.Fatalf("private tmpfs filler must reach ENOSPC, got %v", err)
	}
	var fs unix.Statfs_t
	if err := unix.Statfs(dir, &fs); err != nil || fs.Bavail != 0 {
		t.Fatalf("private tmpfs still has %d blocks available: %v", fs.Bavail, err)
	}
	request := staging.Request{ID: "failed-admit", Tenant: "tenant", Class: staging.Recall, Bytes: 64}
	if err := b.Reserve(request); !errors.Is(err, staging.ErrBudgetLedger) || !errors.Is(err, unix.ENOSPC) {
		t.Fatalf("admission failed to report native ledger ENOSPC: %v", err)
	}
	if err := b.Cancel("prior"); !errors.Is(err, staging.ErrBudgetLedger) {
		t.Fatalf("ledger failure allowed release of existing capacity: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filler); err != nil {
		t.Fatal(err)
	}

	b, err = staging.OpenDurableBudget(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if got := b.Usage().OrdinaryBytes; got != 64 {
		t.Fatalf("failed admission changed the durable prior charge: %d", got)
	}
	if _, err := b.StageVerified(request.ID, strings.NewReader("abc"), receiptFor("abc")); !errors.Is(err, staging.ErrNoReservation) {
		t.Fatalf("unsynced admission became usable after reopen: %v", err)
	}
	if err := b.Reserve(request); err != nil {
		t.Fatalf("capacity restoration did not permit the same ID to be admitted: %v", err)
	}
}
