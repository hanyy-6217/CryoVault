package staging_test

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"cryovault/internal/staging"
)

func budgetConfig() staging.BudgetConfig {
	return staging.BudgetConfig{
		Capacity: 120, RecoveryReserve: 20, HighWater: 100, LowWater: 60,
		Classes: map[staging.Class]staging.ClassLimit{
			staging.Upload:  {Guaranteed: 30, Hard: 75},
			staging.Recall:  {Guaranteed: 20, Hard: 60},
			staging.Replica: {Guaranteed: 10, Hard: 45},
		},
		DefaultTenant: staging.TenantLimit{Bytes: 100, Concurrent: 8},
	}
}

func mustBudget(t *testing.T, dir string, cfg staging.BudgetConfig) *staging.Budget {
	t.Helper()
	budget, err := staging.NewBudget(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return budget
}

func reserve(t *testing.T, budget *staging.Budget, id, tenant string, class staging.Class, bytes int64, want error) {
	t.Helper()
	err := budget.Reserve(staging.Request{ID: id, Tenant: tenant, Class: class, Bytes: bytes})
	if !errors.Is(err, want) {
		t.Fatalf("reserve %s: got %v, want %v", id, err, want)
	}
}

func TestBudgetPreservesClassGuaranteesAndRecoveryAtHighWater(t *testing.T) {
	budget := mustBudget(t, t.TempDir(), budgetConfig())

	reserve(t, budget, "too-much-borrow", "a", staging.Upload, 71, staging.ErrQuota)
	reserve(t, budget, "borrowed", "a", staging.Upload, 70, nil)
	reserve(t, budget, "recall", "b", staging.Recall, 20, nil)
	reserve(t, budget, "replica", "c", staging.Replica, 10, nil)
	reserve(t, budget, "backpressure", "b", staging.Recall, 1, staging.ErrBackpressure)
	reserve(t, budget, "operator", "recovery", staging.Recovery, 20, nil)
	reserve(t, budget, "operator-too-much", "recovery", staging.Recovery, 1, staging.ErrQuota)
	if got := budget.Usage(); got != (staging.Usage{OrdinaryBytes: 100, RecoveryBytes: 20, Throttled: true}) {
		t.Fatalf("wrong usage at capacity: %+v", got)
	}

	if err := budget.Cancel("recall"); err != nil {
		t.Fatal(err)
	}
	reserve(t, budget, "still-throttled", "b", staging.Recall, 1, staging.ErrBackpressure)
	if err := budget.Cancel("borrowed"); err != nil {
		t.Fatal(err)
	}
	reserve(t, budget, "resume", "b", staging.Recall, 20, nil)
	if got := budget.Usage(); got != (staging.Usage{OrdinaryBytes: 30, RecoveryBytes: 20}) {
		t.Fatalf("wrong usage after recovery: %+v", got)
	}
}

func TestBudgetEnforcesTenantIsolationAndRetryIdentity(t *testing.T) {
	cfg := budgetConfig()
	cfg.Tenants = map[string]staging.TenantLimit{"limited": {Bytes: 8, Concurrent: 1}}
	budget := mustBudget(t, t.TempDir(), cfg)
	cfg.Tenants["limited"] = staging.TenantLimit{Bytes: 100, Concurrent: 10}

	reserve(t, budget, "one", "limited", staging.Upload, 7, nil)
	reserve(t, budget, "one", "limited", staging.Upload, 7, nil)
	reserve(t, budget, "one", "limited", staging.Recall, 7, staging.ErrReservationConflict)
	reserve(t, budget, "tenant-slot", "limited", staging.Recall, 1, staging.ErrQuota)
	reserve(t, budget, "independent", "other", staging.Recall, 1, nil)
	if got := budget.Usage().OrdinaryBytes; got != 8 {
		t.Fatalf("replayed request charged extra bytes: %d", got)
	}
	for range 2 {
		if err := budget.Cancel("one"); err != nil {
			t.Fatal(err)
		}
	}
	reserve(t, budget, "one", "limited", staging.Upload, 7, staging.ErrReservationClosed)
	reserve(t, budget, "tenant-bytes", "limited", staging.Upload, 9, staging.ErrQuota)
	reserve(t, budget, "new-operation", "limited", staging.Upload, 8, nil)
}

func TestBudgetAdmissionCannotOverbookConcurrently(t *testing.T) {
	budget := mustBudget(t, t.TempDir(), budgetConfig())
	const requests = 15
	start := make(chan struct{})
	results := make(chan error, requests)
	var group sync.WaitGroup
	for i := range requests {
		group.Add(1)
		go func() {
			defer group.Done()
			<-start
			tenant := strconv.Itoa(i)
			results <- budget.Reserve(staging.Request{ID: tenant, Tenant: tenant, Class: staging.Upload, Bytes: 10})
		}()
	}
	close(start)
	group.Wait()
	close(results)
	successes := 0
	for err := range results {
		switch {
		case err == nil:
			successes++
		case !errors.Is(err, staging.ErrQuota):
			t.Errorf("unexpected reservation result %v", err)
		}
	}
	if successes != 7 || budget.Usage().OrdinaryBytes != 70 {
		t.Fatalf("%d reservations admitted, usage %+v", successes, budget.Usage())
	}
}

type observedExtra struct {
	t   *testing.T
	dir string
}

func (r observedExtra) Read(buf []byte) (int, error) {
	r.t.Helper()
	files, err := filepath.Glob(filepath.Join(r.dir, ".incoming-*"))
	if err != nil || len(files) != 1 {
		r.t.Fatalf("expected one pending file, got %v (%v)", files, err)
	}
	entry, err := os.Stat(files[0])
	if err != nil || entry.Size() != 3 {
		r.t.Fatalf("temporary file exceeded the reservation: %v (%v)", entry, err)
	}
	buf[0] = 'x'
	return 1, nil
}

func TestBudgetVerifiedStoreRetainsUnknownChargeAndReplaysSafely(t *testing.T) {
	dir := t.TempDir()
	cfg := budgetConfig()
	cfg.DefaultTenant = staging.TenantLimit{Bytes: 100, Concurrent: 1}
	budget := mustBudget(t, dir, cfg)
	reserve(t, budget, "blob", "a", staging.Recall, 10, nil)

	expected := staging.Blob{SHA256: abcSHA256, Size: 3}
	oversize := staging.Blob{SHA256: abcSHA256, Size: 11}
	if _, err := budget.StageVerified("blob", failingReader{}, oversize); !errors.Is(err, staging.ErrQuota) {
		t.Fatalf("oversized receipt returned %v", err)
	}
	extra := observedExtra{t: t, dir: dir}
	tooLong := strings.NewReader("abc")
	if _, err := budget.StageVerified("blob", io.MultiReader(tooLong, extra), expected); !errors.Is(err, staging.ErrBlobMismatch) {
		t.Fatalf("oversized attempt returned %v", err)
	}
	if got := budget.Usage().OrdinaryBytes; got != 10 {
		t.Fatalf("unknown result released capacity: %d", got)
	}
	if err := budget.Cancel("blob"); !errors.Is(err, staging.ErrReleaseEvidence) {
		t.Fatalf("unknown write was cancelled: %v", err)
	}
	if _, err := budget.StageVerified("blob", failingReader{}, staging.Blob{SHA256: abcSHA256, Size: 2}); !errors.Is(err, staging.ErrReservationConflict) {
		t.Fatalf("retry was allowed to change receipt: %v", err)
	}
	reserve(t, budget, "slot-held", "a", staging.Recall, 1, staging.ErrQuota)
	if got, err := budget.StageVerified("blob", strings.NewReader("abc"), expected); err != nil || got != expected {
		t.Fatalf("retry returned %+v, %v", got, err)
	}
	if got, err := budget.StageVerified("blob", failingReader{}, expected); err != nil || got != expected {
		t.Fatalf("committed retry read from input again: %+v, %v", got, err)
	}
	reserve(t, budget, "slot-freed", "a", staging.Recall, 1, nil)
	if got := budget.Usage().OrdinaryBytes; got != 4 {
		t.Fatalf("expected staged bytes plus new reservation, got %d", got)
	}
	if err := budget.Cancel("blob"); !errors.Is(err, staging.ErrReleaseEvidence) {
		t.Fatalf("cancel acknowledged a staged file: %v", err)
	}
	path := filepath.Join(dir, expected.SHA256)
	if data, err := os.ReadFile(path); err != nil || string(data) != "abc" {
		t.Fatalf("wrong staged content %q (%v)", data, err)
	}
	// Simulate capacity release confirmed by a separate ownership layer.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := budget.ConfirmReleased("blob"); err != nil {
		t.Fatal(err)
	}
	if got := budget.Usage().OrdinaryBytes; got != 1 {
		t.Fatalf("expected only the newer reservation, got %d", got)
	}
}

type blockedInput struct {
	started chan struct{}
	resume  chan struct{}
	*strings.Reader
}

func (r blockedInput) Read(buf []byte) (int, error) {
	select {
	case <-r.started:
	default:
		close(r.started)
	}
	<-r.resume
	return r.Reader.Read(buf)
}

func TestBudgetRetainsSingleWriterUntilLocalWriteReturns(t *testing.T) {
	budget := mustBudget(t, t.TempDir(), budgetConfig())
	reserve(t, budget, "blocked", "a", staging.Upload, 3, nil)
	source := blockedInput{started: make(chan struct{}), resume: make(chan struct{}), Reader: strings.NewReader("abc")}
	expected := staging.Blob{SHA256: abcSHA256, Size: 3}
	done := make(chan error, 1)
	go func() {
		_, err := budget.StageVerified("blocked", source, expected)
		done <- err
	}()
	<-source.started
	if err := budget.ConfirmReleased("blocked"); !errors.Is(err, staging.ErrReservationBusy) {
		t.Errorf("release during read returned %v", err)
	}
	if _, err := budget.StageVerified("blocked", failingReader{}, expected); !errors.Is(err, staging.ErrReservationBusy) {
		t.Errorf("retry during read returned %v", err)
	}
	close(source.resume)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestBudgetRetryRevalidatesStagedBlobUnderMixedPressure(t *testing.T) {
	for _, fault := range []string{"missing", "corrupt"} {
		t.Run(fault, func(t *testing.T) {
			dir := t.TempDir()
			budget := mustBudget(t, dir, budgetConfig())
			data := strings.Repeat("u", 70)
			digest := sha256.Sum256([]byte(data))
			receipt := staging.Blob{SHA256: hex.EncodeToString(digest[:]), Size: int64(len(data))}
			reserve(t, budget, "upload", "producer", staging.Upload, receipt.Size, nil)
			if _, err := budget.StageVerified("upload", strings.NewReader(data), receipt); err != nil {
				t.Fatal(err)
			}
			reserve(t, budget, "recall", "reader", staging.Recall, 20, nil)
			reserve(t, budget, "replica", "copy", staging.Replica, 10, nil)
			reserve(t, budget, "recovery", "operator", staging.Recovery, 20, nil)
			full := staging.Usage{OrdinaryBytes: 100, RecoveryBytes: 20, Throttled: true}
			if got := budget.Usage(); got != full {
				t.Fatalf("wrong starting budget: %+v", got)
			}

			path := filepath.Join(dir, receipt.SHA256)
			var err error
			if fault == "missing" {
				err = os.Remove(path)
			} else {
				err = os.WriteFile(path, []byte(strings.Repeat("x", len(data))), 0o600)
			}
			if err != nil {
				t.Fatal(err)
			}
			reserve(t, budget, "upload", "producer", staging.Upload, receipt.Size, nil)
			if report, err := budget.StageVerified("upload", failingReader{}, receipt); report != (staging.Blob{}) || !errors.Is(err, staging.ErrBlobMismatch) {
				t.Fatalf("retry acknowledged %s staged bytes: %+v (%v)", fault, report, err)
			}
			if err := budget.Cancel("upload"); !errors.Is(err, staging.ErrReleaseEvidence) {
				t.Fatalf("uncertain retry released capacity without evidence: %v", err)
			}
			if got := budget.Usage(); got != full {
				t.Fatalf("retry changed the capacity ledger: %+v", got)
			}
			reserve(t, budget, "overflow", "reader", staging.Recall, 1, staging.ErrBackpressure)

			// Replace the fixture with independent durable evidence of the same bytes.
			if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Fatal(err)
			}
			if _, err := staging.StoreVerified(dir, strings.NewReader(data), receipt); err != nil {
				t.Fatal(err)
			}
			if report, err := budget.StageVerified("upload", failingReader{}, receipt); err != nil || report != receipt {
				t.Fatalf("valid replay should use staged bytes without reading the stream: %+v (%v)", report, err)
			}
			entries, err := os.ReadDir(dir)
			if err != nil || len(entries) != 1 || entries[0].Name() != receipt.SHA256 || budget.Usage() != full {
				t.Fatalf("retry left a second file or charge: %v (%v), %+v", entries, err, budget.Usage())
			}
		})
	}
}
