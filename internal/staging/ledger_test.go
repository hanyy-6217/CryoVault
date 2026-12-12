package staging_test

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"cryovault/internal/staging"
)

func durableConfig() staging.BudgetConfig {
	cfg := budgetConfig()
	cfg.Tenants = map[string]staging.TenantLimit{"pending": {Bytes: 30, Concurrent: 1}}
	return cfg
}

func receiptFor(data string) staging.Blob {
	return staging.Blob{SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(data))), Size: int64(len(data))}
}

const interruptedPayloadPrefix = "partial"

func TestDurableBudgetRetainsConcurrentAdmissionAcrossProcessLoss(t *testing.T) {
	dir := t.TempDir()
	child, input, output := startStagingHelper(t, dir, "TestDurableBudgetProcessHelper")
	data := []byte(interruptedPayloadPrefix)
	if _, err := input.Write(data); err != nil {
		t.Fatal(err)
	}
	// Leave stdin open. The other write must settle while this write is
	// still blocked mid-input, so the settled snapshot contains both states.
	if line, err := output.ReadString('\n'); err != nil || line != abcSHA256+"\n" {
		t.Fatalf("child did not confirm persisted receipt: %q, %v", line, err)
	}
	// The first writer is still live and must exclude a second owner.
	if second, err := staging.OpenDurableBudget(dir, durableConfig()); !errors.Is(err, staging.ErrBudgetOwned) {
		t.Fatalf("live owner lock returned %v, %v", second, err)
	}
	waitForPartialFile(t, dir, data)
	killStageProcess(t, child)

	b, err := staging.OpenDurableBudget(dir, durableConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if got := b.Usage(); got != (staging.Usage{OrdinaryBytes: 42}) {
		t.Fatalf("expected 3 settled + 30 interrupted + 9 unused, got %+v", got)
	}
	checkRestartDirectoryReport(t, dir, b, data)
	reserve(t, b, "pending", "pending", staging.Recall, 30, nil)
	reserve(t, b, "pending", "pending", staging.Recall, 29, staging.ErrReservationConflict)
	// A zero-byte request isolates retention of the tenant's concurrency slot.
	reserve(t, b, "additional", "pending", staging.Recall, 0, staging.ErrQuota)
	reserve(t, b, "cancelled", "settled", staging.Upload, 1, staging.ErrReservationClosed)
	if err := b.Cancel("pending"); !errors.Is(err, staging.ErrReleaseEvidence) {
		t.Fatalf("unknown write released by cancellation: %v", err)
	}
	noRead := &onRead{beforeRead: func() { t.Fatal("interrupted replay consumed input") }}
	pending := receiptFor("partial rest")
	if got, err := b.StageVerified("pending", noRead, pending); got != (staging.Blob{}) ||
		!errors.Is(err, staging.ErrReservationUncertain) {
		t.Fatalf("interrupted replay returned %+v, %v", got, err)
	}
	if _, err := b.StageVerified("pending", noRead, receiptFor("different")); !errors.Is(err, staging.ErrReservationConflict) {
		t.Fatalf("interrupted reservation lost its original receipt binding: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(dir, pending.SHA256)); !os.IsNotExist(err) {
		t.Fatalf("interrupted bytes became visible as a blob: %v", err)
	}
	waitForPartialFile(t, dir, data)

	settled := receiptFor("abc")
	if got, err := b.StageVerified("settled", nil, settled); got != settled || err != nil {
		t.Fatalf("durable receipt replay returned %+v, %v", got, err)
	}
	if err := b.Cancel("unused"); err != nil {
		t.Fatal(err)
	}
	if got := b.Usage().OrdinaryBytes; got != 33 {
		t.Fatalf("replay or cancellation changed unresolved charge: %d", got)
	}
}

func TestDurableBudgetProcessHelper(t *testing.T) {
	dir := os.Getenv("CRYOVAULT_STAGE_TEST_DIRECTORY")
	if dir == "" {
		return
	}
	b, err := staging.CreateDurableBudget(dir, durableConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	reserve(t, b, "cancelled", "settled", staging.Upload, 1, nil)
	if err := b.Cancel("cancelled"); err != nil {
		t.Fatal(err)
	}
	reserve(t, b, "unused", "replica", staging.Replica, 9, nil)
	reserve(t, b, "settled", "settled", staging.Upload, 20, nil)
	reserve(t, b, "pending", "pending", staging.Recall, 30, nil)

	partialWritten := make(chan struct{})
	waitForRest := &onRead{Reader: os.Stdin, beforeRead: func() { close(partialWritten) }}
	source := io.MultiReader(io.LimitReader(os.Stdin, int64(len(interruptedPayloadPrefix))), waitForRest)
	pendingResult := make(chan error, 1)
	go func() {
		_, err := b.StageVerified("pending", source, receiptFor("partial rest"))
		pendingResult <- err
	}()
	select {
	case <-partialWritten:
		// Store copied the prefix before asking the source for more bytes.
	case err := <-pendingResult:
		t.Fatalf("interrupted write returned before the stream blocked: %v", err)
	}
	receipt, err := b.StageVerified("settled", strings.NewReader("abc"), receiptFor("abc"))
	if err != nil {
		t.Fatal(err)
	}
	fmt.Println(receipt.SHA256)
	t.Fatalf("interrupted write returned while stdin was still open: %v", <-pendingResult)
}

func TestDurableBudgetRestoresBackpressureAndRejectsMissingLedger(t *testing.T) {
	dir, cfg := t.TempDir(), budgetConfig()
	b, err := staging.CreateDurableBudget(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	reserve(t, b, "upload", "a", staging.Upload, 70, nil)
	reserve(t, b, "recall", "b", staging.Recall, 20, nil)
	reserve(t, b, "replica", "c", staging.Replica, 10, nil)
	reserve(t, b, "recovery", "op", staging.Recovery, 20, nil)
	if err := b.Cancel("recall"); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}

	changed := cfg
	changed.DefaultTenant.Concurrent++
	if _, err := staging.OpenDurableBudget(dir, changed); !errors.Is(err, staging.ErrBudgetLedger) {
		t.Fatalf("ledger reopened under other limits: %v", err)
	}
	b, err = staging.OpenDurableBudget(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if got := b.Usage(); got != (staging.Usage{OrdinaryBytes: 80, RecoveryBytes: 20, Throttled: true}) {
		t.Fatalf("reopened watermarks and usage: %+v", got)
	}
	reserve(t, b, "backpressure", "b", staging.Recall, 1, staging.ErrBackpressure)
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}

	ledger := filepath.Join(dir, ".budget.json")
	if err := os.WriteFile(ledger, []byte(`{"Version":1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := staging.OpenDurableBudget(dir, cfg); !errors.Is(err, staging.ErrBudgetLedger) {
		t.Fatalf("corrupt ledger reopened as empty: %v", err)
	}
	if err := os.Remove(ledger); err != nil {
		t.Fatal(err)
	}
	if _, err := staging.OpenDurableBudget(dir, cfg); !errors.Is(err, staging.ErrBudgetLedger) {
		t.Fatalf("missing ledger reopened as empty: %v", err)
	}
	if _, err := staging.CreateDurableBudget(dir, cfg); !errors.Is(err, staging.ErrBudgetLedger) {
		t.Fatalf("used directory was initialized over a missing ledger: %v", err)
	}
}

func TestDurableBudgetRejectsUnsettledPublishAfterLedgerFailure(t *testing.T) {
	dir, cfg := t.TempDir(), durableConfig()
	b, err := staging.CreateDurableBudget(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	reserve(t, b, "settle", "pending", staging.Recall, 30, nil)
	current := filepath.Join(dir, ".budget.json")
	saved := filepath.Join(dir, ".budget-saved")
	input := &onRead{Reader: strings.NewReader("abc"), beforeRead: func() {
		// Preserve the synced intent, then force the settling rename to fail.
		if err := os.Rename(current, saved); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(current, 0o700); err != nil {
			t.Fatal(err)
		}
	}}
	expected := receiptFor("abc")
	if got, err := b.StageVerified("settle", input, expected); got != (staging.Blob{}) ||
		!errors.Is(err, staging.ErrBudgetLedger) {
		t.Fatalf("published bytes were acknowledged without settling the ledger: %+v, %v", got, err)
	}
	if data, err := os.ReadFile(filepath.Join(dir, expected.SHA256)); err != nil || string(data) != "abc" {
		t.Fatalf("ambiguous published bytes disappeared: %q, %v", data, err)
	}
	reserve(t, b, "other", "other", staging.Replica, 1, staging.ErrBudgetLedger)
	if err := b.ConfirmReleased("settle"); !errors.Is(err, staging.ErrBudgetLedger) {
		t.Fatalf("poisoned ledger permitted release: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(current); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(saved, current); err != nil {
		t.Fatal(err)
	}

	b, err = staging.OpenDurableBudget(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if got := b.Usage().OrdinaryBytes; got != 30 {
		t.Fatalf("ambiguous publication lost its full reservation: %d", got)
	}
	report, err := b.InspectDirectory()
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Reservations) != 1 || report.Reservations[0].Status != staging.ReservationUncertain ||
		report.Reservations[0].Published != staging.PublishedVerified || report.Reservations[0].ChargedBytes != 30 {
		t.Fatalf("observed matching bytes changed the ambiguous ledger state: %+v", report)
	}
	if got, err := b.StageVerified("settle", nil, expected); got != (staging.Blob{}) ||
		!errors.Is(err, staging.ErrReservationUncertain) {
		t.Fatalf("unsettled file was accepted as committed: %+v, %v", got, err)
	}
}

func TestDurableBudgetRejectsLossyReservationIdentities(t *testing.T) {
	dir := t.TempDir()
	cfg := durableConfig()
	malformed := "\xff"
	cfg.Tenants[malformed] = cfg.DefaultTenant
	if b, err := staging.CreateDurableBudget(dir, cfg); err == nil {
		b.Close()
		t.Fatal("lossy tenant key accepted in persisted configuration")
	}
	delete(cfg.Tenants, malformed)
	b, err := staging.CreateDurableBudget(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	for _, req := range []staging.Request{
		{ID: malformed, Tenant: "tenant", Class: staging.Upload, Bytes: 1},
		{ID: "ordinary", Tenant: malformed, Class: staging.Upload, Bytes: 1},
	} {
		if err := b.Reserve(req); err == nil {
			t.Fatalf("lossy reservation accepted: %+v", req)
		}
	}
	reserve(t, b, "\ufffd", "tenant", staging.Upload, 1, nil)
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	b, err = staging.OpenDurableBudget(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if b.Usage().OrdinaryBytes != 1 {
		t.Fatal("invalid requests affected durable charges")
	}
	reserve(t, b, "\ufffd", "tenant", staging.Upload, 1, nil)
}
