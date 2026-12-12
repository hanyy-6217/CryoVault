package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"cryovault/internal/staging"
)

func TestStagingStatusObservesActiveOwnerWithoutChangingLedger(t *testing.T) {
	dir := t.TempDir()
	config := staging.BudgetConfig{
		Capacity: 120, RecoveryReserve: 20, LowWater: 60, HighWater: 100,
		Classes: map[staging.Class]staging.ClassLimit{
			staging.Upload:  {Guaranteed: 30, Hard: 75},
			staging.Recall:  {Guaranteed: 20, Hard: 60},
			staging.Replica: {Guaranteed: 10, Hard: 45},
		},
		DefaultTenant: staging.TenantLimit{Bytes: 100, Concurrent: 10},
	}
	owner, err := staging.CreateDurableBudget(dir, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := owner.Close(); err != nil {
			t.Error(err)
		}
	})
	for _, request := range []staging.Request{
		{ID: "private-upload", Tenant: "private-tenant", Class: staging.Upload, Bytes: 70},
		{ID: "private-recall", Tenant: "private-tenant", Class: staging.Recall, Bytes: 20},
		{ID: "private-replica", Tenant: "private-tenant", Class: staging.Replica, Bytes: 10},
		{ID: "private-recovery", Tenant: "private-operator", Class: staging.Recovery, Bytes: 20},
	} {
		if err := owner.Reserve(request); err != nil {
			t.Fatal(err)
		}
	}
	ledger := filepath.Join(dir, ".budget.json")
	before, err := os.ReadFile(ledger)
	if err != nil {
		t.Fatal(err)
	}
	result, err := stagingStatus([]string{"--directory", dir})
	if err != nil {
		t.Fatal(err)
	}
	report := result.(staging.BudgetObservation)
	if report.Source != "local_ledger_snapshot" || report.CapacityBytes != 120 || report.HighWaterBytes != 100 ||
		report.LowWaterBytes != 60 || report.OrdinaryBytes != 100 || !report.Throttled || len(report.Classes) != 4 ||
		report.Classes[0] != (staging.ClassObservation{Class: "upload", ChargedBytes: 70, GuaranteedBytes: 30, HardLimitBytes: 75, BorrowedBytes: 40}) ||
		report.Classes[3] != (staging.ClassObservation{Class: "recovery", ChargedBytes: 20, GuaranteedBytes: 20, HardLimitBytes: 20}) {
		t.Fatalf("unexpected observation: %+v", report)
	}
	jsonReport, err := json.Marshal(report)
	if err != nil || bytes.Contains(jsonReport, []byte("private-")) {
		t.Fatalf("invalid observation JSON: %s (%v)", jsonReport, err)
	}
	result, err = stagingStatus([]string{"--directory", dir, "--format", "prometheus"})
	if err != nil {
		t.Fatal(err)
	}
	metrics := string(result.([]byte))
	for _, sample := range []string{
		"cryovault_staging_throttled 1\n",
		"cryovault_staging_borrowed_bytes{class=\"upload\"} 40\n",
		"cryovault_staging_charged_bytes{class=\"recall\"} 20\n",
		"cryovault_staging_charged_bytes{class=\"replica\"} 10\n",
		"cryovault_staging_charged_bytes{class=\"recovery\"} 20\n",
	} {
		if !strings.Contains(metrics, sample) {
			t.Errorf("missing metric %q", sample)
		}
	}
	if strings.Contains(metrics, "private-") || strings.Contains(metrics, dir) {
		t.Fatal("monitoring output contains an internal identifier")
	}
	after, err := os.ReadFile(ledger)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("observation altered the ledger: %v", err)
	}
	if err := owner.Cancel("private-upload"); err != nil {
		t.Fatalf("owner cannot continue after read: %v", err)
	}
	result, err = stagingStatus([]string{"--directory", dir})
	if err != nil {
		t.Fatal(err)
	}
	report = result.(staging.BudgetObservation)
	if report.Throttled || report.OrdinaryBytes != 30 || report.Classes[0].ChargedBytes != 0 || report.Classes[3].ChargedBytes != 20 {
		t.Fatalf("wrong observation after capacity was released: %+v", report)
	}

	// A restored ledger with the wrong record identity must fail without
	// including the bad record contents in the error or emitting samples.
	bad := bytes.Replace(after, []byte(`"ID":"private-upload"`), []byte(`"ID":"private-invalid"`), 1)
	if bytes.Equal(bad, after) {
		t.Fatal("fault injection did not replace a record identity")
	}
	if err := os.WriteFile(ledger, bad, 0600); err != nil {
		t.Fatal(err)
	}
	result, err = stagingStatus([]string{"--directory", dir, "--format", "prometheus"})
	if result != nil || !errors.Is(err, staging.ErrBudgetLedger) || strings.Contains(err.Error(), "private-") {
		t.Fatalf("invalid snapshot produced samples or leaked identity: %v (%v)", result, err)
	}
}
