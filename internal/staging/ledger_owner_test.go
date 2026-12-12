package staging_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"cryovault/internal/staging"
	"golang.org/x/sys/unix"
)

func TestDurableBudgetOwnershipSurvivesSidecarReplacement(t *testing.T) {
	dir, cfg := t.TempDir(), durableConfig()
	first, err := staging.CreateDurableBudget(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	reserve(t, first, "before-replacement", "owner", staging.Recall, 15, nil)

	// Model a local repair that replaces only the sidecar, leaving the
	// staging directory and its authoritative snapshot in place.
	lock := filepath.Join(dir, ".budget.lock")
	if err := os.Rename(lock, filepath.Join(dir, "prior.lock")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(lock, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	child, _, output := startStagingHelper(t, dir, "TestDurableBudgetSidecarContenderHelper")
	line, readErr := output.ReadString('\n')
	if err := child.Wait(); err != nil {
		t.Fatalf("contender did not complete: %q, %v", line, err)
	}
	if readErr != nil {
		t.Fatalf("contender returned no admission decision: %q, %v", line, readErr)
	}

	reserve(t, first, "after-replacement", "owner", staging.Recall, 16, nil)
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := staging.OpenDurableBudget(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	report, err := reopened.InspectDirectory()
	if err != nil {
		t.Fatal(err)
	}
	if line != "owner-blocked\n" {
		t.Fatalf("contender returned %q and original owner overwrote its snapshot: %+v", line, report)
	}
	if report.Usage.OrdinaryBytes != 31 || len(report.Reservations) != 2 ||
		report.Reservations[0].Request.ID != "after-replacement" ||
		report.Reservations[1].Request.ID != "before-replacement" {
		t.Fatalf("reopening changed acknowledged reservations after sidecar replacement: %+v", report)
	}
}

func TestDurableBudgetSidecarContenderHelper(t *testing.T) {
	dir := os.Getenv("CRYOVAULT_STAGE_TEST_DIRECTORY")
	if dir == "" {
		return
	}
	b, err := staging.OpenDurableBudget(dir, durableConfig())
	if errors.Is(err, staging.ErrBudgetOwned) {
		fmt.Println("owner-blocked")
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	reserve(t, b, "other-owner", "other", staging.Recall, 20, nil)
	fmt.Println("second-owner-admitted")
}

func TestDurableBudgetHonorsExistingSidecarLock(t *testing.T) {
	dir, cfg := t.TempDir(), durableConfig()
	b, err := staging.CreateDurableBudget(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate the previous owner protocol, which only locked the sidecar.
	sidecar, err := os.OpenFile(filepath.Join(dir, ".budget.lock"), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer sidecar.Close()
	if err := unix.Flock(int(sidecar.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	if contender, err := staging.OpenDurableBudget(dir, cfg); !errors.Is(err, staging.ErrBudgetOwned) {
		t.Fatalf("reopen did not honor the prior owner protocol: %v, %v", contender, err)
	}
	if err := sidecar.Close(); err != nil {
		t.Fatal(err)
	}
	b, err = staging.OpenDurableBudget(dir, cfg)
	if err != nil {
		t.Fatalf("rejected reopen leaked the new directory lock: %v", err)
	}
	defer b.Close()
}
