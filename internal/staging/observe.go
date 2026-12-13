package staging

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

type ClassObservation struct {
	Class           string `json:"class"`
	ChargedBytes    int64  `json:"charged_bytes"`
	GuaranteedBytes int64  `json:"guaranteed_bytes"`
	HardLimitBytes  int64  `json:"hard_limit_bytes"`
	BorrowedBytes   int64  `json:"borrowed_bytes"`
}

type BudgetObservation struct {
	Source         string             `json:"source"`
	CapacityBytes  int64              `json:"capacity_bytes"`
	LowWaterBytes  int64              `json:"low_water_bytes"`
	HighWaterBytes int64              `json:"high_water_bytes"`
	OrdinaryBytes  int64              `json:"ordinary_charged_bytes"`
	Throttled      bool               `json:"throttled"`
	Classes        []ClassObservation `json:"classes"`
}

// ObserveBudget summarizes one visible local ledger snapshot without taking
// ownership or syncing the directory. Charged bytes include reservations.
// The result is an observation for operators, never evidence for GC or admission.
func ObserveBudget(dir string) (BudgetObservation, error) {
	fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return BudgetObservation{}, fmt.Errorf("%w: open observation directory: %w", ErrBudgetLedger, err)
	}
	directory := os.NewFile(uintptr(fd), dir)
	defer directory.Close()
	ledger := budgetLedger{dir: directory}
	snapshot, err := ledger.readSnapshot(nil)
	if err != nil {
		return BudgetObservation{}, fmt.Errorf("%w: could not read a stable ledger snapshot", ErrBudgetLedger)
	}
	budget, err := NewBudget(dir, snapshot.Config)
	if err != nil || budget.restoreSnapshot(snapshot) != nil {
		// The snapshot may contain tenant and reservation identities. Keep
		// those out of monitoring output, including failed observations.
		return BudgetObservation{}, fmt.Errorf("%w: invalid budget snapshot", ErrBudgetLedger)
	}
	if err := checkDirectory(dir, directory); err != nil {
		return BudgetObservation{}, fmt.Errorf("%w: observation directory changed", ErrBudgetLedger)
	}
	result := BudgetObservation{
		Source: "local_ledger_snapshot", CapacityBytes: budget.config.Capacity,
		LowWaterBytes: budget.config.LowWater, HighWaterBytes: budget.config.HighWater,
		OrdinaryBytes: budget.usage.OrdinaryBytes, Throttled: budget.usage.Throttled,
	}
	for class, name := range [...]string{"upload", "recall", "replica"} {
		limit := budget.config.Classes[Class(class)]
		charge := budget.classBytes[class]
		result.Classes = append(result.Classes, ClassObservation{
			Class: name, ChargedBytes: charge, GuaranteedBytes: limit.Guaranteed,
			HardLimitBytes: limit.Hard, BorrowedBytes: max(0, charge-limit.Guaranteed),
		})
	}
	result.Classes = append(result.Classes, ClassObservation{
		Class: "recovery", ChargedBytes: budget.usage.RecoveryBytes,
		GuaranteedBytes: budget.config.RecoveryReserve, HardLimitBytes: budget.config.RecoveryReserve,
	})
	return result, nil
}
