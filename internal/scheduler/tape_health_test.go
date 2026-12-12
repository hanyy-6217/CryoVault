package scheduler_test

import (
	"testing"

	"cryovault/internal/scheduler"
)

func TestTapeAlertClassification(t *testing.T) {
	cases := []struct {
		name  string
		codes []string
		want  scheduler.TapeHealth
	}{
		{"unreadable", nil, scheduler.TapeHealthIsolated},
		{"clear", []string{}, scheduler.TapeHealthReady},
		{"periodic", []string{"15h"}, scheduler.TapeHealthCleanSoon},
		{"urgent", []string{"14h", "15h"}, scheduler.TapeHealthCleanNow},
		{"urgent reversed", []string{"15h", "14h"}, scheduler.TapeHealthCleanNow},
		{"exhausted", []string{"14h", "16h"}, scheduler.TapeHealthIsolated},
		{"invalid cleaner", []string{"17h"}, scheduler.TapeHealthIsolated},
		{"humidity", []string{"14h", "23h"}, scheduler.TapeHealthIsolated},
		{"unexpected flag", []string{"40h"}, scheduler.TapeHealthIsolated},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if health := scheduler.AssessTapeAlerts(tc.codes); health != tc.want {
				t.Fatalf("got %v, want %v", health, tc.want)
			}
		})
	}
}

func TestCleaningRequiresStockEmptyDriveAndFreshReconciliation(t *testing.T) {
	a, inventory := rig(t)
	drive := resource(scheduler.Drive, "d1")
	cleaner := resource(scheduler.Volume, "cleaner")
	inventory[drive] = scheduler.ResourceState{Available: true, TapeHealth: scheduler.TapeHealthCleanNow}
	inventory[cleaner] = scheduler.ResourceState{Available: true, CleaningCartridge: true}
	if !a.UpdateInventory(a.BeginInventoryObservation(), 2, inventory) {
		t.Fatal("install inventory")
	}

	clean := request("clean", scheduler.Emergency, base, plan("clean-plan", "d1", "cleaner", "c1"))
	clean.Plans[0].Cleaning = true
	ordinary := request("mount", scheduler.Archive, base, plan("mount-plan", "d1", "v1", "c1"))
	resident := request("recall", scheduler.Recall, base, plan("recall-plan", "d2", "v2", ""))
	try := func(revision uint64, req scheduler.Request) *scheduler.Claim {
		t.Helper()
		req.Plans[0].InventoryRevision = revision
		return a.Dispatch(base, []scheduler.Request{req})
	}
	if try(2, clean) != nil || try(2, ordinary) != nil {
		t.Fatal("exhausted cleaner or urgent drive accepted work")
	}
	inventory[cleaner] = scheduler.ResourceState{Available: true, CleaningCartridge: true, CleaningUsesRemaining: 1}
	inventory[drive] = scheduler.ResourceState{Available: true, ResidentVolume: "v1", TapeHealth: scheduler.TapeHealthCleanNow}
	a.UpdateInventory(a.BeginInventoryObservation(), 3, inventory)
	if try(3, clean) != nil {
		t.Fatal("cleaning attempted to evict resident data")
	}
	inventory[drive] = scheduler.ResourceState{Available: true, TapeHealth: scheduler.TapeHealthCleanNow}
	a.UpdateInventory(a.BeginInventoryObservation(), 4, inventory)
	claim := try(4, clean)
	if claim == nil || try(4, clean) != nil {
		t.Fatal("cleaner was not reserved exclusively")
	}
	if read := try(4, resident); read == nil || !a.Complete(read) {
		t.Fatal("cleaning suppressed unrelated resident recall")
	}
	if !a.Complete(claim) {
		t.Fatal("complete cleaning claim")
	}

	inventory[drive] = scheduler.ResourceState{Available: true, TapeHealth: scheduler.TapeHealthReady}
	a.UpdateInventory(a.BeginInventoryObservation(), 5, inventory)
	if try(5, ordinary) != nil {
		t.Fatal("unchanged cleaning balance released claimed resources")
	}
	inventory[cleaner] = scheduler.ResourceState{Available: true, CleaningCartridge: true}
	inventory[drive] = scheduler.ResourceState{Available: true, ResidentVolume: "cleaner", TapeHealth: scheduler.TapeHealthReady}
	a.UpdateInventory(a.BeginInventoryObservation(), 6, inventory)
	if try(6, ordinary) != nil || try(6, clean) != nil {
		t.Fatal("loaded cleaner released claimed resources")
	}
	inventory[drive] = scheduler.ResourceState{Available: true, TapeHealth: scheduler.TapeHealthReady}
	otherDrive := resource(scheduler.Drive, "d2")
	originalOtherDrive := inventory[otherDrive]
	inventory[otherDrive] = scheduler.ResourceState{Available: true, ResidentVolume: "cleaner"}
	a.UpdateInventory(a.BeginInventoryObservation(), 7, inventory)
	if try(7, ordinary) != nil {
		t.Fatal("cleaner still loaded in another drive released the cleaning resources")
	}
	inventory[otherDrive] = originalOtherDrive
	a.UpdateInventory(a.BeginInventoryObservation(), 8, inventory)
	if try(8, ordinary) == nil {
		t.Fatal("verified empty drive with retired cleaner should accept work")
	}
}

func TestPeriodicCleaningUsesFairnessAndNeverAdmitsCartridgeAsData(t *testing.T) {
	a, inventory := rig(t)
	inventory[resource(scheduler.Drive, "d1")] = scheduler.ResourceState{Available: true, TapeHealth: scheduler.TapeHealthCleanSoon}
	inventory[resource(scheduler.Volume, "cleaner")] = scheduler.ResourceState{Available: true, CleaningCartridge: true, CleaningUsesRemaining: 4}
	a.UpdateInventory(a.BeginInventoryObservation(), 2, inventory)
	choice := plan("maintenance", "d1", "cleaner", "c1")
	choice.InventoryRevision = 2
	if a.Dispatch(base, []scheduler.Request{request("data", scheduler.Archive, base, choice)}) != nil {
		t.Fatal("cleaning cartridge could be scheduled as data")
	}
	choice.Cleaning = true
	clean := request("clean", scheduler.Maintenance, base, choice)
	readPlan := plan("resident", "d2", "v2", "")
	readPlan.InventoryRevision = 2
	if claim := a.Dispatch(base, []scheduler.Request{clean, request("read", scheduler.Recall, base, readPlan)}); claim == nil || claim.RequestID() != "read" {
		t.Fatal("periodic cleaning should not supersede a newly queued recall")
	}
	if claim := a.Dispatch(base, []scheduler.Request{clean}); claim == nil || claim.RequestID() != "clean" {
		t.Fatal("periodic cleaning did not participate in scheduling")
	}
}

func TestManagedTapeCannotLoseHealthGuardAcrossIncompleteSnapshots(t *testing.T) {
	a, inventory := rig(t)
	drive := resource(scheduler.Drive, "d1")
	inventory[drive] = scheduler.ResourceState{Available: true, TapeHealth: scheduler.TapeHealthCleanNow}
	a.UpdateInventory(a.BeginInventoryObservation(), 2, inventory)
	delete(inventory, drive)
	a.UpdateInventory(a.BeginInventoryObservation(), 3, inventory)
	inventory[drive] = scheduler.ResourceState{Available: true}
	a.UpdateInventory(a.BeginInventoryObservation(), 4, inventory)
	choice := plan("mount-plan", "d1", "v3", "c1")
	choice.InventoryRevision = 4
	if a.Dispatch(base, []scheduler.Request{request("mount", scheduler.Archive, base, choice)}) != nil {
		t.Fatal("missing health observation bypassed existing guard")
	}
	inventory[drive] = scheduler.ResourceState{Available: true, TapeHealth: scheduler.TapeHealthReady}
	a.UpdateInventory(a.BeginInventoryObservation(), 5, inventory)
	choice.InventoryRevision = 5
	if a.Dispatch(base, []scheduler.Request{request("mount", scheduler.Archive, base, choice)}) == nil {
		t.Fatal("known healthy drive remained isolated")
	}
}

func TestKnownCleanerCannotBecomeDataAfterInventoryTypeLoss(t *testing.T) {
	a, inventory := rig(t)
	drive := resource(scheduler.Drive, "d1")
	cleaner := resource(scheduler.Volume, "cleaner")
	emptyDrive := scheduler.ResourceState{Available: true, TapeHealth: scheduler.TapeHealthCleanSoon}
	verifiedCleaner := scheduler.ResourceState{Available: true, CleaningCartridge: true, CleaningUsesRemaining: 4}
	inventory[drive] = emptyDrive
	inventory[cleaner] = verifiedCleaner
	if !a.UpdateInventory(a.BeginInventoryObservation(), 2, inventory) {
		t.Fatal("could not verify the cleaning cartridge")
	}
	delete(inventory, cleaner)
	if !a.UpdateInventory(a.BeginInventoryObservation(), 3, inventory) {
		t.Fatal("could not record a snapshot with the cartridge omitted")
	}
	try := func(revision uint64, priority scheduler.Priority, candidate scheduler.Plan) *scheduler.Claim {
		t.Helper()
		candidate.InventoryRevision = revision
		return a.Dispatch(base, []scheduler.Request{request(candidate.ID, priority, base, candidate)})
	}
	inventory[cleaner] = scheduler.ResourceState{Available: true, CleaningUsesRemaining: 4}
	if !a.UpdateInventory(a.BeginInventoryObservation(), 4, inventory) {
		t.Fatal("could not record an observation with unknown cartridge type")
	}
	load := plan("load", "d1", "cleaner", "c1")
	maintenance := load
	maintenance.Cleaning = true
	if try(4, scheduler.Archive, load) != nil || try(4, scheduler.Maintenance, maintenance) != nil {
		t.Fatal("type loss authorized a data load or cleaning")
	}
	read := try(4, scheduler.Recall, plan("unrelated", "d2", "v2", ""))
	if read == nil || !a.Complete(read) {
		t.Fatal("type loss blocked an unrelated resident recall")
	}

	inventory[drive] = scheduler.ResourceState{Available: true, ResidentVolume: "cleaner",
		TapeHealth: scheduler.TapeHealthCleanSoon}
	if !a.UpdateInventory(a.BeginInventoryObservation(), 5, inventory) {
		t.Fatal("could not report the cleaner resident")
	}
	swap := switchPlan("evict", "d1", "v3", "cleaner", "c1")
	if try(5, scheduler.Recall, plan("read-cleaner", "d1", "cleaner", "")) != nil ||
		try(5, scheduler.Archive, swap) != nil {
		t.Fatal("type loss authorized a data read or normal eviction of a resident cleaner")
	}
	inventory[drive] = emptyDrive
	inventory[cleaner] = verifiedCleaner
	if !a.UpdateInventory(a.BeginInventoryObservation(), 6, inventory) {
		t.Fatal("could not verify the cleaner again")
	}
	if try(6, scheduler.Archive, load) != nil || try(6, scheduler.Maintenance, maintenance) == nil {
		t.Fatal("verified cleaner did not regain cleaning-only eligibility")
	}
}

func TestKnownDataVolumeCannotBeReclassifiedAsCleaner(t *testing.T) {
	a, inventory := rig(t)
	volume := resource(scheduler.Volume, "v3")
	drive := resource(scheduler.Drive, "d1")
	delete(inventory, volume)
	a.UpdateInventory(a.BeginInventoryObservation(), 2, inventory)
	inventory[drive] = scheduler.ResourceState{Available: true, TapeHealth: scheduler.TapeHealthCleanSoon}
	inventory[volume] = scheduler.ResourceState{Available: true, CleaningCartridge: true, CleaningUsesRemaining: 4}
	a.UpdateInventory(a.BeginInventoryObservation(), 3, inventory)
	choice := plan("clean-v3", "d1", "v3", "c1")
	choice.InventoryRevision = 3
	choice.Cleaning = true
	if a.Dispatch(base, []scheduler.Request{request("clean", scheduler.Maintenance, base, choice)}) != nil {
		t.Fatal("contradictory type authorized use of a data volume for cleaning")
	}
	choice.Cleaning = false
	if a.Dispatch(base, []scheduler.Request{request("archive", scheduler.Archive, base, choice)}) != nil {
		t.Fatal("contradictory type authorized use of a data volume for archive")
	}
	inventory[volume] = scheduler.ResourceState{Available: true}
	a.UpdateInventory(a.BeginInventoryObservation(), 4, inventory)
	choice.InventoryRevision = 4
	if a.Dispatch(base, []scheduler.Request{request("archive", scheduler.Archive, base, choice)}) == nil {
		t.Fatal("verified data type did not restore ordinary eligibility")
	}
}
