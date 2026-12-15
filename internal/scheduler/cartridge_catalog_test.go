package scheduler_test

import (
	"encoding/json"
	"os"
	"testing"
	"time"

	"cryovault/internal/scheduler"
)

var catalogPolicy = scheduler.Policy{
	AgingInterval: 5 * time.Second,
	MaxWait:       30 * time.Second,
	MaxResidence:  20 * time.Second,
}

func TestCartridgeCatalogValidatesAndCopiesBindings(t *testing.T) {
	for name, invalid := range map[string]map[string]scheduler.CartridgeType{
		"unavailable":  nil,
		"invalid ID":   {" bad": scheduler.DataCartridge},
		"unknown type": {"volume": "unverified"},
	} {
		t.Run(name, func(t *testing.T) {
			if allocator, err := scheduler.NewWithCartridgeCatalog(catalogPolicy, 1, invalid); err == nil || allocator != nil {
				t.Fatal("accepted invalid authoritative catalog")
			}
		})
	}

	catalog := map[string]scheduler.CartridgeType{"cleaner": scheduler.CleaningCartridge}
	a, err := scheduler.NewWithCartridgeCatalog(catalogPolicy, 1, catalog)
	if err != nil {
		t.Fatal(err)
	}
	catalog["cleaner"] = scheduler.DataCartridge
	inventory := cartridgeStartupInventory(true)
	if !a.UpdateInventory(a.BeginInventoryObservation(), 1, inventory) {
		t.Fatal("could not install observations")
	}
	load := request("load", scheduler.Archive, base, plan("load-cleaner", "d1", "cleaner", "c1"))
	load.Plans[0].CatalogRevision = 1
	if a.Dispatch(base, []scheduler.Request{load}) != nil {
		t.Fatal("mutation of caller catalog bypassed the stored identity")
	}
	unknown := request("unknown", scheduler.Archive, base, plan("unknown-data", "d1", "unlisted", "c1"))
	unknown.Plans[0].CatalogRevision = 1
	if a.Dispatch(base, []scheduler.Request{unknown}) != nil {
		t.Fatal("unlisted media was learned from inventory")
	}
	empty, err := scheduler.NewWithCartridgeCatalog(catalogPolicy, 1, map[string]scheduler.CartridgeType{})
	if err != nil {
		t.Fatal(err)
	}
	if !empty.UpdateInventory(empty.BeginInventoryObservation(), 1, cartridgeStartupInventory(false)) {
		t.Fatal("confirmed empty catalog could not accept inventory")
	}
	if empty.Dispatch(base, []scheduler.Request{unknown}) != nil {
		t.Fatal("confirmed empty catalog admitted a cartridge")
	}
}

func TestCartridgeCatalogActivationRetainsRunningAndUnreconciledClaims(t *testing.T) {
	verifyCatalogActivation(t, 3, 4, map[string]scheduler.CartridgeType{
		"cleaner": scheduler.CleaningCartridge, "data": scheduler.DataCartridge, "resident": scheduler.DataCartridge,
	}, map[string]scheduler.CartridgeType{
		"cleaner": scheduler.CleaningCartridge, "resident": scheduler.DataCartridge, "unlisted": scheduler.DataCartridge,
	})
}

func TestCartridgeCatalogRequiresFirstHealthObservation(t *testing.T) {
	verifyCatalogStartupHealth(t, 3, map[string]scheduler.CartridgeType{
		"cleaner": scheduler.CleaningCartridge, "resident": scheduler.DataCartridge,
	})
}

func verifyCatalogStartupHealth(t *testing.T, revision uint64, catalog map[string]scheduler.CartridgeType) {
	t.Helper()
	a, err := scheduler.NewWithCartridgeCatalog(catalogPolicy, revision, catalog)
	if err != nil {
		t.Fatal(err)
	}
	inventory := cartridgeStartupInventory(false)
	drive := resource(scheduler.Drive, "d2")
	current := inventory[drive]
	missing := current
	missing.TapeHealth = scheduler.TapeHealthUnmanaged
	inventory[drive] = missing
	observe := func(rev uint64) {
		t.Helper()
		if !a.UpdateInventory(a.BeginInventoryObservation(), rev, inventory) {
			t.Fatalf("inventory revision %d was rejected", rev)
		}
	}
	observe(1)
	work := plan("read-resident", "d2", "resident", "")
	work.CatalogRevision = revision
	read := request("resident", scheduler.Recall, base, work)
	if a.Dispatch(base, []scheduler.Request{read}) != nil {
		t.Fatal("resident recall dispatched before the first health observation")
	}
	clean := plan("clean-other-drive", "d1", "cleaner", "c1")
	clean.CatalogRevision = revision
	clean.Cleaning = true
	claim := a.Dispatch(base, []scheduler.Request{request("maintenance", scheduler.Maintenance, base, clean)})
	if claim == nil || !a.Complete(claim) {
		t.Fatal("a missing health sample blocked independently authorized maintenance")
	}
	alert := current
	alert.TapeHealth = scheduler.AssessTapeAlerts([]string{"23h"})
	inventory[drive] = alert
	observe(2)
	read.Plans[0].InventoryRevision = 2
	if a.Dispatch(base, []scheduler.Request{read}) != nil {
		t.Fatal("active humidity alert permitted resident recall")
	}
	inventory[drive] = current
	observe(3)
	read.Plans[0].InventoryRevision = 3
	if a.Dispatch(base, []scheduler.Request{read}) == nil {
		t.Fatal("a new healthy sample did not enable independent resident recall")
	}
}

func TestCartridgeCatalogActivationRacesOldResidentDispatch(t *testing.T) {
	catalog := map[string]scheduler.CartridgeType{"resident": scheduler.DataCartridge}
	a, err := scheduler.NewWithCartridgeCatalog(catalogPolicy, 1, catalog)
	if err != nil {
		t.Fatal(err)
	}
	inventory := cartridgeStartupInventory(false)
	if !a.UpdateInventory(a.BeginInventoryObservation(), 1, inventory) {
		t.Fatal("could not install the first inventory")
	}
	old := plan("resident", "d2", "resident", "")
	old.CatalogRevision = 1
	job := request("read", scheduler.Recall, base, old)
	start := make(chan struct{})
	dispatched := make(chan *scheduler.Claim, 1)
	go func() {
		<-start
		dispatched <- a.Dispatch(base, []scheduler.Request{job})
	}()
	close(start)
	if err := a.ActivateCartridgeCatalog(2, catalog); err != nil {
		t.Fatal(err)
	}
	claim := <-dispatched
	if claim != nil && !a.Complete(claim) {
		t.Fatal("activation lost a claim that won the race")
	}
	if a.Dispatch(base, []scheduler.Request{job}) != nil {
		t.Fatal("old dispatch could acquire resources after activation")
	}
	if !a.UpdateInventory(a.BeginInventoryObservation(), 2, inventory) {
		t.Fatal("could not install fresh inventory after activation")
	}
	job.Plans[0].CatalogRevision = 2
	job.Plans[0].InventoryRevision = 2
	if a.Dispatch(base, []scheduler.Request{job}) == nil {
		t.Fatal("the old race left a spurious claim on the resident drive")
	}
}

func verifyCatalogActivation(t *testing.T, first, second uint64, original, replacement map[string]scheduler.CartridgeType) {
	t.Helper()
	a, err := scheduler.NewWithCartridgeCatalog(catalogPolicy, first, original)
	if err != nil {
		t.Fatal(err)
	}
	inventory := cartridgeStartupInventory(false)
	observe := func(revision uint64) {
		t.Helper()
		if !a.UpdateInventory(a.BeginInventoryObservation(), revision, inventory) {
			t.Fatalf("inventory revision %d was rejected", revision)
		}
	}
	dispatch := func(req scheduler.Request, inventoryRev, catalogRev uint64) *scheduler.Claim {
		t.Helper()
		req.Plans[0].InventoryRevision = inventoryRev
		req.Plans[0].CatalogRevision = catalogRev
		return a.Dispatch(base, []scheduler.Request{req})
	}
	observe(1)
	running := request("running", scheduler.Archive, base, plan("mount-data", "d1", "data", "c1"))
	claim := dispatch(running, 1, first)
	if claim == nil {
		t.Fatal("could not start a media move")
	}
	late := a.BeginInventoryObservation()
	if err := a.ActivateCartridgeCatalog(second, replacement); err != nil {
		t.Fatal(err)
	}
	resident := request("resident", scheduler.Recall, base, plan("read-resident", "d2", "resident", ""))
	if a.UpdateInventory(late, 2, inventory) || dispatch(resident, 1, second) != nil {
		t.Fatal("activation accepted an old observation or reused old inventory")
	}
	observe(2)
	if dispatch(resident, 2, first) != nil {
		t.Fatal("fresh inventory refreshed an old catalog plan")
	}
	if read := dispatch(resident, 2, second); read == nil || !a.Complete(read) {
		t.Fatal("unrelated resident work did not resume on the current snapshot")
	}
	load := request("new-volume", scheduler.Archive, base, plan("new-volume", "d1", "unlisted", "c1"))
	if dispatch(load, 2, second) != nil || !a.Complete(claim) {
		t.Fatal("catalog change released or lost an in-flight claim")
	}
	// The removed volume is still involved in the unresolved mount. Even an
	// empty drive observation cannot prove both volumes are available.
	observe(3)
	if dispatch(load, 3, second) != nil {
		t.Fatal("catalog change removed the post-completion reconciliation barrier")
	}
	if a.ActivateCartridgeCatalog(first, original) == nil ||
		a.ActivateCartridgeCatalog(second, original) == nil {
		t.Fatal("accepted rollback or a conflicting replay")
	}
	rebound := map[string]scheduler.CartridgeType{
		"cleaner": scheduler.CleaningCartridge, "resident": scheduler.DataCartridge,
		"unlisted": scheduler.DataCartridge, "data": scheduler.CleaningCartridge,
	}
	if a.ActivateCartridgeCatalog(second+1, rebound) == nil {
		t.Fatal("retired cartridge identity was reclassified")
	}
	rebound["data"] = scheduler.DataCartridge
	if err := a.ActivateCartridgeCatalog(second+1, rebound); err != nil {
		t.Fatal(err)
	}
	observe(4)
	if err := a.ActivateCartridgeCatalog(second+1, rebound); err != nil {
		t.Fatal(err)
	}
	if dispatch(load, 4, second+1) == nil {
		t.Fatal("fresh reconciled inventory and idempotent catalog replay did not permit new work")
	}
}

func cartridgeStartupInventory(misclassified bool) map[scheduler.Resource]scheduler.ResourceState {
	return map[scheduler.Resource]scheduler.ResourceState{
		resource(scheduler.Drive, "d1"): {Available: true, TapeHealth: scheduler.TapeHealthCleanSoon},
		resource(scheduler.Drive, "d2"): {Available: true, ResidentVolume: "resident", ResidentSince: base,
			TapeHealth: scheduler.TapeHealthReady},
		resource(scheduler.Changer, "c1"): {Available: true},
		resource(scheduler.Volume, "data"): {
			Available: true, CleaningCartridge: misclassified, CleaningUsesRemaining: 4,
		},
		resource(scheduler.Volume, "cleaner"): {
			Available: true, CleaningCartridge: !misclassified, CleaningUsesRemaining: 4,
		},
		resource(scheduler.Volume, "resident"): {Available: true},
		resource(scheduler.Volume, "unlisted"): {Available: true},
	}
}

// The native catalog probe uses this test as a fresh allocator process. Its
// input contains only the catalog returned by the isolated authority.
func TestCartridgeCatalogBootstrapProcess(t *testing.T) {
	path := os.Getenv("CRYOVAULT_CARTRIDGE_CATALOG_TEST")
	if path == "" {
		t.Skip("native probe supplies the catalog snapshot")
	}
	type bootstrap struct {
		Catalog       map[string]scheduler.CartridgeType
		Revision      uint64
		NextCatalog   map[string]scheduler.CartridgeType
		NextRevision  uint64
		Misclassified bool
		MissingHealth bool
	}
	var input bootstrap
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &input); err != nil {
		t.Fatal(err)
	}
	if input.NextCatalog != nil {
		verifyCatalogActivation(t, input.Revision, input.NextRevision, input.Catalog, input.NextCatalog)
		return
	}
	if input.MissingHealth {
		verifyCatalogStartupHealth(t, input.Revision, input.Catalog)
		return
	}
	a, err := scheduler.NewWithCartridgeCatalog(catalogPolicy, input.Revision, input.Catalog)
	if input.Catalog == nil {
		if err == nil || a != nil {
			t.Fatal("unavailable authority allowed allocator startup")
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	if !a.UpdateInventory(a.BeginInventoryObservation(), 1, cartridgeStartupInventory(input.Misclassified)) {
		t.Fatal("first inventory was not applied")
	}
	dispatch := func(id, drive, volume, changer string, priority scheduler.Priority, cleaning bool) *scheduler.Claim {
		candidate := plan(id, drive, volume, changer)
		candidate.Cleaning = cleaning
		candidate.CatalogRevision = input.Revision
		return a.Dispatch(base, []scheduler.Request{request(id, priority, base, candidate)})
	}
	if dispatch("unknown", "d1", "unlisted", "c1", scheduler.Archive, false) != nil {
		t.Fatal("unlisted media dispatched during startup")
	}
	if dispatch("resident", "d2", "resident", "", scheduler.Recall, false) == nil {
		t.Fatal("invalid or missing cartridge observations blocked unrelated work")
	}
	if input.Misclassified {
		if dispatch("cleaner-as-data", "d1", "cleaner", "c1", scheduler.Archive, false) != nil ||
			dispatch("data-as-cleaner", "d1", "data", "c1", scheduler.Maintenance, true) != nil {
			t.Fatal("first inventory changed a verified cartridge type")
		}
	} else if dispatch("clean", "d1", "cleaner", "c1", scheduler.Maintenance, true) == nil {
		t.Fatal("correct inventory and verified cleaner were not eligible")
	}
}
