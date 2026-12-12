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
			if allocator, err := scheduler.NewWithCartridgeCatalog(catalogPolicy, invalid); err == nil || allocator != nil {
				t.Fatal("accepted invalid authoritative catalog")
			}
		})
	}

	catalog := map[string]scheduler.CartridgeType{"cleaner": scheduler.CleaningCartridge}
	a, err := scheduler.NewWithCartridgeCatalog(catalogPolicy, catalog)
	if err != nil {
		t.Fatal(err)
	}
	catalog["cleaner"] = scheduler.DataCartridge
	inventory := cartridgeStartupInventory(true)
	if !a.UpdateInventory(a.BeginInventoryObservation(), 1, inventory) {
		t.Fatal("could not install observations")
	}
	load := request("load", scheduler.Archive, base, plan("load-cleaner", "d1", "cleaner", "c1"))
	if a.Dispatch(base, []scheduler.Request{load}) != nil {
		t.Fatal("mutation of caller catalog bypassed the stored identity")
	}
	unknown := request("unknown", scheduler.Archive, base, plan("unknown-data", "d1", "unlisted", "c1"))
	if a.Dispatch(base, []scheduler.Request{unknown}) != nil {
		t.Fatal("unlisted media was learned from inventory")
	}
	empty, err := scheduler.NewWithCartridgeCatalog(catalogPolicy, map[string]scheduler.CartridgeType{})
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

func cartridgeStartupInventory(misclassified bool) map[scheduler.Resource]scheduler.ResourceState {
	return map[scheduler.Resource]scheduler.ResourceState{
		resource(scheduler.Drive, "d1"):   {Available: true, TapeHealth: scheduler.TapeHealthCleanSoon},
		resource(scheduler.Drive, "d2"):   {Available: true, ResidentVolume: "resident", ResidentSince: base},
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
		Misclassified bool
	}
	var input bootstrap
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &input); err != nil {
		t.Fatal(err)
	}
	a, err := scheduler.NewWithCartridgeCatalog(catalogPolicy, input.Catalog)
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
