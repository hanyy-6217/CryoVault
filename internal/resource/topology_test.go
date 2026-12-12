package resource

import "testing"

func TestReconcileTopologyPreservesPoolAcrossLibraries(t *testing.T) {
	location := func(library string, address uint32) VolumeLocation {
		return VolumeLocation{Library: library, Kind: StorageElement, Address: address}
	}
	input := TopologyInput{
		Inventory: GroupInventory(nil, []SCSIPath{{WWID: "a"}, {WWID: "a"}, {WWID: "b"}}),
		Bindings: []VolumeBinding{
			{Barcode: "A", Pool: "protected", Expected: location("a", 7)},
			{Barcode: "B", Pool: "protected", Expected: location("a", 8)},
			{Barcode: "C", Pool: "backup", Expected: location("a", 9)},
		},
		Observed: []ObservedVolume{
			{Barcode: "A", Location: location("a", 7)},
			{Barcode: "B", Location: location("b", 8)},
			{Barcode: "D", Location: location("b", 9)},
		},
	}
	report, err := ReconcileTopology(input)
	if err != nil {
		t.Fatal(err)
	}
	for i, state := range []string{"matched", "location_drift", "not_observed", "unbound"} {
		if len(report) != 4 || report[i].State != state {
			t.Fatalf("unexpected report: %+v", report)
		}
	}
	if report[1].Pool != "protected" || report[1].Expected.Library != "a" || report[1].Observed.Library != "b" {
		t.Fatalf("movement changed the binding: %+v", report[1])
	}
}

func TestReconcileTopologyRejectsAmbiguousEvidence(t *testing.T) {
	input := TopologyInput{
		Inventory: GroupInventory(nil, []SCSIPath{{WWID: "a"}}),
		Observed: []ObservedVolume{
			{Barcode: "A", Location: VolumeLocation{Library: "a", Kind: StorageElement, Address: 7}},
			{Barcode: "B", Location: VolumeLocation{Library: "a", Kind: StorageElement, Address: 7}},
		},
	}
	if _, err := ReconcileTopology(input); err == nil {
		t.Fatal("accepted two cartridges in one element")
	}
	input.Observed = input.Observed[:1]
	input.Inventory = GroupInventory(nil, []SCSIPath{{WWID: "a", Vendor: "X"}, {WWID: "a", Vendor: "Y"}})
	if _, err := ReconcileTopology(input); err == nil {
		t.Fatal("used a conflicting changer identity")
	}
	reported := GroupInventory(nil, []SCSIPath{{WWID: "a"}}).Changers[0]
	conflicting := input.Inventory.Changers[0]
	for _, order := range [][]SCSIDevice{{reported, conflicting}, {conflicting, reported}} {
		input.Inventory.Changers = order
		if _, err := ReconcileTopology(input); err == nil {
			t.Fatal("duplicate identity hid a conflicting report")
		}
	}
}
