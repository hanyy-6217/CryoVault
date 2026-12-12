package resource

import (
	"slices"
	"strings"
	"testing"
	"time"
)

func evidenceField[T any](value T) *T { return &value }

func evidenceFixture() TopologyInput {
	element := func(address uint16, kind ElementKind, full bool) LibraryElement {
		item := LibraryElement{Address: &address, Kind: kind, Full: &full, Exception: evidenceField(false),
			ASC: evidenceField(uint8(0)), ASCQ: evidenceField(uint8(0))}
		if kind != "transport" {
			item.Accessible = evidenceField(true)
		}
		return item
	}
	transport := element(0, "transport", false)
	drive := element(1, DriveElement, false)
	drive.DriveSerial, drive.Product = "DRIVE-A", "ULT3580-TD9"
	storage := element(1001, StorageElement, true)
	storage.Barcode = evidenceField("RC-TEST")
	unknown := element(1002, StorageElement, true)
	unhealthy := element(101, ImportExport, true)
	unhealthy.Barcode = evidenceField("CLN-TEST")
	unhealthy.ASCQ = evidenceField(uint8(3))
	layout := []LibraryElement{transport, drive, storage, unknown, unhealthy}
	location := VolumeLocation{Library: "lib", Kind: StorageElement, Address: 1001}
	source := func(path string) LibraryElementSnapshot {
		return LibraryElementSnapshot{WWID: "lib", Serial: "LIB-A", SCSIAddress: path, ObservedAt: time.Unix(1, 0),
			Elements: slices.Clone(layout), Observed: []ObservedVolume{{Barcode: "RC-TEST", Location: location}}}
	}
	return TopologyInput{
		Inventory: GroupInventory([]SCSIPath{
			{KernelName: "st0", SCSIAddress: "2:0:0:0", WWID: "drive", UnitSerial: "DRIVE-A",
				SerialStatus: SerialReported, Model: "ULT3580-TD9"},
		}, []SCSIPath{
			{KernelName: "sg0", SCSIAddress: "2:0:1:0", WWID: "lib", UnitSerial: "LIB-A", SerialStatus: SerialReported},
			{KernelName: "sg1", SCSIAddress: "3:0:1:0", WWID: "lib", UnitSerial: "LIB-A", SerialStatus: SerialReported},
		}),
		Bindings: []VolumeBinding{
			{Barcode: "RC-TEST", Pool: "data", Expected: location},
			{Barcode: "CLN-TEST", Pool: "cleaning", Expected: VolumeLocation{Library: "lib", Kind: ImportExport, Address: 101}},
		},
		ElementSnapshots: []LibraryElementSnapshot{source("2:0:1:0"), source("3:0:1:0")},
	}
}

func TestReconcileTopologyUsesCompleteIdentityBoundElements(t *testing.T) {
	input := evidenceFixture()
	slices.Reverse(input.ElementSnapshots[1].Elements)
	report, err := ReconcileTopology(input)
	if err != nil || len(report) != 2 {
		t.Fatalf("bound reconciliation failed: %+v, %v", report, err)
	}
	if report[0].Barcode != "CLN-TEST" || report[0].State != "not_observed" ||
		report[1].Barcode != "RC-TEST" || report[1].State != "matched" || report[1].Observed.Address != 1001 {
		t.Fatalf("unexpected bound observations: %+v", report)
	}
}

func TestReconcileTopologyRejectsConflictingElementEvidence(t *testing.T) {
	for _, tc := range []struct {
		name, message string
		change        func(*TopologyInput)
	}{
		{"unknown path", "unknown, ambiguous or repeated path", func(i *TopologyInput) {
			i.ElementSnapshots[1].SCSIAddress = "9:0:1:0"
		}},
		{"repeat path", "unknown, ambiguous or repeated path", func(i *TopologyInput) {
			i.ElementSnapshots[1].SCSIAddress = i.ElementSnapshots[0].SCSIAddress
		}},
		{"wrong serial", "mismatched identity", func(i *TopologyInput) {
			i.ElementSnapshots[1].Serial = "LIB-B"
		}},
		{"missing alias", "missing inventory paths", func(i *TopologyInput) {
			i.ElementSnapshots = i.ElementSnapshots[:1]
		}},
		{"occupancy differs outside projection", "disagree across paths", func(i *TopologyInput) {
			i.ElementSnapshots[1].Elements[3].Full = evidenceField(false)
		}},
		{"wrong drive model on both paths", "drive element 1 disagrees", func(i *TopologyInput) {
			for j := range i.ElementSnapshots {
				i.ElementSnapshots[j].Elements[1].Product = "ULT3580-TD8"
			}
		}},
		{"mismatched projection", "projection disagrees", func(i *TopologyInput) {
			i.ElementSnapshots[0].Observed[0].Location.Address++
		}},
		{"same address across kinds", "duplicate physical element address", func(i *TopologyInput) {
			i.ElementSnapshots[0].Elements[4].Address = i.ElementSnapshots[0].Elements[2].Address
		}},
		{"omitted status", "omits an address or status field", func(i *TopologyInput) {
			i.ElementSnapshots[0].Elements[4].Exception = nil
		}},
		{"mixed source", "either flat observations or element snapshots", func(i *TopologyInput) {
			i.Observed = i.ElementSnapshots[0].Observed
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := evidenceFixture()
			tc.change(&input)
			report, err := ReconcileTopology(input)
			if report != nil || err == nil || !strings.Contains(err.Error(), tc.message) {
				t.Fatalf("accepted unusable evidence or returned wrong error: %+v, %v", report, err)
			}
		})
	}
}
