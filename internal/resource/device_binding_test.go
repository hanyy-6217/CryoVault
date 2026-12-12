package resource_test

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"cryovault/internal/resource"
)

func serialPage(kind byte, serial string) []byte {
	header := binary.BigEndian.AppendUint16([]byte{kind, 0x80}, uint16(len(serial)))
	return append(header, serial...)
}

func deviceAttribute(t *testing.T, root, address, name string, value []byte) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(root, "devices", address, name), value, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestSerialDiscoveryAllowsBothSourcesAndSeparatesRoles(t *testing.T) {
	root := t.TempDir()
	addPath(t, root, "scsi_tape", "st0", "3:0:0:0", "1", "LTO9", "naa.tape")
	addPath(t, root, "scsi_tape", "st1", "3:0:1:0", "1", "LTO9", "naa.tape")
	addPath(t, root, "scsi_generic", "sg1", "3:0:0:1", "8", "changer", "naa.changer")
	deviceAttribute(t, root, "3:0:0:0", "vpd_pg80", serialPage(1, "  Tape-SN  "))
	deviceAttribute(t, root, "3:0:0:0", "serial", []byte("Tape-SN\n"))
	deviceAttribute(t, root, "3:0:1:0", "serial", []byte("  Tape-SN\n"))
	deviceAttribute(t, root, "3:0:0:1", "vpd_pg80", serialPage(8, "Library-SN"))

	inventory, err := resource.DiscoverInventory(root)
	if err != nil {
		t.Fatal(err)
	}
	for role, device := range map[string]resource.SCSIDevice{
		"Tape-SN": inventory.TapeDrives[0], "Library-SN": inventory.Changers[0],
	} {
		if device.UnitSerial != role || device.SerialStatus != resource.SerialReported ||
			device.IdentityStatus != "reported" {
			t.Fatalf("expected complete serial evidence for %s: %+v", role, device)
		}
	}
}

func TestMalformedAndContradictorySerialEvidence(t *testing.T) {
	wrongPage := serialPage(1, "Tape-A")
	wrongPage[1] = 0x83
	truncated := serialPage(1, "Tape-A")
	truncated[3]++
	for _, tc := range []struct {
		name          string
		first         []byte
		second        []byte
		firstText     string
		wantStatus    string
		wantInventory string
	}{
		{name: "missing", wantStatus: resource.SerialMissing, wantInventory: "reported"},
		{name: "incomplete", first: serialPage(1, "Tape-A"), wantStatus: resource.SerialIncomplete, wantInventory: "reported"},
		{name: "alias disagreement", first: serialPage(1, "Tape-A"), second: serialPage(1, "Tape-B"),
			wantStatus: resource.SerialConflicting, wantInventory: "conflicting"},
		{name: "source disagreement", first: serialPage(1, "Tape-A"), firstText: "Tape-B",
			wantStatus: resource.SerialConflicting, wantInventory: "conflicting"},
		{name: "wrong page", first: wrongPage, wantStatus: resource.SerialMalformed, wantInventory: "conflicting"},
		{name: "wrong device type", first: serialPage(8, "Tape-A"), wantStatus: resource.SerialMalformed, wantInventory: "conflicting"},
		{name: "wrong page length", first: truncated, wantStatus: resource.SerialMalformed, wantInventory: "conflicting"},
		{name: "control byte", first: serialPage(1, "Tape-A\x00"), wantStatus: resource.SerialMalformed, wantInventory: "conflicting"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			addPath(t, root, "scsi_tape", "st0", "3:0:0:0", "1", "LTO9", "naa.tape")
			addPath(t, root, "scsi_tape", "st1", "3:0:1:0", "1", "LTO9", "naa.tape")
			if tc.first != nil {
				deviceAttribute(t, root, "3:0:0:0", "vpd_pg80", tc.first)
			}
			if tc.second != nil {
				deviceAttribute(t, root, "3:0:1:0", "vpd_pg80", tc.second)
			}
			if tc.firstText != "" {
				deviceAttribute(t, root, "3:0:0:0", "serial", []byte(tc.firstText))
			}
			inventory, err := resource.DiscoverInventory(root)
			if err != nil {
				t.Fatal(err)
			}
			device := inventory.TapeDrives[0]
			if device.SerialStatus != tc.wantStatus || device.IdentityStatus != tc.wantInventory {
				t.Fatalf("wanted status %s / %s, got %+v", tc.wantStatus, tc.wantInventory, device)
			}
		})
	}
}

func TestDeviceBindingComparesStablePairAcrossPathDrift(t *testing.T) {
	original := resource.PathIdentity{KernelName: "st0", SCSIAddress: "3:0:0:0"}
	replacement := resource.PathIdentity{KernelName: "st6", SCSIAddress: "4:0:0:0"}
	binding := resource.DeviceBinding{Role: resource.TapeRole, WWID: "naa.tape", UnitSerial: "A",
		Paths: []resource.PathIdentity{original}}
	reported := func(path resource.PathIdentity, wwid, serial string) resource.SCSIPath {
		return resource.SCSIPath{KernelName: path.KernelName, SCSIAddress: path.SCSIAddress,
			WWID: wwid, UnitSerial: serial, SerialStatus: resource.SerialReported}
	}
	evaluate := func(want string, paths ...resource.SCSIPath) resource.BindingReport {
		t.Helper()
		report, err := resource.CompareDeviceBinding(binding, resource.GroupInventory(paths, nil))
		if err != nil || report.State != want {
			t.Fatalf("want %s, got %+v (%v)", want, report, err)
		}
		return report
	}
	evaluate(resource.BindingNotObserved)
	evaluate(resource.BindingMatched, reported(original, "naa.tape", "A"))
	result := evaluate(resource.BindingPathDrift, reported(replacement, "naa.tape", "A"))
	if !reflect.DeepEqual(result.Added, []resource.PathIdentity{replacement}) ||
		!reflect.DeepEqual(result.Missing, []resource.PathIdentity{original}) {
		t.Fatalf("unexpected drift delta: %+v", result)
	}
	evaluate(resource.BindingPathReassigned, reported(replacement, "naa.tape", "A"), reported(original, "naa.other", "B"))
	evaluate(resource.BindingPathReassigned, reported(original, "naa.other", "A"))
	evaluate(resource.BindingConflict, reported(original, "naa.tape", "B"))
	evaluate(resource.BindingConflict, reported(original, "naa.tape", "A"), reported(replacement, "naa.tape", "B"))
	evaluate(resource.BindingConflict, reported(original, "naa.tape", "A"), reported(original, "naa.tape", "A"))
	unknown := reported(original, "naa.tape", "")
	unknown.SerialStatus = ""
	evaluate(resource.BindingSerialUnverified, unknown)
	evaluate(resource.BindingSerialUnverified, reported(original, "naa.tape", "A"),
		resource.SCSIPath{KernelName: replacement.KernelName, SCSIAddress: replacement.SCSIAddress, WWID: "naa.tape"})
}

func TestDeviceBindingRejectsConflictingNewPaths(t *testing.T) {
	binding := resource.DeviceBinding{
		Role: resource.TapeRole, WWID: "naa.drive", UnitSerial: "Drive-SN",
		Paths: []resource.PathIdentity{{KernelName: "st0", SCSIAddress: "3:0:0:0"}},
	}
	replacement := resource.SCSIPath{
		KernelName: "st5", SCSIAddress: "5:0:1:0", WWID: binding.WWID,
		UnitSerial: binding.UnitSerial, SerialStatus: resource.SerialReported,
	}
	for _, scenario := range []struct {
		name     string
		competes resource.SCSIPath
		changer  bool
	}{
		{name: "kernel name", competes: resource.SCSIPath{KernelName: "st5", SCSIAddress: "5:0:2:0"}},
		{name: "same role address", competes: resource.SCSIPath{KernelName: "st6", SCSIAddress: "5:0:1:0"}},
		{name: "cross-role address", competes: resource.SCSIPath{KernelName: "sg7", SCSIAddress: "5:0:1:0"}, changer: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			competing := scenario.competes
			competing.WWID = "naa.other"
			drives := []resource.SCSIPath{replacement}
			var changers []resource.SCSIPath
			if scenario.changer {
				changers = append(changers, competing)
			} else {
				drives = append(drives, competing)
			}
			report, err := resource.CompareDeviceBinding(binding, resource.GroupInventory(drives, changers))
			if err != nil || report.State != resource.BindingConflict {
				t.Fatalf("want identity conflict, got %+v (%v)", report, err)
			}
		})
	}
	reassigned := resource.SCSIPath{KernelName: "sg7", SCSIAddress: binding.Paths[0].SCSIAddress, WWID: "naa.other"}
	report, err := resource.CompareDeviceBinding(binding, resource.GroupInventory(nil, []resource.SCSIPath{reassigned}))
	if err != nil || report.State != resource.BindingPathReassigned {
		t.Fatalf("want path reassigned across roles, got %+v (%v)", report, err)
	}
}
