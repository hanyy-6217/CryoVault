package resource_test

import (
	"os"
	"path/filepath"
	"testing"

	"cryovault/internal/resource"
)

func TestInventoryGroupsPathsWithoutGuessingMissingIdentities(t *testing.T) {
	root := t.TempDir()
	addPath(t, root, "scsi_tape", "st0", "3:0:0:0", "1", "LTO9", "naa.tape")
	addPath(t, root, "scsi_tape", "st1", "3:0:1:0", "1", "LTO9", "naa.tape")
	addPath(t, root, "scsi_tape", "st2", "3:0:2:0", "1", "LTO8", "")
	addPath(t, root, "scsi_tape", "st3", "3:0:3:0", "1", "LTO8", "")
	addPath(t, root, "scsi_generic", "sg0", "3:0:0:1", "8", "changer", "naa.changer")
	addPath(t, root, "scsi_generic", "sg1", "3:0:1:1", "8", "changer", "naa.changer")
	addPath(t, root, "scsi_generic", "sg2", "3:0:0:0", "1", "LTO9", "naa.tape")

	got, err := resource.DiscoverInventory(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.TapeDrives) != 3 || len(got.Changers) != 1 {
		t.Fatalf("expected 3 drive groups and 1 changer group, got %+v", got)
	}
	drive, changer := got.TapeDrives[0], got.Changers[0]
	if drive.WWID != "naa.tape" || changer.WWID != "naa.changer" ||
		len(drive.Paths) != 2 || len(changer.Paths) != 2 {
		t.Fatalf("expected two paths for each reported device, got %+v", got)
	}
	for _, unknown := range got.TapeDrives[1:] {
		if unknown.IdentityStatus != "unidentified" || len(unknown.Paths) != 1 {
			t.Fatalf("unexpected identity for unverified path: %+v", unknown)
		}
	}
}

func TestInventoryFlagsConflictingPaths(t *testing.T) {
	root := t.TempDir()
	addPath(t, root, "scsi_tape", "st0", "3:0:0:0", "1", "LTO9", "naa.tape")
	addPath(t, root, "scsi_tape", "st1", "3:0:1:0", "1", "LTO8", "naa.tape")

	got, err := resource.DiscoverInventory(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.TapeDrives) != 1 || got.TapeDrives[0].IdentityStatus != "conflicting" {
		t.Fatalf("inventory must identify the WWID conflict: %+v", got)
	}
}

func addPath(t *testing.T, root, class, name, address, deviceType, model, wwid string) {
	t.Helper()
	device := filepath.Join(root, "devices", address)
	classPath := filepath.Join(root, "class", class, name)
	for _, path := range []string{device, classPath} {
		if err := os.MkdirAll(path, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	attributes := map[string]string{"type": deviceType, "model": model, "vendor": "IBM", "rev": "TEST"}
	if wwid != "" {
		attributes["wwid"] = wwid
	}
	for key, value := range attributes {
		if err := os.WriteFile(filepath.Join(device, key), []byte(value+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(device, filepath.Join(classPath, "device")); err != nil {
		t.Fatal(err)
	}
}
