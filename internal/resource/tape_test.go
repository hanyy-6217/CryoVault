package resource_test

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"cryovault/internal/resource"
)

func TestDiscoverTapeDrivesListsDefaultPathsOnce(t *testing.T) {
	root := t.TempDir()
	tapeClass := filepath.Join(root, "class", "scsi_tape")
	device := filepath.Join(root, "devices", "host1", "1:0:2:0")
	if err := os.MkdirAll(device, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, value := range map[string]string{
		"vendor": "IBM     \n",
		"model":  "ULT3580-TD9     \n",
		"rev":    "TEST\n",
		"wwid":   "naa.5000000000000001\n",
	} {
		if err := os.WriteFile(filepath.Join(device, name), []byte(value), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"st0", "nst0", "st0l", "nst0l"} {
		entry := filepath.Join(tapeClass, name)
		if err := os.MkdirAll(entry, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(device, filepath.Join(entry, "device")); err != nil {
			t.Fatal(err)
		}
	}

	got, err := resource.DiscoverTapeDrives(root)
	if err != nil {
		t.Fatal(err)
	}
	want := []resource.SCSIPath{{
		KernelName: "st0", SCSIAddress: "1:0:2:0", Vendor: "IBM",
		Model: "ULT3580-TD9", FirmwareRevision: "TEST", WWID: "naa.5000000000000001",
		SerialStatus: resource.SerialMissing,
	}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("discovered %#v, want %#v", got, want)
	}
}
