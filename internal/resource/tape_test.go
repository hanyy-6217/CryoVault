package resource_test

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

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

func TestDiscoverTapeRejectsRebindingDuringAttributeRead(t *testing.T) {
	for _, replaceDirectory := range []bool{false, true} {
		name := "alias"
		if replaceDirectory {
			name = "same-address-reuse"
		}
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			entry := filepath.Join(root, "class", "scsi_tape", "st2")
			device := filepath.Join(root, "devices", "1:0:2:0")
			replacement := filepath.Join(root, "devices", "1:0:3:0")
			for _, dir := range []string{entry, device, replacement} {
				if err := os.MkdirAll(dir, 0o755); err != nil {
					t.Fatal(err)
				}
			}
			for _, dir := range []string{device, replacement} {
				for _, attr := range []string{"vendor", "model", "rev", "wwid"} {
					if err := os.WriteFile(filepath.Join(dir, attr), []byte(filepath.Base(dir)+"\n"), 0o644); err != nil {
						t.Fatal(err)
					}
				}
			}
			alias := filepath.Join(entry, "device")
			if err := os.Symlink(device, alias); err != nil {
				t.Fatal(err)
			}
			fifo := filepath.Join(device, "vendor")
			if err := os.Remove(fifo); err != nil {
				t.Fatal(err)
			}
			if err := unix.Mkfifo(fifo, 0o600); err != nil {
				t.Fatal(err)
			}
			type observation struct {
				paths []resource.SCSIPath
				err   error
			}
			scanned := make(chan observation, 1)
			go func() {
				paths, err := resource.DiscoverTapeDrives(root)
				scanned <- observation{paths, err}
			}()
			deadline := time.After(3 * time.Second)
			wait := time.NewTicker(time.Millisecond)
			defer wait.Stop()
			var writer int
			for {
				fd, err := unix.Open(fifo, unix.O_WRONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
				if err == nil {
					writer = fd
					break
				}
				if !errors.Is(err, unix.ENXIO) {
					t.Fatal(err)
				}
				select {
				case result := <-scanned:
					t.Fatalf("scan ended before fixture released the attribute: %+v", result)
				case <-deadline:
					t.Fatal("scan never opened the attribute")
				case <-wait.C:
				}
			}
			output := os.NewFile(uintptr(writer), fifo)
			defer output.Close()
			if replaceDirectory {
				if err := os.Rename(device, device+"-old"); err != nil {
					t.Fatal(err)
				}
				if err := os.Rename(replacement, device); err != nil {
					t.Fatal(err)
				}
			} else {
				newAlias := alias + "-new"
				if err := os.Symlink(replacement, newAlias); err != nil {
					t.Fatal(err)
				}
				if err := os.Rename(newAlias, alias); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := output.Write([]byte("old vendor\n")); err != nil {
				t.Fatal(err)
			}
			if err := output.Close(); err != nil {
				t.Fatal(err)
			}
			select {
			case result := <-scanned:
				if result.err == nil || !strings.Contains(result.err.Error(), "SCSI device binding changed for st2") ||
					len(result.paths) != 0 {
					t.Fatalf("unexpected inventory after binding changed: %+v", result)
				}
			case <-deadline:
				t.Fatal("scan did not finish")
			}
			stable, err := resource.DiscoverTapeDrives(root)
			if err != nil || len(stable) != 1 || stable[0].WWID != "1:0:3:0" {
				t.Fatalf("fresh scan did not return the rebound device: %+v, %v", stable, err)
			}
		})
	}
}
