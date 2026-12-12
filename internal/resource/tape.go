package resource

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

var defaultTapePath = regexp.MustCompile(`^st[0-9]+$`)

// TapeDrive describes a kernel path to a tape drive. SCSIAddress and
// KernelName can change, and WWID may be absent.
type TapeDrive struct {
	KernelName       string `json:"kernel_name"`
	SCSIAddress      string `json:"scsi_address"`
	Vendor           string `json:"vendor"`
	Model            string `json:"model"`
	FirmwareRevision string `json:"firmware_revision"`
	WWID             string `json:"wwid,omitempty"`
}

// DiscoverTapeDrives reads Linux sysfs without opening any tape device nodes.
// Each mode-0 path is listed once, even if the kernel exposes other mode aliases.
func DiscoverTapeDrives(sysfsRoot string) ([]TapeDrive, error) {
	tapeClass := filepath.Join(sysfsRoot, "class", "scsi_tape")
	drives := make([]TapeDrive, 0)
	entries, err := os.ReadDir(tapeClass)
	if errors.Is(err, fs.ErrNotExist) {
		return drives, nil
	}
	if err != nil {
		return nil, err
	}

	for _, entry := range entries {
		if !defaultTapePath.MatchString(entry.Name()) {
			continue
		}

		device, err := filepath.EvalSymlinks(filepath.Join(tapeClass, entry.Name(), "device"))
		if err != nil {
			return nil, err
		}

		drive := TapeDrive{KernelName: entry.Name(), SCSIAddress: filepath.Base(device)}
		attributes := []struct {
			name string
			dest *string
		}{
			{name: "vendor", dest: &drive.Vendor},
			{name: "model", dest: &drive.Model},
			{name: "rev", dest: &drive.FirmwareRevision},
			{name: "wwid", dest: &drive.WWID},
		}
		for _, attribute := range attributes {
			data, err := os.ReadFile(filepath.Join(device, attribute.name))
			if attribute.name == "wwid" && errors.Is(err, fs.ErrNotExist) {
				continue
			}
			if err != nil {
				return nil, err
			}
			*attribute.dest = strings.TrimSpace(string(data))
		}
		drives = append(drives, drive)
	}

	return drives, nil
}
