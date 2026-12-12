package resource

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

var (
	defaultTapePath = regexp.MustCompile(`^st[0-9]+$`)
	genericSCSIPath = regexp.MustCompile(`^sg[0-9]+$`)
)

// SCSIPath describes a kernel path to a device. SCSIAddress and KernelName
// can change, and WWID may be absent.
type SCSIPath struct {
	KernelName       string `json:"kernel_name"`
	SCSIAddress      string `json:"scsi_address"`
	Vendor           string `json:"vendor"`
	Model            string `json:"model"`
	FirmwareRevision string `json:"firmware_revision"`
	WWID             string `json:"wwid,omitempty"`
	UnitSerial       string `json:"unit_serial,omitempty"`
	SerialStatus     string `json:"serial_status,omitempty"`
}

// DiscoverTapeDrives lists mode-0 paths without opening tape device nodes.
func DiscoverTapeDrives(sysfsRoot string) ([]SCSIPath, error) {
	return discoverPaths(filepath.Join(sysfsRoot, "class", "scsi_tape"), defaultTapePath, "", 0x01)
}

// DiscoverChangers lists medium changers (SCSI peripheral device type 8).
func DiscoverChangers(sysfsRoot string) ([]SCSIPath, error) {
	return discoverPaths(filepath.Join(sysfsRoot, "class", "scsi_generic"), genericSCSIPath, "8", 0x08)
}

func discoverPaths(class string, names *regexp.Regexp, peripheralType string, vpdType byte) ([]SCSIPath, error) {
	paths := make([]SCSIPath, 0)
	entries, err := os.ReadDir(class)
	if errors.Is(err, fs.ErrNotExist) {
		return paths, nil
	}
	if err != nil {
		return nil, err
	}

	for _, entry := range entries {
		if !names.MatchString(entry.Name()) {
			continue
		}

		path, selected, err := readBoundSCSIPath(entry.Name(), filepath.Join(class, entry.Name(), "device"), peripheralType, vpdType)
		if err != nil {
			return nil, err
		}
		if selected {
			paths = append(paths, path)
		}
	}
	return paths, nil
}

func readBoundSCSIPath(kernelName, alias, peripheralType string, vpdType byte) (SCSIPath, bool, error) {
	device, err := filepath.EvalSymlinks(alias)
	if err != nil {
		return SCSIPath{}, false, err
	}
	pinned, err := os.OpenRoot(device)
	if err != nil {
		return SCSIPath{}, false, err
	}
	defer pinned.Close()
	identity, err := pinned.Stat(".")
	if err != nil {
		return SCSIPath{}, false, err
	}
	checkBinding := func() error {
		current, err := filepath.EvalSymlinks(alias)
		if err != nil {
			return err
		}
		observed, err := os.Stat(alias)
		if err != nil {
			return err
		}
		if current != device || !os.SameFile(identity, observed) {
			return fmt.Errorf("SCSI device binding changed for %s", kernelName)
		}
		return nil
	}
	if err := checkBinding(); err != nil {
		return SCSIPath{}, false, err
	}
	selected := true
	if peripheralType != "" {
		value, err := fs.ReadFile(pinned.FS(), "type")
		if err != nil {
			return SCSIPath{}, false, err
		}
		selected = strings.TrimSpace(string(value)) == peripheralType
	}
	var path SCSIPath
	if selected {
		path, err = readSCSIPath(kernelName, filepath.Base(device), pinned, vpdType)
		if err != nil {
			return SCSIPath{}, false, err
		}
	}
	if err := checkBinding(); err != nil {
		return SCSIPath{}, false, err
	}
	return path, selected, nil
}

func readSCSIPath(kernelName, scsiAddress string, device *os.Root, vpdType byte) (SCSIPath, error) {
	path := SCSIPath{KernelName: kernelName, SCSIAddress: scsiAddress}

	attributes := []struct {
		name string
		dest *string
	}{
		{name: "vendor", dest: &path.Vendor},
		{name: "model", dest: &path.Model},
		{name: "rev", dest: &path.FirmwareRevision},
		{name: "wwid", dest: &path.WWID},
	}
	for _, attribute := range attributes {
		data, err := fs.ReadFile(device.FS(), attribute.name)
		if attribute.name == "wwid" && errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return SCSIPath{}, err
		}
		*attribute.dest = strings.TrimSpace(string(data))
	}
	path.UnitSerial, path.SerialStatus = readUnitSerial(device, vpdType)
	return path, nil
}
