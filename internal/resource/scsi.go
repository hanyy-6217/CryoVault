package resource

import (
	"errors"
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

		device, err := filepath.EvalSymlinks(filepath.Join(class, entry.Name(), "device"))
		if err != nil {
			return nil, err
		}
		if peripheralType != "" {
			value, err := os.ReadFile(filepath.Join(device, "type"))
			if err != nil {
				return nil, err
			}
			if strings.TrimSpace(string(value)) != peripheralType {
				continue
			}
		}

		path, err := readSCSIPath(entry.Name(), device, vpdType)
		if err != nil {
			return nil, err
		}
		paths = append(paths, path)
	}

	return paths, nil
}

func readSCSIPath(kernelName, device string, vpdType byte) (SCSIPath, error) {
	path := SCSIPath{KernelName: kernelName, SCSIAddress: filepath.Base(device)}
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
		data, err := os.ReadFile(filepath.Join(device, attribute.name))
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
