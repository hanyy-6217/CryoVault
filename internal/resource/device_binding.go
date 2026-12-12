package resource

import (
	"errors"
	"regexp"
	"slices"
	"strings"
)

type DeviceRole string

const (
	TapeRole    DeviceRole = "tape"
	ChangerRole DeviceRole = "changer"

	BindingMatched          = "matched"
	BindingNotObserved      = "not_observed"
	BindingSerialUnverified = "serial_unverified"
	BindingConflict         = "identity_conflict"
	BindingPathDrift        = "path_drift"
	BindingPathReassigned   = "path_reassigned"
)

type PathIdentity struct {
	KernelName  string `json:"kernel_name"`
	SCSIAddress string `json:"scsi_address"`
}

type DeviceBinding struct {
	Role       DeviceRole     `json:"role"`
	WWID       string         `json:"wwid"`
	UnitSerial string         `json:"unit_serial"`
	Paths      []PathIdentity `json:"paths"`
}

type BindingReport struct {
	State    string         `json:"state"`
	Observed *SCSIDevice    `json:"observed,omitempty"`
	Added    []PathIdentity `json:"added,omitempty"`
	Missing  []PathIdentity `json:"missing,omitempty"`
}

var scsiAddress = regexp.MustCompile(`^[0-9]+:[0-9]+:[0-9]+:[0-9]+$`)

// CompareDeviceBinding reports evidence against an explicit baseline.
// A successful comparison establishes inventory agreement only. HAL owns
// any I/O permission and must still validate the actual device at use time.
func CompareDeviceBinding(binding DeviceBinding, inventory Inventory) (BindingReport, error) {
	var devices, otherRole []SCSIDevice
	var names *regexp.Regexp
	switch binding.Role {
	case TapeRole:
		devices, otherRole, names = inventory.TapeDrives, inventory.Changers, defaultTapePath
	case ChangerRole:
		devices, otherRole, names = inventory.Changers, inventory.TapeDrives, genericSCSIPath
	default:
		return BindingReport{}, errors.New("unknown device binding role")
	}
	if binding.WWID == "" || strings.TrimSpace(binding.WWID) != binding.WWID ||
		binding.UnitSerial == "" || strings.TrimSpace(binding.UnitSerial) != binding.UnitSerial ||
		!validSerial(binding.UnitSerial) || len(binding.Paths) == 0 {
		return BindingReport{}, errors.New("device binding requires explicit WWID, unit serial and paths")
	}
	kernels, addresses := make(map[string]bool), make(map[string]bool)
	for _, path := range binding.Paths {
		if !names.MatchString(path.KernelName) || !scsiAddress.MatchString(path.SCSIAddress) ||
			kernels[path.KernelName] || addresses[path.SCSIAddress] {
			return BindingReport{}, errors.New("invalid or duplicate kernel name or address in device binding")
		}
		kernels[path.KernelName], addresses[path.SCSIAddress] = true, true
	}

	report := BindingReport{State: BindingNotObserved}
	foreignKernels, foreignAddresses := make(map[string]bool), make(map[string]bool)
	for i := range devices {
		device := &devices[i]
		if device.WWID == binding.WWID {
			if report.Observed != nil {
				report.State = BindingConflict
				return report, nil
			}
			report.Observed = device
			continue
		}
		for _, path := range device.Paths {
			foreignKernels[path.KernelName], foreignAddresses[path.SCSIAddress] = true, true
		}
	}
	// Kernel names belong to their role, but SCSI addresses identify a
	// device across class scans. A reused address can also mean it was
	// rebound between the tape and changer observations.
	for _, device := range otherRole {
		for _, path := range device.Paths {
			foreignAddresses[path.SCSIAddress] = true
		}
	}
	reassigned := false
	for _, path := range binding.Paths {
		if foreignKernels[path.KernelName] || foreignAddresses[path.SCSIAddress] {
			reassigned = true
			break
		}
	}
	device := report.Observed
	if device == nil {
		if reassigned {
			report.State = BindingPathReassigned
		}
		return report, nil
	}

	if device.IdentityStatus != "reported" || len(device.Paths) == 0 ||
		(device.UnitSerial != "" && device.UnitSerial != binding.UnitSerial) {
		report.State = BindingConflict
		return report, nil
	}
	if device.SerialStatus != SerialReported {
		report.State = BindingSerialUnverified
		return report, nil
	}
	seen := make(map[PathIdentity]bool)
	observedKernels, observedAddresses := make(map[string]bool), make(map[string]bool)
	for _, path := range device.Paths {
		id := PathIdentity{KernelName: path.KernelName, SCSIAddress: path.SCSIAddress}
		if !names.MatchString(id.KernelName) || !scsiAddress.MatchString(id.SCSIAddress) ||
			observedKernels[id.KernelName] || observedAddresses[id.SCSIAddress] ||
			foreignKernels[id.KernelName] || foreignAddresses[id.SCSIAddress] ||
			path.WWID != binding.WWID || path.UnitSerial != binding.UnitSerial || path.SerialStatus != SerialReported {
			report.State = BindingConflict
			return report, nil
		}
		observedKernels[id.KernelName], observedAddresses[id.SCSIAddress] = true, true
		seen[id] = true
	}
	report.Added, report.Missing = pathChanges(binding.Paths, seen)
	switch {
	case reassigned:
		report.State = BindingPathReassigned
	case len(report.Added) > 0 || len(report.Missing) > 0:
		report.State = BindingPathDrift
	default:
		report.State = BindingMatched
	}
	return report, nil
}

func pathChanges(expected []PathIdentity, seen map[PathIdentity]bool) (added, missing []PathIdentity) {
	for _, path := range expected {
		if !seen[path] {
			missing = append(missing, path)
		}
		delete(seen, path)
	}
	for path := range seen {
		added = append(added, path)
	}
	order := func(a, b PathIdentity) int {
		if result := strings.Compare(a.KernelName, b.KernelName); result != 0 {
			return result
		}
		return strings.Compare(a.SCSIAddress, b.SCSIAddress)
	}
	slices.SortFunc(added, order)
	slices.SortFunc(missing, order)
	return added, missing
}
