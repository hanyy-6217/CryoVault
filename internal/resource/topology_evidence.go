package resource

import (
	"fmt"
	"maps"
	"strings"
	"time"
)

// LibraryElementSnapshot is the evidence envelope emitted by the read-only
// library inventory collector. The reconciliation report grants no device access.
type LibraryElementSnapshot struct {
	ObservedAt  time.Time        `json:"observed_at"`
	SCSIAddress string           `json:"changer_scsi_address"`
	WWID        string           `json:"changer_wwid"`
	Serial      string           `json:"changer_serial"`
	Elements    []LibraryElement `json:"elements"`
	Observed    []ObservedVolume `json:"observed,omitempty"`
}

type LibraryElement struct {
	Address     *uint16     `json:"address"`
	Kind        ElementKind `json:"kind"`
	Full        *bool       `json:"full"`
	Barcode     *string     `json:"barcode"`
	Exception   *bool       `json:"exception"`
	ASC         *uint8      `json:"asc"`
	ASCQ        *uint8      `json:"ascq"`
	Accessible  *bool       `json:"accessible,omitempty"`
	DriveSerial string      `json:"drive_serial,omitempty"`
	Product     string      `json:"product,omitempty"`
}

type elementState struct {
	kind                        ElementKind
	barcode, driveSerial, model string
	full, exception, accessible bool
	asc, ascq                   uint8
}

type libraryEvidence struct {
	device   SCSIDevice
	paths    map[string]bool
	elements map[uint16]elementState
}

func reconcileElementSnapshots(changers map[string]SCSIDevice, tapeDrives []SCSIDevice, bindings []VolumeBinding, snapshots []LibraryElementSnapshot) ([]ObservedVolume, error) {
	if len(snapshots) == 0 {
		return nil, fmt.Errorf("element snapshots are empty")
	}
	libraries := make(map[string]*libraryEvidence, len(changers))
	for wwid, device := range changers {
		libraries[wwid] = &libraryEvidence{device: device, paths: make(map[string]bool)}
	}

	for _, snapshot := range snapshots {
		library := libraries[snapshot.WWID]
		if library == nil || library.device.IdentityStatus != "reported" ||
			library.device.SerialStatus != SerialReported || library.device.UnitSerial == "" ||
			snapshot.Serial != library.device.UnitSerial || snapshot.ObservedAt.IsZero() {
			return nil, fmt.Errorf("element snapshot has an unavailable or mismatched identity for %q", snapshot.WWID)
		}
		matches := 0
		for _, path := range library.device.Paths {
			if snapshot.SCSIAddress != "" && path.SCSIAddress == snapshot.SCSIAddress &&
				path.WWID == snapshot.WWID && path.SerialStatus == SerialReported && path.UnitSerial == snapshot.Serial {
				matches++
			}
		}
		if matches != 1 || library.paths[snapshot.SCSIAddress] {
			return nil, fmt.Errorf("element snapshot has an unknown, ambiguous or repeated path %q", snapshot.SCSIAddress)
		}

		states, err := normalizeLibraryElements(snapshot.Elements)
		if err != nil {
			return nil, err
		}
		if library.elements != nil && !maps.Equal(library.elements, states) {
			return nil, fmt.Errorf("element snapshots disagree across paths for %q", snapshot.WWID)
		}
		if snapshot.Observed != nil {
			projection := projectElements(snapshot.WWID, states)
			if len(snapshot.Observed) != len(projection) {
				return nil, fmt.Errorf("element snapshot projection disagrees for %q", snapshot.WWID)
			}
			for _, volume := range snapshot.Observed {
				if expected, found := projection[volume.Barcode]; !found || volume.Location != expected {
					return nil, fmt.Errorf("element snapshot projection disagrees for volume %q", volume.Barcode)
				}
				delete(projection, volume.Barcode)
			}
		}
		library.elements = states
		library.paths[snapshot.SCSIAddress] = true
	}

	for _, binding := range bindings {
		if library := libraries[binding.Expected.Library]; library == nil || library.elements == nil {
			return nil, fmt.Errorf("no element snapshots for bound library %q", binding.Expected.Library)
		}
	}
	drives := make(map[string][]SCSIDevice)
	for _, drive := range tapeDrives {
		drives[drive.UnitSerial] = append(drives[drive.UnitSerial], drive)
	}
	seenDrives := make(map[string]bool)
	var observed []ObservedVolume
	for wwid, library := range libraries {
		if library.elements == nil {
			continue
		}
		if len(library.paths) != len(library.device.Paths) {
			return nil, fmt.Errorf("element snapshots are missing inventory paths for %q", wwid)
		}
		for address, element := range library.elements {
			if element.kind != DriveElement {
				continue
			}
			candidates := drives[element.driveSerial]
			if seenDrives[element.driveSerial] || len(candidates) != 1 || !matchesDriveElement(candidates[0], element) {
				return nil, fmt.Errorf("library %q drive element %d disagrees with inventory", wwid, address)
			}
			seenDrives[element.driveSerial] = true
		}
		for barcode, location := range projectElements(wwid, library.elements) {
			observed = append(observed, ObservedVolume{Barcode: barcode, Location: location})
		}
	}
	return observed, nil
}

func matchesDriveElement(device SCSIDevice, element elementState) bool {
	if device.IdentityStatus != "reported" || device.SerialStatus != SerialReported ||
		device.WWID == "" || len(device.Paths) == 0 {
		return false
	}
	for _, path := range device.Paths {
		if path.WWID != device.WWID || path.UnitSerial != element.driveSerial ||
			path.SerialStatus != SerialReported || path.Model != element.model {
			return false
		}
	}
	return true
}

func normalizeLibraryElements(elements []LibraryElement) (map[uint16]elementState, error) {
	states := make(map[uint16]elementState, len(elements))
	kinds := make(map[ElementKind]bool)
	barcodes := make(map[string]bool)
	serials := make(map[string]bool)
	for _, element := range elements {
		if element.Address == nil || element.Full == nil || element.Exception == nil || element.ASC == nil || element.ASCQ == nil {
			return nil, fmt.Errorf("element snapshot omits an address or status field")
		}
		address := *element.Address
		if _, duplicate := states[address]; duplicate {
			return nil, fmt.Errorf("duplicate physical element address %d", address)
		}
		state := elementState{kind: element.Kind, driveSerial: element.DriveSerial, model: element.Product,
			full: *element.Full, exception: *element.Exception, asc: *element.ASC, ascq: *element.ASCQ}
		switch element.Kind {
		case "transport":
			if element.Accessible != nil {
				return nil, fmt.Errorf("transport element %d has an unsupported accessibility flag", address)
			}
		case StorageElement, ImportExport, DriveElement:
			if element.Accessible == nil {
				return nil, fmt.Errorf("element %d omits its accessibility status", address)
			}
			state.accessible = *element.Accessible
		default:
			return nil, fmt.Errorf("element %d has unknown kind %q", address, element.Kind)
		}
		if element.Kind == DriveElement {
			if state.driveSerial == "" || state.model == "" || serials[state.driveSerial] {
				return nil, fmt.Errorf("element %d has a missing or repeated drive identity", address)
			}
			serials[state.driveSerial] = true
		} else if state.driveSerial != "" || state.model != "" {
			return nil, fmt.Errorf("non-drive element %d has a drive identity", address)
		}
		if element.Barcode != nil {
			barcode := *element.Barcode
			if !state.full || barcode == "" || strings.TrimSpace(barcode) != barcode || !validSerial(barcode) || barcodes[barcode] {
				return nil, fmt.Errorf("element %d has an invalid, inconsistent or repeated barcode", address)
			}
			barcodes[barcode] = true
			state.barcode = barcode
		}
		states[address] = state
		kinds[element.Kind] = true
	}
	if !kinds["transport"] || !kinds[StorageElement] || !kinds[DriveElement] {
		return nil, fmt.Errorf("element snapshot is missing required element kinds")
	}
	return states, nil
}

func projectElements(wwid string, elements map[uint16]elementState) map[string]VolumeLocation {
	observed := make(map[string]VolumeLocation)
	for address, state := range elements {
		if state.accessible && !state.exception && state.asc == 0 && state.ascq == 0 && state.barcode != "" {
			observed[state.barcode] = VolumeLocation{Library: wwid, Kind: state.kind, Address: uint32(address)}
		}
	}
	return observed
}
