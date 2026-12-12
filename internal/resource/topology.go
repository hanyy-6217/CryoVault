package resource

import (
	"fmt"
	"sort"
	"strings"
)

type ElementKind string

const (
	StorageElement ElementKind = "storage"
	ImportExport   ElementKind = "import_export"
	DriveElement   ElementKind = "drive"
)

type VolumeLocation struct {
	Library string      `json:"library_wwid"`
	Kind    ElementKind `json:"kind"`
	Address uint32      `json:"address"`
}

type ObservedVolume struct {
	Barcode  string         `json:"barcode"`
	Location VolumeLocation `json:"location"`
}

type VolumeBinding struct {
	Barcode  string         `json:"barcode"`
	Pool     string         `json:"pool"`
	Expected VolumeLocation `json:"expected"`
}

type TopologyInput struct {
	Inventory Inventory        `json:"inventory"`
	Bindings  []VolumeBinding  `json:"bindings"`
	Observed  []ObservedVolume `json:"observed"`
}

type TopologyChange struct {
	Barcode  string          `json:"barcode"`
	Pool     string          `json:"pool,omitempty"`
	State    string          `json:"state"`
	Expected *VolumeLocation `json:"expected,omitempty"`
	Observed *VolumeLocation `json:"observed,omitempty"`
}

// ReconcileTopology compares explicit inventory evidence with policy bindings.
// A report never publishes a new binding or grants hardware access.
func ReconcileTopology(input TopologyInput) ([]TopologyChange, error) {
	changers := make(map[string]bool)
	for _, device := range input.Inventory.Changers {
		if device.WWID == "" {
			continue
		}
		if _, exists := changers[device.WWID]; exists {
			return nil, fmt.Errorf("duplicate library identity %q", device.WWID)
		}
		changers[device.WWID] = device.IdentityStatus == "reported" && len(device.Paths) != 0
	}
	validate := func(barcode string, location VolumeLocation) error {
		if barcode == "" || strings.TrimSpace(barcode) != barcode {
			return fmt.Errorf("invalid barcode %q", barcode)
		}
		if !changers[location.Library] {
			return fmt.Errorf("volume %q uses an unavailable or ambiguous library %q", barcode, location.Library)
		}
		switch location.Kind {
		case StorageElement, ImportExport, DriveElement:
			return nil
		default:
			return fmt.Errorf("volume %q has unknown element kind %q", barcode, location.Kind)
		}
	}
	expected := make(map[string]VolumeBinding, len(input.Bindings))
	expectedElements := make(map[VolumeLocation]bool, len(input.Bindings))
	for _, binding := range input.Bindings {
		if err := validate(binding.Barcode, binding.Expected); err != nil {
			return nil, err
		}
		if _, exists := expected[binding.Barcode]; exists || expectedElements[binding.Expected] {
			return nil, fmt.Errorf("duplicate binding for volume %q or element %v", binding.Barcode, binding.Expected)
		}
		if binding.Pool == "" || strings.TrimSpace(binding.Pool) != binding.Pool {
			return nil, fmt.Errorf("missing pool for volume %q", binding.Barcode)
		}
		expected[binding.Barcode] = binding
		expectedElements[binding.Expected] = true
	}
	observed := make(map[string]VolumeLocation, len(input.Observed))
	observedElements := make(map[VolumeLocation]bool, len(input.Observed))
	for _, volume := range input.Observed {
		if err := validate(volume.Barcode, volume.Location); err != nil {
			return nil, err
		}
		if _, exists := observed[volume.Barcode]; exists || observedElements[volume.Location] {
			return nil, fmt.Errorf("duplicate observation for volume %q or element %v", volume.Barcode, volume.Location)
		}
		observed[volume.Barcode] = volume.Location
		observedElements[volume.Location] = true
	}
	report := make([]TopologyChange, 0, len(expected)+len(observed))
	for barcode, binding := range expected {
		found, exists := observed[barcode]
		entry := TopologyChange{Barcode: barcode, Pool: binding.Pool, Expected: &binding.Expected, State: "not_observed"}
		if exists {
			entry.Observed = &found
			entry.State = "matched"
			if found != binding.Expected {
				entry.State = "location_drift"
			}
		}
		report = append(report, entry)
	}
	for barcode, location := range observed {
		if _, bound := expected[barcode]; !bound {
			report = append(report, TopologyChange{Barcode: barcode, State: "unbound", Observed: &location})
		}
	}
	sort.Slice(report, func(i, j int) bool { return report[i].Barcode < report[j].Barcode })
	return report, nil
}
