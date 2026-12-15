package resource

import "fmt"

// VerifyTapeTransferEndpoints checks the volume identity and availability of both
// endpoints using complete, identity-bound library evidence. An empty expected
// barcode requires an explicitly empty slot.
func VerifyTapeTransferEndpoints(input TopologyInput, source, target VolumeLocation, sourceBarcode, targetBarcode string) error {
	if source.Library == "" || source.Library != target.Library ||
		source.Address == target.Address || source.Address > 65535 || target.Address > 65535 ||
		!((source.Kind == StorageElement && target.Kind == ImportExport) ||
			(source.Kind == ImportExport && target.Kind == StorageElement)) {
		return fmt.Errorf("transfer requires distinct storage and import/export elements in one library")
	}
	if len(input.ElementSnapshots) == 0 {
		return fmt.Errorf("transfer requires complete element snapshots")
	}
	if _, err := ReconcileTopology(input); err != nil {
		return err
	}
	for _, snapshot := range input.ElementSnapshots {
		if snapshot.WWID != source.Library {
			continue
		}
		states, err := normalizeLibraryElements(snapshot.Elements)
		if err != nil {
			return err
		}
		for _, endpoint := range []struct {
			location VolumeLocation
			barcode  string
		}{{source, sourceBarcode}, {target, targetBarcode}} {
			element, found := states[uint16(endpoint.location.Address)]
			if !found || element.kind != endpoint.location.Kind || !element.accessible ||
				element.exception || element.asc != 0 || element.ascq != 0 {
				return fmt.Errorf("element %d is absent, inaccessible or abnormal", endpoint.location.Address)
			}
			if endpoint.barcode == "" && element.full {
				return fmt.Errorf("element %d is occupied", endpoint.location.Address)
			}
			if element.barcode != endpoint.barcode || element.full != (endpoint.barcode != "") {
				return fmt.Errorf("element %d barcode does not match %q", endpoint.location.Address, endpoint.barcode)
			}
		}
		// ReconcileTopology already proved all paths agree.
		return nil
	}
	return fmt.Errorf("no element snapshots for transfer library %q", source.Library)
}
