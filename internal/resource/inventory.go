package resource

// SCSIDevice groups paths that report the same WWID. A matching WWID is an
// inventory identity, independent of whether any path is authorized for I/O.
type SCSIDevice struct {
	WWID           string     `json:"wwid,omitempty"`
	IdentityStatus string     `json:"identity_status"`
	UnitSerial     string     `json:"unit_serial,omitempty"`
	SerialStatus   string     `json:"serial_status"`
	Paths          []SCSIPath `json:"paths"`
}

type Inventory struct {
	TapeDrives []SCSIDevice `json:"tape_drives"`
	Changers   []SCSIDevice `json:"changers"`
}

// DiscoverInventory groups kernel paths by WWID separately for drives and changers.
func DiscoverInventory(sysfsRoot string) (Inventory, error) {
	drives, err := DiscoverTapeDrives(sysfsRoot)
	if err != nil {
		return Inventory{}, err
	}
	changers, err := DiscoverChangers(sysfsRoot)
	if err != nil {
		return Inventory{}, err
	}
	return GroupInventory(drives, changers), nil
}

// GroupInventory consolidates paths by reported identity within each role.
func GroupInventory(drives, changers []SCSIPath) Inventory {
	return Inventory{TapeDrives: groupByWWID(drives), Changers: groupByWWID(changers)}
}

func groupByWWID(paths []SCSIPath) []SCSIDevice {
	devices := make([]SCSIDevice, 0)
	index := make(map[string]int)
	for _, path := range paths {
		if path.WWID == "" {
			devices = append(devices, SCSIDevice{IdentityStatus: "unidentified", Paths: []SCSIPath{path}})
			continue
		}
		i, exists := index[path.WWID]
		if !exists {
			index[path.WWID] = len(devices)
			devices = append(devices, SCSIDevice{
				WWID: path.WWID, IdentityStatus: "reported", Paths: []SCSIPath{path},
			})
			continue
		}
		device := &devices[i]
		first := device.Paths[0]
		if path.Vendor != first.Vendor || path.Model != first.Model || path.FirmwareRevision != first.FirmwareRevision {
			device.IdentityStatus = "conflicting"
		}
		device.Paths = append(device.Paths, path)
	}
	for i := range devices {
		device := &devices[i]
		device.UnitSerial, device.SerialStatus = groupSerial(device.Paths)
		if device.SerialStatus == SerialConflicting || device.SerialStatus == SerialMalformed {
			device.IdentityStatus = "conflicting"
		}
	}
	return devices
}
