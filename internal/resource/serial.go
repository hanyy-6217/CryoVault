package resource

import (
	"encoding/binary"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

const (
	SerialMissing     = "missing"
	SerialReported    = "reported"
	SerialIncomplete  = "incomplete"
	SerialUnavailable = "unavailable"
	SerialMalformed   = "malformed"
	SerialConflicting = "conflicting"

	serialPage     = 0x80
	vpdHeader      = 4
	maxVPDPageSize = vpdHeader + 0xffff
)

// readUnitSerial reads the kernel's cached VPD and optional decoded serial
// attributes. Different nonempty reports are contradictory evidence.
func readUnitSerial(device string, peripheralType byte) (string, string) {
	var serial string
	unavailable := false
	for _, attribute := range []string{"vpd_pg80", "serial"} {
		data, err := readSerialAttribute(filepath.Join(device, attribute))
		switch {
		case errors.Is(err, fs.ErrNotExist):
			continue
		case err != nil:
			unavailable = true
			continue
		}
		if len(data) > maxVPDPageSize {
			return "", SerialMalformed
		}
		padding := " \r\n\t"
		if attribute == "vpd_pg80" {
			if !validSerialHeader(data, peripheralType) {
				return "", SerialMalformed
			}
			data = data[vpdHeader:]
			padding = " "
		}
		value := strings.Trim(string(data), padding)
		if !validSerial(value) {
			return "", SerialMalformed
		}
		if value == "" {
			continue
		}
		if serial != "" && serial != value {
			return "", SerialConflicting
		}
		serial = value
	}
	switch {
	case unavailable:
		return serial, SerialUnavailable
	case serial == "":
		return "", SerialMissing
	default:
		return serial, SerialReported
	}
}

func readSerialAttribute(path string) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return io.ReadAll(io.LimitReader(file, maxVPDPageSize+1))
}

func validSerialHeader(data []byte, peripheralType byte) bool {
	return len(data) >= vpdHeader && data[0] == peripheralType && data[1] == serialPage &&
		int(binary.BigEndian.Uint16(data[2:vpdHeader])) == len(data)-vpdHeader
}

func validSerial(value string) bool {
	for i := range len(value) {
		if value[i] < 0x20 || value[i] > 0x7e {
			return false
		}
	}
	return true
}

func groupSerial(paths []SCSIPath) (string, string) {
	var serial string
	reporting := 0
	malformed, unavailable := false, false
	for _, path := range paths {
		switch path.SerialStatus {
		case SerialConflicting:
			return "", SerialConflicting
		case SerialMalformed:
			malformed = true
		case SerialUnavailable:
			unavailable = true
		}
		if path.UnitSerial != "" {
			if serial != "" && serial != path.UnitSerial {
				return "", SerialConflicting
			}
			serial = path.UnitSerial
			if path.SerialStatus == SerialReported {
				reporting++
			}
		}
	}
	switch {
	case malformed:
		return "", SerialMalformed
	case reporting == len(paths):
		return serial, SerialReported
	case serial == "" && unavailable:
		return "", SerialUnavailable
	case serial == "":
		return "", SerialMissing
	default:
		return serial, SerialIncomplete
	}
}
