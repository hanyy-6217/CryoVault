package workerclient

import (
	"testing"

	"cryovault/api/workerpb"
	"cryovault/internal/resource"
	"google.golang.org/protobuf/proto"
)

func TestWorkerPathSerialEvidence(t *testing.T) {
	// A pre-extension DevicePath with only field 1 (kernel_name).
	var old workerpb.DevicePath
	if err := proto.Unmarshal([]byte{0x0a, 0x03, 's', 't', '0'}, &old); err != nil {
		t.Fatal(err)
	}
	if serial, status := pathSerial(&old); serial != "" || status != resource.SerialMissing {
		t.Fatalf("legacy evidence = (%q, %q)", serial, status)
	}

	for _, tc := range []struct {
		name, serial, wantSerial, wantStatus string
		status                               workerpb.UnitSerialStatus
	}{
		{"consistent", "UNIT 123", "UNIT 123", resource.SerialReported, workerpb.UnitSerialStatus_UNIT_SERIAL_STATUS_REPORTED},
		{"empty reported", "", "", resource.SerialMalformed, workerpb.UnitSerialStatus_UNIT_SERIAL_STATUS_REPORTED},
		{"noncanonical reported", " padded ", "", resource.SerialMalformed, workerpb.UnitSerialStatus_UNIT_SERIAL_STATUS_REPORTED},
		{"invalid characters", "A\x00B", "", resource.SerialMalformed, workerpb.UnitSerialStatus_UNIT_SERIAL_STATUS_REPORTED},
		{"missing status with value", "UNVERIFIED", "", resource.SerialMalformed, workerpb.UnitSerialStatus_UNIT_SERIAL_STATUS_UNSPECIFIED},
		{"explicit missing with value", "UNVERIFIED", "", resource.SerialMalformed, workerpb.UnitSerialStatus_UNIT_SERIAL_STATUS_MISSING},
		{"unavailable with partial evidence", "PARTIAL", "PARTIAL", resource.SerialUnavailable, workerpb.UnitSerialStatus_UNIT_SERIAL_STATUS_UNAVAILABLE},
		{"unavailable without serial", "", "", resource.SerialUnavailable, workerpb.UnitSerialStatus_UNIT_SERIAL_STATUS_UNAVAILABLE},
		{"conflicting", "", "", resource.SerialConflicting, workerpb.UnitSerialStatus_UNIT_SERIAL_STATUS_CONFLICTING},
		{"malformed", "", "", resource.SerialMalformed, workerpb.UnitSerialStatus_UNIT_SERIAL_STATUS_MALFORMED},
		{"future unknown status", "UNVERIFIED", "", resource.SerialMalformed, workerpb.UnitSerialStatus(99)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			serial, status := pathSerial(&workerpb.DevicePath{UnitSerial: tc.serial, SerialStatus: tc.status})
			if serial != tc.wantSerial || status != tc.wantStatus {
				t.Fatalf("got (%q, %q), want (%q, %q)", serial, status, tc.wantSerial, tc.wantStatus)
			}
		})
	}
}
