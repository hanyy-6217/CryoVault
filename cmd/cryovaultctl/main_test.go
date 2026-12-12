package main

import (
	"strings"
	"testing"

	"cryovault/internal/resource"
)

func TestDeviceCompareReadsLiveInventoryAgainstBinding(t *testing.T) {
	input := `{"role":"tape","wwid":"test-wwid","unit_serial":"SER-A","paths":[{"kernel_name":"st0","scsi_address":"1:0:0:0"}]}`
	discover := func(root string) (resource.Inventory, error) {
		if root != "/sys" {
			t.Fatalf("got discovery root %q", root)
		}
		return resource.GroupInventory([]resource.SCSIPath{{
			KernelName: "st1", SCSIAddress: "1:0:0:1", WWID: "test-wwid", UnitSerial: "SER-A",
			SerialStatus: resource.SerialReported,
		}}, nil), nil
	}
	report, err := compareDevice(strings.NewReader(input), discover)
	if err != nil || report.State != resource.BindingPathDrift ||
		len(report.Added) != 1 || len(report.Missing) != 1 {
		t.Fatalf("unexpected comparison: %+v, %v", report, err)
	}
}
