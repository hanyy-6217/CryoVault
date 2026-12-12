package workerclient

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"

	"cryovault/api/workerpb"
	"cryovault/internal/resource"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type inventoryClient interface {
	Health(context.Context, *workerpb.HealthRequest, ...grpc.CallOption) (*workerpb.HealthResponse, error)
	Discover(context.Context, *workerpb.DiscoverRequest, ...grpc.CallOption) (*workerpb.DiscoverResponse, error)
}

// Discover reads both local worker roles and returns the same grouped inventory
// as the direct sysfs command. A missing role is reported as an error.
func Discover(ctx context.Context, tapeSocket, changerSocket string) (resource.Inventory, error) {
	drives, err := discoverRole(ctx, tapeSocket, workerpb.DeviceKind_DEVICE_KIND_TAPE)
	if err != nil {
		return resource.Inventory{}, fmt.Errorf("tape worker: %w", err)
	}
	changers, err := discoverRole(ctx, changerSocket, workerpb.DeviceKind_DEVICE_KIND_CHANGER)
	if err != nil {
		return resource.Inventory{}, fmt.Errorf("changer worker: %w", err)
	}
	return resource.GroupInventory(drives, changers), nil
}

func discoverRole(ctx context.Context, socket string, kind workerpb.DeviceKind) ([]resource.SCSIPath, error) {
	if !filepath.IsAbs(socket) {
		return nil, fmt.Errorf("worker socket must be an absolute path")
	}
	connection, err := grpc.NewClient("unix:"+socket, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	defer connection.Close()

	var client inventoryClient
	switch kind {
	case workerpb.DeviceKind_DEVICE_KIND_TAPE:
		client = workerpb.NewTapeWorkerClient(connection)
	case workerpb.DeviceKind_DEVICE_KIND_CHANGER:
		client = workerpb.NewChangerWorkerClient(connection)
	default:
		return nil, fmt.Errorf("unsupported worker role %s", kind)
	}

	health, err := client.Health(ctx, &workerpb.HealthRequest{})
	if err != nil {
		return nil, err
	}
	if health.GetDeviceKind() != kind {
		return nil, fmt.Errorf("reported role %s, expected %s", health.GetDeviceKind(), kind)
	}
	inventory, err := client.Discover(ctx, &workerpb.DiscoverRequest{})
	if err != nil {
		return nil, err
	}

	paths := make([]resource.SCSIPath, 0, len(inventory.GetPaths()))
	for _, path := range inventory.GetPaths() {
		serial, status := pathSerial(path)
		paths = append(paths, resource.SCSIPath{
			KernelName:       path.GetKernelName(),
			SCSIAddress:      path.GetScsiAddress(),
			Vendor:           path.GetVendor(),
			Model:            path.GetModel(),
			FirmwareRevision: path.GetFirmwareRevision(),
			WWID:             path.GetWwid(),
			UnitSerial:       serial,
			SerialStatus:     status,
		})
	}
	return paths, nil
}

// pathSerial maps wire evidence without promoting inconsistent claims. The
// default enum value is also what an older worker sends for an absent field.
func pathSerial(path *workerpb.DevicePath) (string, string) {
	serial := path.GetUnitSerial()
	if len(serial) > 4+0xffff || strings.Trim(serial, " ") != serial {
		return "", resource.SerialMalformed
	}
	for i := 0; i < len(serial); i++ {
		if serial[i] < 0x20 || serial[i] > 0x7e {
			return "", resource.SerialMalformed
		}
	}
	switch path.GetSerialStatus() {
	case workerpb.UnitSerialStatus_UNIT_SERIAL_STATUS_UNSPECIFIED, workerpb.UnitSerialStatus_UNIT_SERIAL_STATUS_MISSING:
		if serial == "" {
			return "", resource.SerialMissing
		}
	case workerpb.UnitSerialStatus_UNIT_SERIAL_STATUS_REPORTED:
		if serial != "" {
			return serial, resource.SerialReported
		}
	case workerpb.UnitSerialStatus_UNIT_SERIAL_STATUS_UNAVAILABLE:
		return serial, resource.SerialUnavailable
	case workerpb.UnitSerialStatus_UNIT_SERIAL_STATUS_CONFLICTING:
		if serial == "" {
			return "", resource.SerialConflicting
		}
	}
	return "", resource.SerialMalformed
}
