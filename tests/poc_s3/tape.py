"""IBM LTFS LE fixture for a single explicitly authorized idle tape."""

from contextlib import contextmanager
import json
from pathlib import Path
import re
import socket
import subprocess
import time

from tests.hardware.tapealert_response import collect, observe_scsi_device

TOOLS = Path("/opt/ibm/ltfsle/bin")
HUMIDITY_ALERT = "23h"


def cartridge_at_home(inventory, slot, barcode):
    return re.search(
        rf"^\s+Storage Element {slot}:Full :VolumeTag={re.escape(barcode)}\s*$", inventory, re.M
    ) is not None


class Tape:
    def __init__(self, work, args):
        self.work = work
        self.barcode = args.barcode
        self.slot = args.slot
        self.changer = args.changer
        self.changer_wwid = args.changer_wwid
        self.drive = args.drive
        self.drive_wwid = args.drive_wwid
        self.wpaths = args.handles.split(",")
        for entry in self.wpaths:
            if not re.fullmatch(r"/dev/(?:nst|st|sg)[0-9]+", entry) or not Path(entry).is_char_device():
                raise ValueError("invalid SCSI device path in --handles")
        self.devices = (args.drive, args.changer)
        if not re.fullmatch(r"[A-Z0-9]{8}", self.barcode):
            raise ValueError("invalid tape barcode")
        self.bindings = tuple(
            (Path(node), wwid, kind, observe_scsi_device(Path(node), wwid, kind))
            for node, wwid, kind in ((self.drive, self.drive_wwid, 1), (self.changer, args.changer_wwid, 8))
        )
        self.allow_humidity = args.allow_humidity_alert

    @staticmethod
    def run(args, timeout):
        return subprocess.check_output(args, text=True, timeout=timeout)

    def verify_bindings(self):
        for device, wwid, kind, original in self.bindings:
            if observe_scsi_device(device, wwid, kind) != original:
                raise RuntimeError(f"SCSI binding changed for {device}; reconciliation required")

    def inventory(self):
        self.verify_bindings()
        result = self.run(["mtx", "-f", self.changer, "status"], 15)
        self.verify_bindings()
        return result

    def has_holders(self):
        result = subprocess.run(["fuser", "-s", *self.wpaths], timeout=8).returncode
        if result not in (0, 1):
            raise RuntimeError("could not establish current device occupancy")
        return result == 0

    def at_home(self, inventory):
        return cartridge_at_home(inventory, self.slot, self.barcode)

    def verify_clear(self):
        self.verify_bindings()
        for device in self.devices:
            command = ["sg_persist", "--in", "--readonly", "--read-reservation", device]
            try:
                result = self.run(command, 8)
            except subprocess.CalledProcessError:
                # An LTFS mode change may give one UNIT ATTENTION on the first read.
                result = self.run(command, 8)
            if "no reservation held" not in result.lower():
                raise RuntimeError("existing reservation; refusing to acquire tape")
        self.verify_bindings()

    def verify_drive_health(self):
        self.verify_bindings()
        report = collect(Path(self.drive), self.drive_wwid)
        self.verify_bindings()
        alerts = report["alert_codes"]
        if alerts and not (self.allow_humidity and alerts == [HUMIDITY_ALERT]):
            raise RuntimeError(f"active non-authorized TapeAlert before tape I/O: {', '.join(alerts)}")

    def cleanup(self, mount):
        subprocess.run(["umount", str(mount)], check=True, timeout=360)
        deadline = time.monotonic() + 420
        while self.has_holders():
            if time.monotonic() >= deadline:
                raise RuntimeError("LTFS did not release its device handles")
            time.sleep(3)
        self.verify_clear()
        inventory = self.inventory()
        if not self.at_home(inventory):
            if not re.search(
                rf"^Data Transfer Element 0:Full .*VolumeTag = {self.barcode}\s*$", inventory, re.M
            ) or f"Storage Element {self.slot}:Empty" not in inventory:
                raise RuntimeError("physical cartridge state needs reconciliation")
            self.verify_bindings()
            print(self.run(["mtx", "-f", self.changer, "unload", str(self.slot), "0"], 240).strip(), flush=True)
            inventory = self.inventory()
        if not self.at_home(inventory) or "Data Transfer Element 0:Empty" not in inventory:
            raise RuntimeError("expected test cartridge was not returned to its home slot")
        print(f"Drive empty, {self.barcode} returned to slot {self.slot}; reservation cleared", flush=True)

    def verify_at_home(self):
        self.verify_clear()
        inventory = self.inventory()
        if not self.at_home(inventory) or "Data Transfer Element 0:Empty" not in inventory or self.has_holders():
            raise RuntimeError("drive is occupied or expected cartridge is not at its home slot")
        return inventory

    @contextmanager
    def mounted(self, read_only):
        self.verify_at_home()
        self.verify_drive_health()
        with socket.socket() as port:
            port.bind(("127.0.0.1", 17600))
        phase = "read" if read_only else "write"
        mount = self.work / (phase + "-mount")
        state = self.work / (phase + "-state")
        mount.mkdir()
        state.mkdir()
        options = (f"changer_devname={self.changer},work_directory={state},admin_port=17600,"
                   "sync_type=unmount,strict_drive,nolibrary_cache,volser_only_folder")
        if read_only:
            options += ",ro"
        try:
            self.verify_bindings()
            with (self.work / (phase + "-ltfs.log")).open("w") as log:
                subprocess.run([str(TOOLS / "ltfs"), "-o", options, str(mount)], check=True,
                               stdout=log, stderr=log, timeout=120)
            mode = self.run(["findmnt", "-M", str(mount), "-no", "FSTYPE,OPTIONS"], 8).split()
            if len(mode) != 2 or mode[0] not in ("fuse", "fuse.ltfs") or (("ro" in mode[1].split(",")) != read_only):
                raise RuntimeError("incorrect LTFS mount mode")
            path = mount / self.barcode
            subprocess.run(["ls", "-A", str(path)], check=True, stdout=subprocess.DEVNULL, timeout=360)
            details = json.loads(self.run(
                [str(TOOLS / "leadm"), "tape", "show", "--server=localhost:17600", self.barcode], 15
            ))
            if details.get("obj_id") != self.barcode or details.get("handling") != "MOUNTED":
                raise RuntimeError("LTFS did not verify cartridge")
            self.verify_drive_health()
            if not read_only:
                alert = details.get("tape_alert")
                if type(alert) is not int:
                    raise RuntimeError("LTFS did not report a numeric TapeAlert bitmap")
                if alert == 17179869184 and self.allow_humidity:
                    print("Test-volume operator exception: Drive humidity TapeAlert", flush=True)
                elif alert != 0:
                    raise RuntimeError(f"unknown or non-authorized TapeAlert: {alert}")
                if details.get("format_condition") != "WRITABLE":
                    raise RuntimeError("test volume is not writable")
            yield path
        finally:
            present = subprocess.run(
                ["findmnt", "-M", str(mount), "-no", "FSTYPE"],
                capture_output=True, text=True, timeout=8
            )
            if present.stdout.strip() in ("fuse", "fuse.ltfs"):
                self.cleanup(mount)
            elif self.has_holders():
                print(f"Unknown LTFS startup state; preserving device and {self.work}", flush=True)

    def sync(self):
        self.verify_drive_health()
        result = self.run([str(TOOLS / "leadm"), "tape", "sync",
                           "--server=localhost:17600", self.barcode], 240)
        print(result.strip(), flush=True)
