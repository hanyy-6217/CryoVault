"""Verify the IBM 3573 READ ELEMENT STATUS drive address against Linux VPD."""

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import sys

from tests.hardware.tapealert_response import observe_scsi_device, pin_scsi_node

MAX_PAGE_BYTES = 4096
# DTE only, no volume tags, CurData and DVCID, with a bounded allocation.
READ_ELEMENTS = "b8 04 00 00 00 ff 03 00 10 00 00 00".split()


def ascii_field(raw):
    if not raw or any(byte < 0x20 or byte > 0x7e for byte in raw):
        raise ValueError("invalid printable ASCII identifier")
    value = raw.decode("ascii").strip(" ")
    if not value:
        raise ValueError("empty ASCII identifier")
    return value


def drive_identifier(raw):
    if len(raw) != 38 or raw[:4] != b"\x02\x01\x00\x22" or ascii_field(raw[4:12]) != "IBM":
        raise ValueError("unsupported drive identifier descriptor")
    return ascii_field(raw[12:28]), ascii_field(raw[28:38])


def parse_elements(raw):
    header_size, descriptor_size = 16, 50
    if not header_size <= len(raw) <= MAX_PAGE_BYTES:
        raise ValueError("invalid READ ELEMENT STATUS length")
    first = int.from_bytes(raw[0:2], "big")
    count = int.from_bytes(raw[2:4], "big")
    expected_data = count * descriptor_size
    if (not count or len(raw) != header_size + expected_data or
            int.from_bytes(raw[5:8], "big") != 8 + expected_data or
            raw[8:10] != b"\x04\x00" or
            int.from_bytes(raw[10:12], "big") != descriptor_size or
            int.from_bytes(raw[13:16], "big") != expected_data):
        raise ValueError("unsupported or truncated IBM 3573 drive element page")
    elements = {}
    serials = set()
    for offset in range(header_size, len(raw), descriptor_size):
        descriptor = raw[offset:offset + descriptor_size]
        address = int.from_bytes(descriptor[:2], "big")
        if descriptor[2] & 0x04:
            raise ValueError("drive element exception")
        product, serial = drive_identifier(descriptor[12:])
        if address in elements or serial in serials:
            raise ValueError("ambiguous drive elements")
        elements[address] = {"product": product, "drive_serial": serial, "full": bool(descriptor[2] & 1)}
        serials.add(serial)
    if min(elements) != first:
        raise ValueError("first reported drive element disagrees with header")
    return elements


def unit_serial(target, peripheral_type):
    raw = (target / "vpd_pg80").read_bytes()
    if (len(raw) < 4 or raw[:2] != bytes([peripheral_type, 0x80]) or
            int.from_bytes(raw[2:4], "big") != len(raw) - 4):
        raise ValueError("invalid cached unit serial VPD page")
    serial = ascii_field(raw[4:])
    attribute = target / "serial"
    if attribute.exists() and attribute.read_text().strip() != serial:
        raise ValueError("cached unit serial conflicts with decoded sysfs serial")
    return serial


def collect(changer, changer_wwid, drive, drive_wwid):
    def snapshot():
        library = observe_scsi_device(changer, changer_wwid, 8)
        tape = observe_scsi_device(drive, drive_wwid, 1)
        vendor = (tape[0] / "vendor").read_text().strip()
        model = (tape[0] / "model").read_text().strip()
        if vendor != "IBM" or not model:
            raise ValueError("Linux drive is outside the IBM 3573 identity profile")
        return library, unit_serial(library[0], 8), tape, unit_serial(tape[0], 1), model

    before = snapshot()
    with pin_scsi_node(changer, before[0]) as fd:
        result = subprocess.run(
            ["sg_raw", "--readonly", "--binary", f"--request={MAX_PAGE_BYTES}", "--timeout=7",
             f"/proc/self/fd/{fd}", *READ_ELEMENTS],
            capture_output=True, check=True, timeout=10, pass_fds=(fd,),
        )
        if snapshot() != before:
            raise ValueError("library or drive binding changed during observation")
    library, library_serial, tape, drive_serial, drive_model = before
    for address, element in parse_elements(result.stdout).items():
        if element["drive_serial"] == drive_serial:
            if element["product"] != drive_model:
                raise ValueError("Linux drive model differs from changer element")
            return {
                "observed_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "changer_scsi_address": library[0].name,
                "changer_wwid": changer_wwid,
                "changer_serial": library_serial,
                "drive_scsi_address": tape[0].name,
                "drive_wwid": drive_wwid,
                "element_address": address,
                **element,
            }
    raise ValueError("Linux drive serial is absent from changer elements")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("changer", type=Path)
    parser.add_argument("changer_wwid")
    parser.add_argument("drive", type=Path)
    parser.add_argument("drive_wwid")
    args = parser.parse_args()
    try:
        print(json.dumps(collect(args.changer, args.changer_wwid, args.drive, args.drive_wwid), sort_keys=True))
    except (OSError, ValueError, subprocess.SubprocessError) as err:
        print(f"Drive element observation unavailable: {err}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
