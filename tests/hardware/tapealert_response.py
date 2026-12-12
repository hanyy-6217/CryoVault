"""Collect the IBM LTO TapeAlert Response (12h) from an explicitly bound drive."""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys

MAX_PAGE_BYTES = 4096


def parse_response(raw):
    if (not 4 <= len(raw) <= MAX_PAGE_BYTES or raw[0] & 0x7F != 0x12 or raw[1] != 0 or
            int.from_bytes(raw[2:4], "big") != len(raw) - 4):
        raise ValueError("invalid TapeAlert Response page or length")
    bitmap = None
    position = 4
    while position < len(raw):
        if len(raw) - position < 4:
            raise ValueError("truncated TapeAlert Response parameter header")
        code = int.from_bytes(raw[position:position + 2], "big")
        length = raw[position + 3]
        end = position + 4 + length
        if end > len(raw):
            raise ValueError("truncated TapeAlert Response parameter")
        if code == 0:
            if bitmap is not None or length != 8:
                raise ValueError("duplicate or malformed TapeAlert bitmap")
            bitmap = raw[position + 4:end]
        position = end
    if bitmap is None:
        raise ValueError("TapeAlert bitmap missing")
    return [
        f"{8 * index + bit + 1:02X}h"
        for index, byte in enumerate(bitmap)
        for bit in range(8)
        if byte & (0x80 >> bit)
    ]


def observe_scsi_device(device, expected_wwid, peripheral_type):
    if not re.fullmatch(r"/dev/sg[0-9]+", str(device)):
        raise ValueError("expected a SCSI generic path /dev/sgN")
    device_stat = device.lstat()
    if not stat.S_ISCHR(device_stat.st_mode):
        raise ValueError("expected a SCSI generic character device")
    generic = Path("/sys/class/scsi_generic") / device.name
    target = (generic / "device").resolve(strict=True)
    if (target / "type").read_text().strip() != str(peripheral_type):
        raise ValueError("SCSI peripheral type differs from the expected type")
    observed_dev = f"{os.major(device_stat.st_rdev)}:{os.minor(device_stat.st_rdev)}"
    if (generic / "dev").read_text().strip() != observed_dev:
        raise ValueError("character device does not match sysfs")
    if (target / "wwid").read_text().strip() != expected_wwid:
        raise ValueError("device WWID differs from supplied identity")
    return target, device_stat.st_ino, device_stat.st_rdev


def observe_drive(device, expected_wwid):
    return observe_scsi_device(device, expected_wwid, 1)


def collect(device, expected_wwid):
    before = observe_drive(device, expected_wwid)
    result = subprocess.run(
        ["sg_logs", "--readonly", "--raw", "--page=0x12", f"--maxlen={MAX_PAGE_BYTES}", str(device)],
        capture_output=True, check=True, timeout=10,
    )
    if observe_drive(device, expected_wwid) != before:
        raise ValueError("drive binding changed during observation")
    return {
        "observed_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "device": str(device),
        "wwid": expected_wwid,
        "scsi_address": before[0].name,
        "alert_codes": parse_response(result.stdout),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("device", type=Path)
    parser.add_argument("expected_wwid")
    args = parser.parse_args()
    try:
        print(json.dumps(collect(args.device, args.expected_wwid), sort_keys=True))
    except (OSError, ValueError, subprocess.SubprocessError) as err:
        print(f"TapeAlert observation unavailable: {err}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
