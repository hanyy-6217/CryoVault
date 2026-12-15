"""Collect the IBM LTO TapeAlert Response (12h) from an explicitly bound drive."""

import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys

MAX_PAGE_BYTES = 4096
TAPEALERT_BYTES = 8
SCSI_GENERIC_CLASS = Path("/sys/class/scsi_generic")


def parameters(raw, page, subpage=0):
    expected_header = (page | (0x40 if subpage else 0), subpage)
    if (not 4 <= len(raw) <= MAX_PAGE_BYTES or (raw[0] & 0x7F, raw[1]) != expected_header or
            int.from_bytes(raw[2:4], "big") != len(raw) - 4):
        raise ValueError("invalid SCSI log page or length")
    position = 4
    while position < len(raw):
        if len(raw) - position < 4:
            raise ValueError("truncated SCSI log parameter header")
        code = int.from_bytes(raw[position:position + 2], "big")
        length = raw[position + 3]
        end = position + 4 + length
        if end > len(raw):
            raise ValueError("truncated SCSI log parameter")
        yield code, raw[position + 4:end]
        position = end


def parse_response(raw):
    bitmap = None
    for code, value in parameters(raw, 0x12):
        if code == 0:
            if bitmap is not None or len(value) != TAPEALERT_BYTES:
                raise ValueError("duplicate or malformed TapeAlert bitmap")
            bitmap = value
    if bitmap is None:
        raise ValueError("TapeAlert bitmap missing")
    return [
        f"{8 * index + bit + 1:02X}h"
        for index, byte in enumerate(bitmap)
        for bit in range(8)
        if byte & (0x80 >> bit)
    ]


def parse_environment(raw):
    readings = {}
    for code, value in parameters(raw, 0x0D, 0x01):
        # 0000h is the deck sensor, 0001h–00FFh are component sensors,
        # and 0100h is deck humidity. Other parameters may be vendor extensions.
        if code > 0x0100:
            continue
        if len(value) != 8 or code in readings:
            raise ValueError(f"duplicate or malformed environmental parameter {code:04X}h")
        current = value[1]
        if code == 0x0100:
            if 100 < current < 0xFF:
                raise ValueError("reserved relative humidity value")
            readings[code] = None if current == 0xFF else current
        else:
            readings[code] = None if current == 0x80 else int.from_bytes(value[1:2], "big", signed=True)
    return {
        "deck_temperature_c": readings.get(0x0000),
        "deck_relative_humidity_pct": readings.get(0x0100),
        "component_temperatures_c": {f"{code:04X}h": value for code, value in readings.items() if 0 < code < 0x0100},
    }


def observe_scsi_device(device, expected_wwid, peripheral_type):
    if not re.fullmatch(r"/dev/sg[0-9]+", str(device)):
        raise ValueError("expected a SCSI generic path /dev/sgN")
    device_stat = device.lstat()
    if not stat.S_ISCHR(device_stat.st_mode):
        raise ValueError("expected a SCSI generic character device")
    generic = SCSI_GENERIC_CLASS / device.name
    alias = generic / "device"
    target = alias.resolve(strict=True)
    fd = os.open(target, os.O_RDONLY | os.O_DIRECTORY)
    try:
        root = Path("/proc/self/fd") / str(fd)
        identity = os.fstat(fd)
        if (root / "type").read_text().strip() != str(peripheral_type):
            raise ValueError("SCSI peripheral type differs from the expected type")
        observed_dev = f"{os.major(device_stat.st_rdev)}:{os.minor(device_stat.st_rdev)}"
        if (generic / "dev").read_text().strip() != observed_dev:
            raise ValueError("character device does not match sysfs")
        if (root / "wwid").read_text().strip() != expected_wwid:
            raise ValueError("device WWID differs from supplied identity")
        current = device.lstat()
        if (alias.resolve(strict=True) != target or not os.path.samestat(identity, alias.stat()) or
                not os.path.samestat(device_stat, current) or current.st_rdev != device_stat.st_rdev):
            raise ValueError("SCSI binding changed during identity collection")
        return (target, device_stat.st_dev, device_stat.st_ino, device_stat.st_rdev,
                identity.st_dev, identity.st_ino)
    finally:
        os.close(fd)


def observe_drive(device, expected_wwid):
    return observe_scsi_device(device, expected_wwid, 1)


@contextmanager
def pin_scsi_node(device, binding):
    fd = os.open(device, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    try:
        info = os.fstat(fd)
        if not stat.S_ISCHR(info.st_mode) or (info.st_dev, info.st_ino, info.st_rdev) != binding[1:4]:
            raise ValueError("opened device does not match the observed SCSI binding")
        yield fd
    finally:
        os.close(fd)


def read_log_page(device, expected_wwid, binding, fd, page):
    result = subprocess.run(
        ["sg_logs", "--readonly", "--raw", f"--page={page}", f"--maxlen={MAX_PAGE_BYTES}", f"/proc/self/fd/{fd}"],
        capture_output=True, check=True, timeout=10, pass_fds=(fd,),
    )
    if observe_drive(device, expected_wwid) != binding:
        raise ValueError("drive binding changed during observation")
    return result.stdout


def collect(device, expected_wwid, *, environment=False):
    binding = observe_drive(device, expected_wwid)
    with pin_scsi_node(device, binding) as fd:
        alerts = parse_response(read_log_page(device, expected_wwid, binding, fd, "0x12"))
        report = {
            "device": str(device),
            "wwid": expected_wwid,
            "scsi_address": binding[0].name,
            "alert_codes": alerts,
        }
        if environment:
            report["environment"] = parse_environment(read_log_page(device, expected_wwid, binding, fd, "0x0d,0x01"))
    report["observed_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    return report


def label_value(value):
    return '"' + value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"') + '"'


def prometheus(report):
    drive = "wwid=" + label_value(report["wwid"])
    lines = []

    def gauge(name, description, samples):
        lines.extend((f"# HELP {name} {description}", f"# TYPE {name} gauge"))
        for extra_label, amount in samples:
            labels = f"{drive},{extra_label}" if extra_label else drive
            lines.append(f"{name}{{{labels}}} {amount}")

    raised = set(report["alert_codes"])
    alert_samples = []
    for value in range(1, TAPEALERT_BYTES * 8 + 1):
        code = f"{value:02X}h"
        alert_samples.append((f'code="{code}"', int(code in raised)))
    gauge("cryovault_tape_alert_active", "LTO TapeAlert bitmap flag.", alert_samples)
    gauge("cryovault_tape_health_observed_timestamp_seconds", "Time of the last successful drive observation.",
          [("", int(datetime.fromisoformat(report["observed_at"]).timestamp()))])

    if "environment" in report:
        environment = report["environment"]
        for field, name, description in (
            ("deck_temperature_c", "cryovault_tape_deck_temperature_celsius", "LTO deck temperature."),
            ("deck_relative_humidity_pct", "cryovault_tape_deck_relative_humidity_percent", "LTO deck relative humidity."),
        ):
            reading = environment[field]
            if reading is not None:
                gauge(name, description, [("", reading)])
        components = [(f'code="{code}"', temperature)
                      for code, temperature in sorted(environment["component_temperatures_c"].items())
                      if temperature is not None]
        if components:
            gauge("cryovault_tape_component_temperature_celsius", "LTO component temperature.", components)

    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("device", type=Path)
    parser.add_argument("expected_wwid")
    parser.add_argument("--environment", action="store_true", help="also read the LTO Environmental Reporting page")
    parser.add_argument("--format", choices=("json", "prometheus"), default="json")
    args = parser.parse_args()
    try:
        report = collect(args.device, args.expected_wwid, environment=args.environment)
        print(prometheus(report) if args.format == "prometheus" else json.dumps(report, sort_keys=True))
    except (OSError, ValueError, subprocess.SubprocessError) as err:
        print(f"TapeAlert observation unavailable: {err}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
