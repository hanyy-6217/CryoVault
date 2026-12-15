"""Read IBM 3573 volume locations without moving media."""

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import sys

from tests.hardware.drive_element import MAX_PAGE_BYTES, ascii_field, drive_identifier, unit_serial
from tests.hardware.tapealert_response import observe_scsi_device, pin_scsi_node

# All element types, volume tags, CurData and DVCID. The full response must fit.
READ_INVENTORY = "b8 10 00 00 00 ff 03 00 10 00 00 00".split()
KINDS = {1: "transport", 2: "storage", 3: "import_export", 4: "drive"}
REQUIRED_KINDS = {1, 2, 4}


def parse_inventory(raw):
    if not 16 <= len(raw) <= MAX_PAGE_BYTES or len(raw) != 8 + int.from_bytes(raw[5:8], "big"):
        raise ValueError("invalid or truncated READ ELEMENT STATUS response")
    first = int.from_bytes(raw[:2], "big")
    count = int.from_bytes(raw[2:4], "big")
    if not 0 < count < 255:
        raise ValueError("element count is empty or reached the request limit")

    elements = {}
    barcodes = set()
    serials = set()
    kinds = set()
    offset = 8
    while offset < len(raw):
        header = raw[offset:offset + 8]
        if len(header) != 8:
            raise ValueError("truncated element page header")
        kind, tag_flags = header[:2]
        width = int.from_bytes(header[2:4], "big")
        size = int.from_bytes(header[5:8], "big")
        end = offset + 8 + size
        if (kind not in KINDS or kind in kinds or tag_flags != 0x80 or
                width != (86 if kind == 4 else 52) or not size or size % width or end > len(raw)):
            raise ValueError("unsupported or truncated IBM 3573 element page")
        kinds.add(kind)
        for start in range(offset + 8, end, width):
            descriptor = raw[start:start + width]
            address = int.from_bytes(descriptor[:2], "big")
            if address in elements:
                raise ValueError("duplicate element address")
            flags = descriptor[2]
            full = bool(flags & 0x01)
            tag = descriptor[12:48]
            barcode = None
            if tag not in (bytes(36), b" " * 36):
                barcode = ascii_field(tag)
                if not full or barcode in barcodes:
                    raise ValueError("duplicate barcode or tag on an empty element")
                barcodes.add(barcode)
            entry = {
                "address": address, "kind": KINDS[kind], "full": full, "barcode": barcode,
                "exception": bool(flags & 0x04), "asc": descriptor[4], "ascq": descriptor[5],
            }
            if kind != 1:
                entry["accessible"] = bool(flags & 0x08)
            if kind == 4:
                product, serial = drive_identifier(descriptor[48:])
                if serial in serials:
                    raise ValueError("duplicate drive serial")
                serials.add(serial)
                entry["drive_serial"] = serial
                entry["product"] = product
            elements[address] = entry
        offset = end
    if not REQUIRED_KINDS.issubset(kinds) or len(elements) != count or min(elements) != first:
        raise ValueError("element pages disagree with complete inventory header")
    return [elements[address] for address in sorted(elements)]


def collect(changer, changer_wwid):
    def identity():
        location = observe_scsi_device(changer, changer_wwid, 8)
        target = location[0]
        if (target / "vendor").read_text().strip() != "IBM" or (target / "model").read_text().strip() != "3573-TL":
            raise ValueError("changer is outside the IBM 3573 inventory profile")
        return location, unit_serial(target, 8)

    before = identity()
    with pin_scsi_node(changer, before[0]) as fd:
        result = subprocess.run(
            ["sg_raw", "--readonly", "--binary", f"--request={MAX_PAGE_BYTES}", "--timeout=7",
             f"/proc/self/fd/{fd}", *READ_INVENTORY],
            capture_output=True, check=True, timeout=10, pass_fds=(fd,),
        )
        if identity() != before:
            raise ValueError("library identity changed during observation")
    elements = parse_inventory(result.stdout)
    binding, serial = before
    target = binding[0]
    return {
        "observed_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "changer_scsi_address": target.name,
        "changer_wwid": changer_wwid,
        "changer_serial": serial,
        "elements": elements,
        "observed": [
            {"barcode": element["barcode"], "location": {
                "library_wwid": changer_wwid, "kind": element["kind"], "address": element["address"],
            }}
            for element in elements
            if (element.get("accessible") and not element["exception"] and
                element["asc"] == element["ascq"] == 0 and element["barcode"] is not None)
        ],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("changer", type=Path)
    parser.add_argument("changer_wwid")
    args = parser.parse_args()
    try:
        print(json.dumps(collect(args.changer, args.changer_wwid), sort_keys=True))
    except (OSError, ValueError, subprocess.SubprocessError) as err:
        print(f"Volume inventory unavailable: {err}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
