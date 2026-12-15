"""Produce an AT-048 sizing worksheet from completed isolated calibration reports."""

import argparse
from dataclasses import dataclass
from hashlib import sha256
import json
from pathlib import Path
import re


TIERS = (
    ("standard", 100_000_000),
    ("enterprise", 1_000_000_000),
    ("large_scale", 10_000_000_000),
    ("follow_up", 100_000_000_000),
)


@dataclass(frozen=True)
class CapacitySample:
    path: Path
    report_sha256: str
    profile: tuple[int, int]
    objects: int
    keys: int
    encoded_bytes: int
    allocated_peak_bytes: int
    content_sha256: str


def read_sample(path):
    raw = path.read_bytes()
    rows = tuple(json.loads(line) for line in raw.splitlines())
    if len(rows) < 4 or not all(isinstance(row, dict) for row in rows):
        raise ValueError(f"{path}: expected one complete calibration profile")
    phases = [row.get("phase") for row in rows]
    if phases != ["baseline", *(["append"] * (len(rows) - 3)), "same_size_rewrite", "full_readback"]:
        raise ValueError(f"{path}: expected baseline, increasing append stages, rewrite and full readback")
    profile = (rows[0].get("versions"), rows[0].get("chunks"))
    if not all(type(value) is int and value > 0 for value in profile):
        raise ValueError(f"{path}: invalid version/Chunk profile")
    if any((row.get("versions"), row.get("chunks")) != profile for row in rows):
        raise ValueError(f"{path}: reports must contain a single profile")
    sizes = [row.get("objects") for row in rows]
    if (any(type(value) is not int for value in sizes) or sizes[0] != 0
            or sizes[1:-2] != sorted(set(sizes[1:-2])) or sizes[1] < 1
            or sizes[-3] != sizes[-2] or sizes[-2] != sizes[-1]):
        raise ValueError(f"{path}: invalid object counts")
    peak_values = []
    for row in rows[:-1]:
        if row.get("storage_steady_window") is not True or row.get("tlog_steady_window") is not True:
            raise ValueError(f"{path}: incomplete Storage/TLog observation window")
        peak = row.get("sampled_peak_total_allocated")
        allocation = row.get("ending_allocation")
        if (not isinstance(allocation, dict) or not allocation
                or not all(type(value) is int and value >= 0 for value in allocation.values())
                or type(peak) is not int or peak <= 0 or peak < sum(allocation.values())):
            raise ValueError(f"{path}: invalid allocation measurements")
        peak_values.append(peak)
    append, rewrite, readback = rows[-3:]
    keys, encoded = readback.get("keys"), readback.get("encoded_bytes")
    digest = readback.get("content_sha256")
    same_volume = all((row.get("live_keys"), row.get("live_encoded_bytes")) == (keys, encoded)
                      for row in (append, rewrite))
    if (type(keys) is not int or keys <= 0 or type(encoded) is not int or encoded <= 0
            or not same_volume or not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)):
        raise ValueError(f"{path}: full readback does not match append and rewrite")
    return CapacitySample(path, sha256(raw).hexdigest(), profile, sizes[-1], keys, encoded, max(peak_values), digest)


def ceil_div(numerator, denominator):
    return (numerator + denominator - 1) // denominator


def scaled_peak_bytes(sample, objects):
    return ceil_div(objects * sample.allocated_peak_bytes, sample.objects)


def matrix(sample, *, copies, reserve_percent, domains):
    if copies not in (2, 3) or not 0 <= reserve_percent < 100 or domains <= copies:
        raise ValueError("planning requires 2 or 3 copies, a valid reserve and at least one spare fault domain")
    tiers = []
    for tier, objects in TIERS:
        logical = ceil_div(objects * sample.encoded_bytes, sample.objects)
        peak = scaled_peak_bytes(sample, objects)
        after_loss = ceil_div(100 * peak * copies, 100 - reserve_percent)
        per_domain = ceil_div(after_loss, domains - 1)
        tiers.append({
            "tier": tier, "objects": objects, "logical_encoded_bytes": logical,
            "single_copy_peak_bytes": peak, "surviving_capacity_bytes": after_loss,
            "capacity_bytes_per_equal_domain": per_domain, "pre_loss_capacity_bytes": per_domain * domains,
            "acceptance": "NOT_RUN",
        })
    return {
        "scope": "isolated-sample sizing scenario",
        "report_file": str(sample.path),
        "report_sha256": sample.report_sha256,
        "sample": {
            "versions": sample.profile[0], "chunks": sample.profile[1], "objects": sample.objects,
            "keys": sample.keys, "encoded_bytes": sample.encoded_bytes,
            "allocated_peak_bytes": sample.allocated_peak_bytes, "content_sha256": sample.content_sha256,
        },
        "assumptions": {"copies": copies, "reserve_percent": reserve_percent,
                        "equal_capacity_domains": domains, "unavailable_domains": 1},
        "tiers": tiers,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reports", type=Path, nargs="+")
    parser.add_argument("--copies", type=int, choices=(2, 3), default=3)
    parser.add_argument("--reserve-percent", type=int, default=30)
    parser.add_argument("--domains", type=int, default=4)
    args = parser.parse_args()
    try:
        result = [matrix(read_sample(path), copies=args.copies,
                         reserve_percent=args.reserve_percent, domains=args.domains)
                  for path in args.reports]
    except (OSError, ValueError) as error:
        parser.error(str(error))
    print(json.dumps(result, sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
