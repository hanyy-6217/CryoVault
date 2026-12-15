"""Produce an AT-048 sizing worksheet from completed isolated calibration reports."""

import argparse
from dataclasses import dataclass
from hashlib import sha256
import json
from pathlib import Path
import re


STORAGE_FILES = ("storage_db", "storage_wal")
TLOG_FILES = ("tlog_db", "tlog_wal", "tlog_queue")
FILE_CLASSES = (*STORAGE_FILES, *TLOG_FILES, "other")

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
    storage_component_peak_bytes: int
    tlog_component_peak_bytes: int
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
    storage_peaks = []
    tlog_peaks = []
    for row in rows[:-1]:
        if row.get("storage_steady_window") is not True or row.get("tlog_steady_window") is not True:
            raise ValueError(f"{path}: incomplete Storage/TLog observation window")
        peak = row.get("sampled_peak_total_allocated")
        allocation = row.get("ending_allocation")
        components = row.get("sampled_component_peak_allocated")
        for values in (allocation, components):
            if (not isinstance(values, dict) or set(values) != set(FILE_CLASSES)
                    or not all(type(value) is int and value >= 0 for value in values.values())):
                raise ValueError(f"{path}: invalid allocation measurements")
        if (type(peak) is not int or not max(sum(allocation.values()), max(components.values())) <= peak
                <= sum(components.values()) or peak <= 0
                or any(components[name] < allocation[name] for name in FILE_CLASSES)):
            raise ValueError(f"{path}: inconsistent sampled component and total allocation")
        peak_values.append(peak)
        storage_peaks.append(sum(components[name] for name in STORAGE_FILES))
        tlog_peaks.append(sum(components[name] for name in TLOG_FILES))
    append, rewrite, readback = rows[-3:]
    keys, encoded = readback.get("keys"), readback.get("encoded_bytes")
    digest = readback.get("content_sha256")
    same_volume = all((row.get("live_keys"), row.get("live_encoded_bytes")) == (keys, encoded)
                      for row in (append, rewrite))
    if (type(keys) is not int or keys <= 0 or type(encoded) is not int or encoded <= 0
            or not same_volume or not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)):
        raise ValueError(f"{path}: full readback does not match append and rewrite")
    return CapacitySample(path, sha256(raw).hexdigest(), profile, sizes[-1], keys, encoded, max(peak_values),
                          max(storage_peaks), max(tlog_peaks), digest)


def ceil_div(numerator, denominator):
    return (numerator + denominator - 1) // denominator


def scaled_peak_bytes(sample, objects):
    return ceil_div(objects * sample.allocated_peak_bytes, sample.objects)


def read_inventory(path):
    raw = path.read_bytes()
    nodes = json.loads(raw)
    fields = {"node", "domain", "usable_bytes", "storage_bytes", "tlog_bytes"}
    if not isinstance(nodes, list) or not nodes:
        raise ValueError(f"{path}: expected a non-empty node inventory")
    names = set()
    domains = {}
    for node in nodes:
        if (not isinstance(node, dict) or set(node) != fields
                or not all(isinstance(node[field], str) and re.fullmatch(r"[a-zA-Z0-9_.-]{1,128}", node[field])
                           for field in ("node", "domain"))
                or not all(type(node[field]) is int and node[field] >= 0
                           for field in ("usable_bytes", "storage_bytes", "tlog_bytes"))
                or node["storage_bytes"] + node["tlog_bytes"] > node["usable_bytes"]):
            raise ValueError(f"{path}: invalid node name, domain or role disk allocation")
        if node["node"] in names:
            raise ValueError(f"{path}: duplicate node {node['node']}")
        names.add(node["node"])
        domains.setdefault(node["domain"], []).append(node)
    return {"file": str(path), "sha256": sha256(raw).hexdigest(), "domains": domains}


def screen_inventory(inventory, *, storage_peak, tlog_peak, copies, reserve_percent):
    domains = inventory["domains"]
    headroom = 100 - reserve_percent
    storage = {
        domain: min(storage_peak, headroom * sum(node["storage_bytes"] for node in nodes) // 100)
        for domain, nodes in domains.items()
    }
    tlog = {
        domain: max(headroom * node["tlog_bytes"] // 100 for node in nodes)
        for domain, nodes in domains.items()
    }
    losses = {}
    for lost in sorted(domains):
        storage_left = sum(value for domain, value in storage.items() if domain != lost)
        tlog_left = sum(domain != lost and value >= tlog_peak for domain, value in tlog.items())
        losses[lost] = {
            "usable_storage_replica_bytes": storage_left,
            "storage_shortfall_bytes": max(0, storage_peak * copies - storage_left),
            "eligible_tlog_domains": tlog_left,
            "tlog_domain_shortfall": max(0, copies - tlog_left),
        }
    return {
        "storage_replica_bytes": storage_peak,
        "tlog_replica_bytes": tlog_peak,
        "loss_of_domain": losses,
        "capacity_screen_passed": all(
            not loss["storage_shortfall_bytes"] and not loss["tlog_domain_shortfall"] for loss in losses.values()
        ),
    }


def matrix(sample, *, copies, reserve_percent, domains, inventory=None, tlog_peak=None):
    if copies not in (2, 3) or not 0 <= reserve_percent < 100 or domains <= copies:
        raise ValueError("planning requires 2 or 3 copies, a valid reserve and at least one spare fault domain")
    if inventory is not None and (len(inventory["domains"]) != domains
                                  or tlog_peak is None or tlog_peak < sample.tlog_component_peak_bytes):
        raise ValueError("inventory must match the domain count and the TLog budget must cover the measured sample")
    tiers = []
    for tier, objects in TIERS:
        logical = ceil_div(objects * sample.encoded_bytes, sample.objects)
        peak = scaled_peak_bytes(sample, objects)
        after_loss = ceil_div(100 * peak * copies, 100 - reserve_percent)
        per_domain = ceil_div(after_loss, domains - 1)
        row = {
            "tier": tier, "objects": objects, "logical_encoded_bytes": logical,
            "single_copy_peak_bytes": peak, "surviving_capacity_bytes": after_loss,
            "capacity_bytes_per_equal_domain": per_domain, "pre_loss_capacity_bytes": per_domain * domains,
            "acceptance": "NOT_RUN",
        }
        if inventory is not None:
            storage_peak = ceil_div(objects * sample.storage_component_peak_bytes, sample.objects)
            row["candidate_capacity_screen"] = screen_inventory(
                inventory, storage_peak=storage_peak, tlog_peak=tlog_peak, copies=copies, reserve_percent=reserve_percent,
            )
        tiers.append(row)
    return {
        "scope": "isolated-sample sizing scenario",
        "report_file": str(sample.path),
        "report_sha256": sample.report_sha256,
        **({"candidate_inventory": inventory} if inventory is not None else {}),
        "sample": {
            "versions": sample.profile[0], "chunks": sample.profile[1], "objects": sample.objects,
            "keys": sample.keys, "encoded_bytes": sample.encoded_bytes,
            "allocated_peak_bytes": sample.allocated_peak_bytes,
            "storage_component_peak_bytes": sample.storage_component_peak_bytes,
            "tlog_component_peak_bytes": sample.tlog_component_peak_bytes, "content_sha256": sample.content_sha256,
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
    parser.add_argument("--inventory", type=Path, help="candidate node inventory with separate Storage and TLog allocations")
    parser.add_argument("--tlog-peak-bytes", type=int, help="planned peak for one TLog replica, validated by throughput testing")
    args = parser.parse_args()
    if (args.inventory is None) != (args.tlog_peak_bytes is None):
        parser.error("--inventory and --tlog-peak-bytes must be specified together")
    try:
        inventory = read_inventory(args.inventory) if args.inventory else None
        result = [matrix(read_sample(path), copies=args.copies,
                         reserve_percent=args.reserve_percent, domains=args.domains, inventory=inventory,
                         tlog_peak=args.tlog_peak_bytes)
                  for path in args.reports]
    except (OSError, ValueError) as error:
        parser.error(str(error))
    print(json.dumps(result, sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
