"""Verify AT-030 artifacts and compute isolated run statistics or a live prefix."""

import argparse
import fcntl
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import stat
from types import SimpleNamespace

from tests.poc_endurance.runner import (
    FORMAT, LATENCY_OPERATIONS, SIZES, artifact_usage, read_json, record_path, session_ranges, verify_cycle,
)

PROCESSES = ("driver", "fdb")
RESOURCES = ("rss_kib", "threads", "fd")


def number(value, *, integer=False):
    if integer:
        return type(value) is int and value >= 0
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def summarize_session(root, rows, start, end, name, session, args):
    cycles = end - start
    # Equal, non-overlapping chronological windows show whether quiescent
    # resource use shifted between the start and finish of one process session.
    width = max(1, cycles // 10) if cycles >= 2 else 0
    windows = (
        {"first": {"first_cycle": start, "cycles": width, "resources": {}},
         "last": {"first_cycle": end - width, "cycles": width, "resources": {}}}
        if width else {}
    )
    result = {"report": name, "status": session["status"], "started_utc": session["started_utc"],
              "ended_utc": session["ended_utc"], "first_cycle": start, "completed_cycles": cycles,
              "end_time_basis": session.get("end_time_basis", "recorded_by_owner"),
              "source_commit": session.get("source_commit"), "wall_cycle_seconds": 0.0,
              "verified_objects": 0, "verified_payload_bytes": 0, "fault_signals": 0,
              "archive_events": 0, "duplicate_archive_denials": 0, "cold_read_denials": 0,
              "resources": {}, "resource_windows": windows, "latency_ms": {},
              "verified_cycle_artifacts": {"files": 0, "bytes": 0}}
    if "run_window" in session:
        window = session["run_window"]
        elapsed, requested = window["elapsed_seconds"], window["requested_seconds"]
        if ((requested is not None and (not number(requested, integer=True) or requested == 0))
                or (elapsed is not None and not number(elapsed))
                or (session["status"] == "duration_complete" and
                    (requested is None or elapsed is None or elapsed < requested))):
            raise ValueError(f"invalid run window in session {name}")
        result["run_window"] = window
    samples = {operation: [] for operation in LATENCY_OPERATIONS}
    checkpoint_digest = sha256()
    for index in range(start, end):
        path = rows[index]
        raw = path.read_bytes()
        row = json.loads(raw)
        checkpoint_digest.update(sha256(raw).digest())
        if path.name != f"{index:08d}.json" or type(row["cycle"]) is not int or row["cycle"] != index:
            raise ValueError(f"noncontiguous cycle checkpoint: {path.name}")
        verify_cycle(root, index, row, args)
        attempt = record_path(root, row["lanes"][0]["archive"]).parent.parent.parent
        retained = artifact_usage(attempt)
        if row["retained_artifacts_this_cycle"] != retained:
            raise ValueError(f"retained artifact counts differ at cycle {index}")
        for field, count in retained.items():
            result["verified_cycle_artifacts"][field] += count
        if not number(row["seconds"]) or row["seconds"] == 0:
            raise ValueError(f"invalid elapsed time at cycle {index}")
        result["wall_cycle_seconds"] += row["seconds"]
        result["fault_signals"] += len(row["fault_signals"])
        for lane in row["lanes"]:
            result["verified_objects"] += 1
            result["verified_payload_bytes"] += lane["size"]
            result["archive_events"] += lane["durable_event_count"]
            result["duplicate_archive_denials"] += lane["blocked_duplicate_archives"]
            result["cold_read_denials"] += lane["expected_cold_refusals"]
            for call in lane["latency_samples"]:
                if not number(call["milliseconds"]):
                    raise ValueError(f"invalid latency at cycle {index}")
                samples[call["operation"]].append(call["milliseconds"])
        merge_resources(result["resources"], row["resources"], args.workers)
        if width and index < start + width:
            merge_resources(windows["first"]["resources"], row["resources"], args.workers)
        elif width and index >= end - width:
            merge_resources(windows["last"]["resources"], row["resources"], args.workers)
    result["checkpoint_prefix_sha256"] = checkpoint_digest.hexdigest()
    result["wall_cycle_seconds"] = round(result["wall_cycle_seconds"], 3)
    result["latency_ms"] = {operation: latency_stats(values) for operation, values in samples.items() if values}
    return result


def merge_resources(total, source, workers):
    before, peak, after = (source[stage] for stage in ("before", "peak_during_load", "after"))
    pending = peak["lane_backlog"]
    if (before["lane_backlog"] != 0 or after["lane_backlog"] != 0 or
            not number(pending, integer=True) or pending > workers):
        raise ValueError("invalid recorded backpressure or backlog")
    total["peak_lane_backlog"] = max(total.get("peak_lane_backlog", 0), pending)
    for process in PROCESSES:
        aggregate = total.setdefault(process, {})
        for name in RESOURCES:
            first, high, last = (stage[process][name] for stage in (before, peak, after))
            if not all(number(value, integer=True) for value in (first, high, last)) or high < first:
                raise ValueError(f"invalid recorded {process} {name}")
            metric = aggregate.setdefault(name, {"before_first": first, "after_min": last,
                                                  "after_max": last, "peak_observed": high})
            metric["after_min"] = min(metric["after_min"], last)
            metric["after_max"] = max(metric["after_max"], last)
            metric["after_last"] = last
            metric["peak_observed"] = max(metric["peak_observed"], high, last)


def latency_stats(values):
    values.sort()
    return {"samples": len(values), "p50": round(values[math.ceil(len(values) * 0.50) - 1], 3),
            "p95": round(values[math.ceil(len(values) * 0.95) - 1], 3),
            "p99": round(values[math.ceil(len(values) * 0.99) - 1], 3), "max": round(values[-1], 3)}


def session_records(root):
    return sorted((path.name, read_json(path)) for path in (root / "sessions").glob("session-*.json"))


def require_active_owner(descriptor):
    try:
        fcntl.flock(descriptor, fcntl.LOCK_SH | fcntl.LOCK_NB)
    except BlockingIOError:
        return
    raise ValueError("live prefix requires an active report owner holding the exclusive lock")


def live_ranges(records, count):
    active = [(name, record) for name, record in records if record.get("status") == "running"]
    if len(active) != 1:
        raise ValueError("live prefix requires one running session")
    name, record = active[0]
    start = record["first_cycle"]
    if (type(start) is not int or not 0 <= start <= count or not record.get("started_utc")
            or "ended_utc" in record or "completed_cycles" in record):
        raise ValueError(f"invalid active session boundary: {name}")
    closed = [(label, entry) for label, entry in records if label != name]
    return [*session_ranges(closed, start), (start, count, name, {**record, "ended_utc": None})]


def require_duration(sessions, seconds):
    if not any(row["status"] == "duration_complete" and row["completed_cycles"] > 0
               and row["fault_signals"] > 0
               and row.get("run_window", {}).get("requested_seconds", 0) >= seconds
               for row in sessions):
        raise ValueError(f"no single verified session ran the requested {seconds} seconds to completion")


def summarize(root, *, live_prefix=False, required_seconds=None):
    if required_seconds is not None and (
            type(required_seconds) is not int or required_seconds < 1 or live_prefix):
        raise ValueError("duration verification requires a positive number and a finished report")
    root = root.absolute()
    descriptor = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(descriptor)
        if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) & 0o077:
            raise ValueError("report root must be a privately owned directory")
        if live_prefix:
            require_active_owner(descriptor)
        else:
            fcntl.flock(descriptor, fcntl.LOCK_SH | fcntl.LOCK_NB)
        campaign = read_json(root / "campaign.json")
        params = campaign["parameters"]
        if (params["format"] != FORMAT or params["sizes"] != list(SIZES) or
                any(type(params[field]) is not int for field in ("workers", "seed", "fault_every")) or
                not 1 <= params["workers"] <= 8 or params["fault_every"] < 1):
            raise ValueError("unsupported campaign format or workload")
        args = SimpleNamespace(**{field: params[field] for field in ("workers", "seed", "fault_every")})
        records = session_records(root)
        rows = sorted((root / "cycles").glob("*.json"))
        if not rows:
            raise ValueError("summary requires at least one verified cycle")
        ranges = live_ranges(records, len(rows)) if live_prefix else session_ranges(records, len(rows))
        sessions = [summarize_session(root, rows, *entry, args) for entry in ranges]
        result = {"format": FORMAT, "campaign_source_commit": campaign.get("source_commit"),
                  "verified_cycles": len(rows), "sessions": sessions}
        if live_prefix:
            # The reader deliberately does not take over the active owner.
            # Atomically published cycle files are immutable. Ignore new cycles
            # and reject a session boundary change during the verification.
            if session_records(root) != records:
                raise ValueError("session changed during live prefix verification")
            require_active_owner(descriptor)
            result["scope"] = "published live prefix"
        else:
            if required_seconds is not None:
                require_duration(sessions, required_seconds)
            result["retained"] = artifact_usage(root / "attempts")
        return result
    finally:
        os.close(descriptor)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--live-prefix", action="store_true", help="verify atomically published cycles without stopping the owner")
    mode.add_argument("--require-duration", type=int, metavar="SECONDS",
                      help="require one completed duration session and verified injected faults")
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    try:
        result = summarize(args.report, live_prefix=args.live_prefix, required_seconds=args.require_duration)
        print(json.dumps(result, indent=2, sort_keys=True))
    except (AssertionError, KeyError, OSError, OverflowError, TypeError, ValueError) as exc:
        parser.exit(1, f"endurance report verification failed: {exc}\n")


if __name__ == "__main__":
    main()
