"""Verify finished AT-030 artifacts before computing isolated run statistics."""

import argparse
import fcntl
import json
import math
import os
from pathlib import Path
import stat
from types import SimpleNamespace

from tests.poc_endurance.runner import FORMAT, LATENCY_OPERATIONS, SIZES, artifact_usage, read_json, record_path, verify_cycle

PROCESSES = ("driver", "fdb")
RESOURCES = ("rss_kib", "threads", "fd")
FINISHED = {"cycle_limit", "duration_complete", "artifact_cap", "interrupted", "failed"}


def session_ranges(files, cycle_count):
    sessions = []
    for path in files:
        record = read_json(path)
        start, end = record["first_cycle"], record.get("completed_cycles")
        if (record["status"] not in FINISHED or type(start) is not int or type(end) is not int or
                not 0 <= start <= end <= cycle_count or not record.get("ended_utc")):
            raise ValueError(f"unfinished or invalid session: {path.name}")
        sessions.append((start, end, path.name, record))
    sessions.sort(key=lambda item: item[:3])
    last = 0
    for start, end, name, _ in sessions:
        if start != end:
            if start != last:
                raise ValueError(f"overlapping or missing cycle coverage at {name}")
            last = end
    if last != cycle_count or not sessions or not cycle_count:
        raise ValueError("retained cycles require complete session coverage")
    return sessions


def number(value, *, integer=False):
    if integer:
        return type(value) is int and value >= 0
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def summarize_session(root, rows, start, end, name, session, args):
    result = {"report": name, "status": session["status"], "started_utc": session["started_utc"],
              "ended_utc": session["ended_utc"], "first_cycle": start, "completed_cycles": end - start,
              "source_commit": session.get("source_commit"), "wall_cycle_seconds": 0.0,
              "verified_objects": 0, "verified_payload_bytes": 0, "fault_signals": 0,
              "archive_events": 0, "duplicate_archive_denials": 0, "cold_read_denials": 0,
              "resources": {}, "latency_ms": {}}
    samples = {operation: [] for operation in LATENCY_OPERATIONS}
    for index in range(start, end):
        path = rows[index]
        row = read_json(path)
        if path.name != f"{index:08d}.json" or type(row["cycle"]) is not int or row["cycle"] != index:
            raise ValueError(f"noncontiguous cycle checkpoint: {path.name}")
        verify_cycle(root, index, row, args)
        attempt = record_path(root, row["lanes"][0]["archive"]).parent.parent.parent
        if row["retained_artifacts_this_cycle"] != artifact_usage(attempt):
            raise ValueError(f"retained artifact counts differ at cycle {index}")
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


def summarize(root):
    descriptor = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(descriptor)
        if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) & 0o077:
            raise ValueError("report root must be a privately owned directory")
        fcntl.flock(descriptor, fcntl.LOCK_SH | fcntl.LOCK_NB)
        campaign = read_json(root / "campaign.json")
        params = campaign["parameters"]
        if (params["format"] != FORMAT or params["sizes"] != list(SIZES) or
                any(type(params[field]) is not int for field in ("workers", "seed", "fault_every")) or
                not 1 <= params["workers"] <= 8 or params["fault_every"] < 1):
            raise ValueError("unsupported campaign format or workload")
        args = SimpleNamespace(**{field: params[field] for field in ("workers", "seed", "fault_every")})
        rows = sorted((root / "cycles").glob("*.json"))
        sessions = session_ranges((root / "sessions").glob("session-*.json"), len(rows))
        return {"format": FORMAT, "campaign_source_commit": campaign.get("source_commit"),
                "verified_cycles": len(rows), "retained": artifact_usage(root / "attempts"),
                "sessions": [summarize_session(root, rows, *session, args) for session in sessions]}
    finally:
        os.close(descriptor)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    try:
        print(json.dumps(summarize(args.report), indent=2, sort_keys=True))
    except (AssertionError, KeyError, OSError, OverflowError, TypeError, ValueError) as exc:
        parser.exit(1, f"endurance report verification failed: {exc}\n")


if __name__ == "__main__":
    main()
