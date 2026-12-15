"""Observe transient and settled disk use with isolated FDB 7.4.8 SSD metadata."""

import argparse
from collections import Counter
from contextlib import nullcontext
from hashlib import sha256, shake_256
from itertools import product
import json
from pathlib import Path
from shutil import disk_usage
from stat import S_ISREG
import sys
import time

import fdb
import fdb.tuple as tuples

from tests.poc3.capacity_matrix import FILE_CLASSES, STORAGE_FILES, TLOG_FILES, read_sample, scaled_peak_bytes
from tests.poc3.capacity_probe import (
    BATCH_SIZE, CHUNK_VALUES, CURRENT_VALUE, PREFIX, VERSION_VALUES, metadata, percentile_ms, read_samples,
)
from tests.poc3.fdb_ha_probe import get_status
from tests.poc4.fdb_probe import commit, local_cluster


REGULAR_OBJECT_LIMIT = 10_000_000
ISOLATED_OBJECT_LIMIT = 100_000_000
GIB = 1024**3
WINDOW_SAMPLES = 3
PHYSICAL_INTERVAL = 0.25
PROGRESS_INTERVAL = 30
VERIFY_PAGE_SIZE = 1000
BATCH_ATTEMPTS = 6
READ_PAGE_ATTEMPTS = 6
RETRYABLE_READ_ERRORS = frozenset((1007, 1009, 1031))
RETRYABLE_BATCH_ERRORS = frozenset((1020, 1021, 1031))
CHURN_FAMILIES = frozenset(("event", "idempotency", "q_arc", "q_rep"))


def file_group(relative):
    # This categorization is for the single-node ssd-2 fixture, not a
    # general mapping for Redwood/RocksDB or a production filesystem.
    role_file = relative.parts[0]
    if role_file.startswith("storage-") and role_file.endswith(".sqlite"):
        return "storage_db"
    if role_file.startswith("storage-") and role_file.endswith(".sqlite-wal"):
        return "storage_wal"
    if role_file.startswith("log2-") and role_file.endswith(".sqlite"):
        return "tlog_db"
    if role_file.startswith("log2-") and role_file.endswith(".sqlite-wal"):
        return "tlog_wal"
    if role_file.startswith("logqueue-") and role_file.endswith(".fdq"):
        return "tlog_queue"
    return "other"


def filesystem_sample(root):
    allocation = dict.fromkeys(FILE_CLASSES, 0)
    for path in root.rglob("*"):
        try:
            info = path.lstat()
        except FileNotFoundError:
            continue
        if S_ISREG(info.st_mode):
            allocation[file_group(path.relative_to(root))] += info.st_blocks * 512
    return allocation


def role_sample(release, cluster_file):
    status = get_status(release, cluster_file)["cluster"]
    engine = status.get("configuration", {}).get("storage_engine")
    if engine is not None and engine != "ssd-2":
        raise RuntimeError(f"expected only the development SSD fixture, got engine {engine}")
    roles = [role for proc in status.get("processes", {}).values() for role in proc.get("roles", ())]
    storage = [role for role in roles if role["role"] == "storage" and not role.get("tss")]
    tlog = [role for role in roles if role["role"] == "log"]
    result = {"engine": engine, "storage": None, "tlog": None}
    if len(storage) == 1:
        result["storage"] = {key: storage[0].get(key) for key in
                             ("data_version", "durable_version", "kvstore_used_bytes", "stored_bytes")}
    if len(tlog) == 1:
        result["tlog"] = {key: tlog[0].get(key) for key in
                          ("data_version", "kvstore_used_bytes", "queue_disk_used_bytes")}
    return result


def steady_window(samples, role, committed_version, tolerance):
    window = samples[-WINDOW_SAMPLES:]
    if len(window) != WINDOW_SAMPLES or any(item["engine"] != "ssd-2" or item[role] is None for item in window):
        return False
    if any(item["allocated"]["storage_db" if role == "storage" else "tlog_db"] == 0 for item in window):
        return False
    series = [[item["allocated"][field] for item in window]
              for field in (STORAGE_FILES if role == "storage" else TLOG_FILES)]
    if role == "storage":
        durable = [item[role]["durable_version"] for item in window]
        if any(version is None or version < committed_version for version in durable):
            return False
        series.append([item[role]["kvstore_used_bytes"] for item in window])
    else:
        series.extend([item[role][field] for item in window]
                      for field in ("queue_disk_used_bytes", "kvstore_used_bytes"))
    return all(None not in points and max(points) - min(points) <= tolerance for points in series)


def observe_idle(release, cluster_file, data_dir, last_commit, args):
    start = time.monotonic()
    deadline = start + args.settle_seconds
    samples = []
    settled = {"storage": False, "tlog": False}
    while True:
        native = role_sample(release, cluster_file)
        samples.append({"idle_seconds": time.monotonic() - start,
                        "allocated": filesystem_sample(data_dir), **native})
        settled = {role: steady_window(samples, role, last_commit, args.tolerance_bytes)
                   for role in settled}
        if all(settled.values()) or time.monotonic() >= deadline:
            return samples, settled
        time.sleep(min(args.sample_seconds, max(0, deadline - time.monotonic())))


def stored_value(family, key, value, phase):
    if phase in ("same_size_rewrite", "retention_refill") and family in CHURN_FAMILIES:
        salt = b"same-size-rewrite/" if phase == "same_size_rewrite" else b"retention-refill/"
        return shake_256(salt + key).digest(len(value))
    return value


def commit_batch(db, marker, bounds, stage_start, mutations, deadline, *, send=commit):
    first, last = bounds
    errors = Counter()
    for attempt in range(BATCH_ATTEMPTS):
        if time.monotonic() >= deadline:
            raise TimeoutError("SSD calibration batch exceeded its bounded write time")
        tr = db.create_transaction()
        tr.options.set_timeout(4000)
        try:
            raw = tr[marker].value
            if raw is None:
                if first != stage_start:
                    raise RuntimeError("previous calibration batch receipt is missing")
            else:
                begin, end, stamp = tuples.unpack(raw)
                if not isinstance(stamp, tuples.Versionstamp) or not stamp.is_complete():
                    raise RuntimeError("calibration batch receipt has no complete versionstamp")
                if (begin, end) == bounds and errors:
                    return int.from_bytes(stamp.tr_version[:8], "big"), None, errors
                if not stage_start <= begin < end == first:
                    raise RuntimeError("calibration batch receipt disagrees with the write cursor")
            # An ordinary marker read fences a late original transaction
            # against a retry, even if the first commit is still in flight.
            mutations(tr)
            tr.set_versionstamped_value(marker, tuples.pack_with_versionstamp(
                (first, last, tuples.Versionstamp.incomplete())))
            commit_start = time.monotonic_ns()
            send(tr)
            return tr.get_committed_version(), time.monotonic_ns() - commit_start, errors
        except fdb.FDBError as error:
            if error.code not in RETRYABLE_BATCH_ERRORS or attempt == BATCH_ATTEMPTS - 1:
                raise
            errors[error.code] += 1
            time.sleep(min(0.05 * (attempt + 1), max(0, deadline - time.monotonic())))


def write_phase(db, data_dir, start, stop, versions, chunks, phase, args):
    keys, encoded = Counter(), Counter()
    commit_times = []
    batch_errors = Counter()
    reconciled = 0
    marker = tuples.pack(("cryovault-capacity-progress", phase, start, stop, versions, chunks))
    peak = filesystem_sample(data_dir)
    peak_total = sum(peak.values())
    phase_start = time.monotonic()
    deadline = phase_start + args.write_seconds
    next_sample = phase_start
    next_progress = phase_start + PROGRESS_INTERVAL
    last_commit = 0
    for first in range(start, stop, args.batch_objects):
        if time.monotonic() >= deadline:
            raise TimeoutError("SSD calibration phase exceeded its bounded write time")
        if time.monotonic() >= next_sample and disk_usage(data_dir).free < args.min_free_gib * GIB:
            raise RuntimeError("SSD calibration stopped at the filesystem free-space reserve")
        end = min(first + args.batch_objects, stop)
        affected = [(family, key, value)
                    for object_id in range(first, end)
                    for family, key, value in metadata(object_id, versions, chunks)
                    if phase == "append" or family in CHURN_FAMILIES]

        def mutations(tr):
            if phase in ("retention_trim", "retention_refill"):
                before = [(tr[key], stored_value(family, key, value, "same_size_rewrite")
                           if phase == "retention_trim" else None) for family, key, value in affected]
                assert all(actual.value == expected for actual, expected in before), "unexpected auxiliary metadata"
            for family, key, value in affected:
                if phase == "retention_trim":
                    del tr[key]
                else:
                    tr[key] = stored_value(family, key, value, phase)

        last_commit, commit_time, errors = commit_batch(db, marker, (first, end), start, mutations, deadline)
        batch_errors.update(errors)
        if commit_time is None:
            reconciled += 1
        else:
            commit_times.append(commit_time)
        for family, key, value in affected:
            keys[family] += 1
            encoded[family] += len(key) + len(value)
        now = time.monotonic()
        if now >= next_sample or first + args.batch_objects >= stop:
            allocation = filesystem_sample(data_dir)
            peak = {name: max(old, allocation[name]) for name, old in peak.items()}
            peak_total = max(peak_total, sum(allocation.values()))
            next_sample = now + PHYSICAL_INTERVAL
        if now >= next_progress:
            print(f"{phase} {versions}x{chunks}: {min(first + args.batch_objects, stop)} of {stop} objects "
                  f"committed, last FDB version {last_commit}", file=sys.stderr, flush=True)
            next_progress = now + PROGRESS_INTERVAL
    return {"keys_by_family": dict(keys), "encoded_bytes_by_family": dict(encoded),
            "seconds": time.monotonic() - phase_start, "last_commit_version": last_commit,
            "batch_objects": args.batch_objects, "commits": len(commit_times) + reconciled,
            "commit_latency_samples": len(commit_times), "receipt_reconciliations": reconciled,
            "retried_errors": dict(sorted(batch_errors.items())),
            "commit_p95_ms": percentile_ms(commit_times, 95) if commit_times else None,
            "commit_p99_ms": percentile_ms(commit_times, 99) if commit_times else None,
            "sampled_peak_allocated": peak, "sampled_peak_total_allocated": peak_total}


def verify_spread(db, count, versions, chunks, phase):
    objects = sorted({0, count // 2, count - 1})
    checked = 0
    for object_id in objects:
        tr = db.create_transaction()
        tr.options.set_timeout(4000)
        rows = [(tr[key], stored_value(family, key, value, phase))
                for family, key, value in metadata(object_id, versions, chunks)]
        for actual, expected in rows:
            assert actual.value == expected, f"metadata readback failed for object {object_id}"
        checked += len(rows)
    return checked


def expected_rows(count, versions, chunks, *, trimmed=0, refilled=0):
    schema = (
        [(family, size, (range(versions),)) for family, size in VERSION_VALUES]
        + [(family, size, (range(versions), range(chunks))) for family, size in CHUNK_VALUES]
        + [(CURRENT_VALUE[0], CURRENT_VALUE[1], ())]
    )
    for family, size, indices in sorted(schema):
        # product keeps its input pools materialized. Limit that to the
        # version/Chunk suffix instead of allocating the entire object range.
        tails = tuple(product(*indices))
        for object_id in range(trimmed if family in CHURN_FAMILIES else 0, count):
            phase = "retention_refill" if object_id < refilled else "same_size_rewrite"
            for tail in tails:
                key = tuples.pack(PREFIX + (family, object_id) + tail)
                yield key, stored_value(family, key, shake_256(key).digest(size), phase)


def fetch_metadata_page(tr, cursor, stop):
    return list(tr.get_range(cursor, stop, limit=VERIFY_PAGE_SIZE))


def verify_full(db, count, versions, chunks, seconds, *, trimmed=0, refilled=0,
                fetch=fetch_metadata_page):
    # The isolated fixture has no writers during this pass. Use short read
    # transactions rather than pinning a version beyond FDB's MVCC lifetime.
    bounds = tuples.range(PREFIX)
    cursor = bounds.start
    expected = expected_rows(count, versions, chunks, trimmed=trimmed, refilled=refilled)
    checked = encoded = 0
    digest = sha256()
    errors = Counter()
    attempts = 0
    start = time.monotonic()
    deadline = start + seconds
    next_progress = start + PROGRESS_INTERVAL
    while True:
        now = time.monotonic()
        if now >= deadline:
            raise TimeoutError("full metadata readback exceeded its bounded read time")
        if now >= next_progress:
            print(f"readback {versions}x{chunks}: {checked} rows and {encoded} encoded bytes verified so far",
                  file=sys.stderr, flush=True)
            next_progress = now + PROGRESS_INTERVAL
        tr = db.create_transaction()
        tr.options.set_timeout(max(1, min(4000, int((deadline - now) * 1000))))
        attempts += 1
        try:
            rows = fetch(tr, cursor, bounds.stop)
        except fdb.FDBError as error:
            if error.code not in RETRYABLE_READ_ERRORS or attempts >= READ_PAGE_ATTEMPTS:
                raise
            errors[error.code] += 1
            # A failed page cannot advance the cursor, expected rows or digest.
            time.sleep(min(0.05 * attempts, max(0, deadline - time.monotonic())))
            continue
        attempts = 0
        if not rows:
            if time.monotonic() >= deadline:
                raise TimeoutError("full metadata readback exceeded its bounded read time")
            assert next(expected, None) is None, "metadata scan ended before all expected rows"
            return {"keys": checked, "encoded_bytes": encoded, "seconds": time.monotonic() - start,
                    "content_sha256": digest.hexdigest(), "retried_errors": dict(sorted(errors.items()))}
        for row in rows:
            assert next(expected, None) == (row.key, row.value), f"metadata mismatch at ordered row {checked}"
            for field in (row.key, row.value):
                digest.update(len(field).to_bytes(4, "big"))
                digest.update(field)
            checked += 1
            encoded += len(row.key) + len(row.value)
        cursor = fdb.KeySelector.first_greater_than(rows[-1].key)


def record(emit, phase, count, profile, base, live_keys, live_bytes, work, checked, args, samples, settled):
    latest = samples[-1]
    allocations = latest["allocated"]
    peak = {name: max(allocations[name], *(sample["allocated"][name] for sample in samples),
                      work["sampled_peak_allocated"][name] if work else 0)
            for name in allocations}
    peak_total = max(*(sum(sample["allocated"].values()) for sample in samples),
                     work["sampled_peak_total_allocated"] if work else 0)
    emit({
        "phase": phase, "objects": count, "versions": profile[0], "chunks": profile[1],
        "layout": "single process (Storage and TLog), ssd-2, loopback", "idle_window_samples": WINDOW_SAMPLES,
        "settle_budget_seconds": args.settle_seconds, "tolerance_bytes": args.tolerance_bytes,
        "live_keys_by_family": dict(live_keys), "live_encoded_bytes_by_family": dict(live_bytes),
        "live_encoded_bytes": live_bytes.total(), "live_keys": live_keys.total(),
        "write_phase": work, "verified_key_samples": checked,
        "sampled_component_peak_allocated": peak, "sampled_peak_total_allocated": peak_total,
        "ending_allocation": allocations,
        "delta_from_baseline_allocated": {key: value - base[key] for key, value in allocations.items()},
        "storage_steady_window": settled["storage"], "tlog_steady_window": settled["tlog"],
        "idle_observations": samples,
    })
    return all(settled.values())


def calibrate(release, profile, args, emit):
    versions, chunks = profile
    with local_cluster(release, with_process=True, storage_engine="ssd", scratch_dir=args.scratch_directory) as (db, server):
        cluster_file = Path(server.args[server.args.index("-C") + 1])
        data_dir = Path(server.args[server.args.index("-d") + 1])
        baseline_samples, baseline_settled = observe_idle(release, cluster_file, data_dir, 0, args)
        baseline = baseline_samples[-1]["allocated"]
        keys, encoded = Counter(), Counter()
        current_count = 0
        complete = record(emit, "baseline", 0, profile, baseline, keys, encoded, None, 0, args,
                          baseline_samples, baseline_settled)
        phases = [("append", count) for count in args.objects]
        phases.append(("same_size_rewrite", args.objects[-1]))
        for label, count in phases:
            metrics = write_phase(db, data_dir, current_count if label == "append" else 0, count,
                                  versions, chunks, label, args)
            if label == "append":
                keys.update(metrics["keys_by_family"])
                encoded.update(metrics["encoded_bytes_by_family"])
                current_count = count
            else:
                for family in CHURN_FAMILIES:
                    assert metrics["keys_by_family"][family] == keys[family]
                    assert metrics["encoded_bytes_by_family"][family] == encoded[family]
            samples, steady = observe_idle(release, cluster_file, data_dir, metrics["last_commit_version"], args)
            checked = verify_spread(db, count, versions, chunks, label)
            if label == "append":
                point, listing = read_samples(db, count)
                metrics["namespace_read_latency"] = {
                    name: {"samples": len(timings), "p95_ms": percentile_ms(timings, 95),
                           "p99_ms": percentile_ms(timings, 99)}
                    for name, timings in (("point", point), ("range", listing))
                }
            phase_complete = record(emit, label, count, profile, baseline, keys, encoded, metrics, checked,
                                    args, samples, steady)
            complete = complete and phase_complete
        if args.full_readback:
            verified = verify_full(db, current_count, versions, chunks, args.verify_seconds)
            assert (verified["keys"], verified["encoded_bytes"]) == (keys.total(), encoded.total())
            emit({"phase": "full_readback", "objects": current_count, "versions": versions,
                  "chunks": chunks, **verified})
        if args.retention_cycle:
            affected = current_count // 2
            for label in ("retention_trim", "retention_refill"):
                metrics = write_phase(db, data_dir, 0, affected, versions, chunks, label, args)
                changed_keys = Counter(metrics["keys_by_family"])
                changed_bytes = Counter(metrics["encoded_bytes_by_family"])
                trimming = label == "retention_trim"
                if trimming:
                    keys.subtract(changed_keys)
                    encoded.subtract(changed_bytes)
                else:
                    keys.update(changed_keys)
                    encoded.update(changed_bytes)
                samples, steady = observe_idle(release, cluster_file, data_dir, metrics["last_commit_version"], args)
                verified = verify_full(db, current_count, versions, chunks, args.verify_seconds,
                                       trimmed=affected if trimming else 0, refilled=0 if trimming else affected)
                assert (verified["keys"], verified["encoded_bytes"]) == (keys.total(), encoded.total())
                metrics["affected_objects"] = affected
                metrics["full_readback"] = verified
                phase_complete = record(emit, label, current_count, profile, baseline, keys, encoded, metrics,
                                        verified["keys"], args, samples, steady)
                complete = complete and phase_complete
        return complete


def parse_profile(text):
    try:
        versions, chunks = tuple(map(int, text.lower().split("x")))
    except ValueError as error:
        raise argparse.ArgumentTypeError("profile must use VxC, for example 3x4") from error
    if not (1 <= versions <= 4 and 1 <= chunks <= 8):
        raise argparse.ArgumentTypeError("profile requires 1–4 versions and 1–8 chunks")
    return versions, chunks


def scratch_preflight(directory, baseline, objects, profile, reserve_gib):
    sample = read_sample(baseline)
    if (sample.profile != profile or objects > sample.objects * 10 or
            (objects > REGULAR_OBJECT_LIMIT and sample.objects < REGULAR_OBJECT_LIMIT)):
        raise ValueError("scratch preflight requires a completed same-profile sample within one order of magnitude; "
                         "targets above 10 million require a sample of at least 10 million")
    if not directory.is_absolute() or not directory.is_dir():
        raise ValueError("scratch directory must be an existing absolute path")
    available = disk_usage(directory).free
    peak = scaled_peak_bytes(sample, objects)
    required = peak + reserve_gib * GIB
    return {
        "scope": "isolated single-process SSD scratch preflight",
        "directory": str(directory.resolve()), "report_sha256": sample.report_sha256,
        "objects": objects, "versions": profile[0], "chunks": profile[1],
        "available_bytes": available, "estimated_peak_bytes": peak,
        "reserve_bytes": reserve_gib * GIB, "required_bytes": required,
        "shortfall_bytes": max(0, required - available), "sufficient_space": available >= required,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release_dir", type=Path)
    parser.add_argument("--objects", type=int, nargs="+", default=[1024, 4096],
                        help="increasing cumulative object counts (up to 100,000,000 with large-run preflight)")
    parser.add_argument("--profile", type=parse_profile, action="append", help="repeat for multiple version/Chunk profiles")
    parser.add_argument("--report", type=Path, help="exclusive JSON Lines report path")
    parser.add_argument("--scratch-directory", type=Path, help="dedicated parent for ephemeral FDB data and logs")
    parser.add_argument("--capacity-baseline", type=Path, help="completed same-profile calibration JSONL for large-run preflight")
    parser.add_argument("--space-check", action="store_true", help="report estimated scratch space without creating an FDB")
    parser.add_argument("--sample-seconds", type=float, default=2)
    parser.add_argument("--settle-seconds", type=int, default=30)
    parser.add_argument("--write-seconds", type=int, default=90)
    parser.add_argument("--batch-objects", type=int, default=BATCH_SIZE)
    parser.add_argument("--min-free-gib", type=int, default=1, help="free-space reserve for the fixture filesystem")
    parser.add_argument("--full-readback", action="store_true", help="verify every key and value after the rewrite")
    parser.add_argument("--retention-cycle", action="store_true",
                        help="clear and refill auxiliary metadata for half the objects, verifying every row")
    parser.add_argument("--verify-seconds", type=int, default=180)
    parser.add_argument("--tolerance-bytes", type=int, default=256 * 1024)
    args = parser.parse_args()
    large_run = max(args.objects) > REGULAR_OBJECT_LIMIT
    extended_run = large_run or (max(args.objects) == REGULAR_OBJECT_LIMIT and args.capacity_baseline is not None)
    phase_limit_seconds = 86400 if extended_run else 14400
    if (not __debug__ or not 2 <= len(args.objects) <= 5 or args.objects != sorted(set(args.objects))
            or not 1 <= args.objects[0] <= args.objects[-1] <= ISOLATED_OBJECT_LIMIT
            or not 0.5 <= args.sample_seconds <= 10
            or not 2 * args.sample_seconds < args.settle_seconds <= 120
            or not 1 <= args.write_seconds <= phase_limit_seconds or not 1 <= args.verify_seconds <= phase_limit_seconds
            or not 1 <= args.batch_objects <= 200 or not 1 <= args.min_free_gib <= 1024
            or not 0 <= args.tolerance_bytes <= 1048576):
        parser.error("expected assertions and bounded workloads, timing and tolerance")
    profiles = args.profile or [(1, 1), (1, 4), (3, 4)]
    if not 1 <= len(profiles) <= 4 or len(set(profiles)) != len(profiles):
        parser.error("expected 1–4 distinct profiles")
    if args.scratch_directory is not None and (not args.scratch_directory.is_absolute()
                                                  or not args.scratch_directory.is_dir()):
        parser.error("scratch directory must be an existing absolute path")
    if extended_run and not args.space_check and (not args.report or not args.full_readback):
        parser.error("large calibration requires an exclusive report and full readback")
    if large_run or args.space_check or args.capacity_baseline:
        if not args.scratch_directory or not args.capacity_baseline or len(profiles) != 1:
            parser.error("scratch preflight requires a dedicated directory, one profile and a completed baseline report")
        try:
            space = scratch_preflight(args.scratch_directory, args.capacity_baseline,
                                      args.objects[-1], profiles[0], args.min_free_gib)
        except (OSError, ValueError) as error:
            parser.error(str(error))
        print(json.dumps(space, sort_keys=True), flush=True)
        if not space["sufficient_space"]:
            raise SystemExit(2)
        if args.space_check:
            return
    fdb.api_version(740)
    with args.report.open("x") if args.report else nullcontext() as log:
        def emit(record):
            if log:
                log.write(json.dumps(record, sort_keys=True) + "\n")
                log.flush()
            if record["phase"] == "full_readback":
                print(f"full_readback {record['versions']}x{record['chunks']} objects={record['objects']} "
                      f"keys={record['keys']} encoded={record['encoded_bytes']} "
                      f"seconds={record['seconds']:.3f} sha256={record['content_sha256']}", flush=True)
                return
            print(f"phase={record['phase']} {record['versions']}x{record['chunks']} "
                  f"objects={record['objects']} keys={record['live_keys']} encoded={record['live_encoded_bytes']} "
                  f"storage_steady={record['storage_steady_window']} tlog_steady={record['tlog_steady_window']} "
                  f"allocated={sum(record['ending_allocation'].values())} "
                  f"observed_peak={record['sampled_peak_total_allocated']}", flush=True)
        results = [calibrate(args.release_dir.resolve(), profile, args, emit) for profile in profiles]
    if not all(results):
        raise SystemExit(2)


if __name__ == "__main__":
    main()
