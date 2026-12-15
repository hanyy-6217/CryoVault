"""AT-030 isolated mixed S3/FDB/mock-media campaign with durable reports."""

import argparse
import base64
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import closing, contextmanager
from datetime import datetime, timezone
import fcntl
import hashlib
from importlib.metadata import version
import json
import math
import os
from pathlib import Path
import platform
import re
import secrets
import shutil
import stat
import subprocess
import tempfile
import threading
import time

import fdb

from tests.poc4 import fdb_probe
from tests.poc_endurance import parent_exec
from tests.poc_s3 import acceptance, faults, s3_flow
from tests.poc_s3.s3_flow import BUCKET, Flow, gateway


FORMAT = 2
SIZES = (4096, 64 * 1024, 1024 * 1024)
DEFAULT_CAP = 256 * 1024 * 1024
FAULT_SIGNALS = ["failed_media_sync", "corrupt_media_manifest", "corrupt_media_payload"]
LATENCY_OPERATIONS = ["PUT", "HEAD", "GET", "RANGE", "ARCHIVE", "RESTORE_REQUEST", "GET_RESTORED"]
FINISHED_SESSIONS = {"cycle_limit", "duration_complete", "artifact_cap", "filesystem_reserve",
                     "interrupted", "failed", "owner_lost"}


def utc():
    return datetime.now(timezone.utc).isoformat()


def sync_directory(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def write_json(path, content):
    # Each cycle is acknowledged only after its complete report is durable.
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, prefix=".report-", delete=False) as file:
        temporary = Path(file.name)
        json.dump(content, file, sort_keys=True, indent=2)
        file.write("\n")
        file.flush()
        os.fsync(file.fileno())
    try:
        os.replace(temporary, path)
        sync_directory(path.parent)
    finally:
        temporary.unlink(missing_ok=True)


def read_json(path):
    return json.loads(path.read_text())


def inputs(args):
    sources = [Path(module.__file__) for module in (acceptance, faults, s3_flow, fdb_probe, parent_exec)]
    sources.append(Path(__file__))
    for item in ("fdbserver.x86_64", "fdbcli.x86_64"):
        sources.append(args.release / item)
    return {
        "format": FORMAT,
        "seed": args.seed,
        "workers": args.workers,
        "sizes": SIZES,
        "fault_every": args.fault_every,
        "binding": version("foundationdb"),
        "sdk": version("botocore"),
        "inputs_sha256": {source.name: file_hash(source) for source in sources},
    }


def file_hash(path):
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def source_commit():
    repo = Path(__file__).resolve().parents[2]
    try:
        return subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=repo, text=True, stderr=subprocess.DEVNULL, timeout=3,
        ).strip()
    except (OSError, subprocess.SubprocessError):
        return None


@contextmanager
def report_root(args):
    root = args.report
    if not args.resume:
        root.mkdir(mode=0o700)
    metadata = root.lstat()
    if not stat.S_ISDIR(metadata.st_mode) or metadata.st_uid != os.geteuid() or metadata.st_mode & 0o077:
        raise ValueError("report root must be a privately owned directory")
    descriptor = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        campaign = root / "campaign.json"
        parameters = inputs(args)
        if args.resume:
            existing = read_json(campaign)
            if s3_flow.encoded(existing["parameters"]) != s3_flow.encoded(parameters):
                raise ValueError("resume inputs differ from the campaign manifest")
        else:
            (root / "cycles").mkdir()
            (root / "attempts").mkdir()
            (root / "sessions").mkdir()
            write_json(campaign, {"parameters": parameters, "created_utc": utc(), "source_commit": source_commit()})
        yield root
    finally:
        os.close(descriptor)


def record_path(root, name):
    relative = Path(name)
    path = (root / relative).resolve(strict=True)
    if relative.is_absolute() or not path.is_relative_to(root / "attempts") or not path.is_file():
        raise ValueError(f"invalid retained data path {name}")
    return path


def verify_manifest(path, archive, attempt, number, lane, data):
    with path.open("rb") as source:
        raw = source.read(4097)
    if len(raw) > 4096 or hashlib.sha256(raw).hexdigest() != lane["manifest_sha256"]:
        raise ValueError(f"retained manifest disagrees with the checkpoint digest: {path}")
    manifest = json.loads(raw)
    if not isinstance(manifest, dict) or raw != s3_flow.encoded(manifest):
        raise ValueError(f"invalid retained manifest encoding: {path}")
    placement = manifest.get("attempt")
    if (not isinstance(placement, str) or re.fullmatch(r"[0-9a-f]{32}", placement) is None or
            manifest.get("profile") != "cryovault-s3-poc" or manifest.get("volume") != "AT030-MOCK" or
            manifest.get("name") != archive.name or
            archive.name != f"cryovault-s3-poc-{attempt.name}-{number}-{placement}.bin"):
        raise ValueError(f"retained manifest placement disagrees with the cycle lane: {path}")
    obj = manifest.get("object")
    if (not isinstance(obj, dict) or obj.get("size") != len(data) or obj.get("sha256") != lane["sha256"] or
            obj.get("etag") != hashlib.md5(data, usedforsecurity=False).hexdigest() or
            not isinstance(obj.get("id"), str) or re.fullmatch(r"[0-9a-f]{32}", obj["id"]) is None):
        raise ValueError(f"retained manifest object disagrees with the cycle lane: {path}")


def verify_cycle(root, index, report, args):
    lanes = report["lanes"]
    expected_faults = FAULT_SIGNALS if index % args.fault_every == 0 else []
    if (len(lanes) != args.workers or report["fault_signals"] != expected_faults or
            report["completed_pending_tasks"] != 0 or report["remaining_python_threads"] != 0):
        raise ValueError(f"cycle {index} has incomplete workload evidence")
    attempts = set()
    for number, lane in enumerate(lanes):
        data = payload(args.seed, index, number)
        expected_size = len(data)
        expected_digest = hashlib.sha256(data).hexdigest()
        calls = lane["latency_samples"]
        if (type(lane["lane"]) is not int or lane["lane"] != number or lane["size"] != expected_size or
                lane["sha256"] != expected_digest or
                any(lane[key] != 1 for key in ("durable_event_count", "blocked_duplicate_archives",
                                              "expected_cold_refusals")) or
                [call["operation"] for call in calls] != LATENCY_OPERATIONS or
                any(not math.isfinite(call["milliseconds"]) or call["milliseconds"] < 0 for call in calls)):
            raise ValueError(f"invalid evidence for cycle {index} lane {number}")
        archive = record_path(root, lane["archive"])
        restore = record_path(root, lane["restore"])
        attempt = archive.parent.parent.parent
        lane_path = attempt / f"lane-{number}"
        if (attempt.parent != root / "attempts" or not attempt.name.startswith(f"cycle-{index:08d}-") or
                archive.parent != lane_path / "media" or restore.parent != lane_path / "restore"):
            raise ValueError(f"cycle {index} lane {number} refers to another workload")
        attempts.add(attempt)
        for path in (archive, restore):
            if path.stat().st_size != expected_size or file_hash(path) != expected_digest:
                raise ValueError(f"retained payload disagrees with cycle {index} lane {number}: {path}")
        manifest = record_path(root, str(archive.with_name(archive.name + ".manifest").relative_to(root)))
        verify_manifest(manifest, archive, attempt, number, lane, data)
    if len(attempts) != 1:
        raise ValueError(f"cycle {index} mixes independent attempts")


def prior_cycles(root, args):
    count = 0
    for index, source in enumerate(sorted((root / "cycles").glob("*.json"))):
        report = read_json(source)
        if source.name != f"{index:08d}.json" or report["cycle"] != index:
            raise ValueError(f"noncontiguous cycle checkpoint: {source}")
        if args.resume:
            verify_cycle(root, index, report, args)
        count += 1
    return count


def session_ranges(records, cycle_count):
    sessions = []
    for name, record in records:
        start, end = record["first_cycle"], record.get("completed_cycles")
        if (record["status"] not in FINISHED_SESSIONS or type(start) is not int or type(end) is not int or
                not 0 <= start <= end <= cycle_count or not record.get("started_utc") or not record.get("ended_utc")):
            raise ValueError(f"unfinished or invalid session: {name}")
        if record["status"] == "owner_lost" and record.get("end_time_basis") != "observed_after_lock_reacquisition":
            raise ValueError(f"missing owner-loss observation status: {name}")
        sessions.append((start, end, name, record))
    sessions.sort(key=lambda item: item[:3])
    last = 0
    for start, end, name, _ in sessions:
        if start != end:
            if start != last:
                raise ValueError(f"overlapping or missing cycle coverage at {name}")
            last = end
    if last != cycle_count:
        raise ValueError("retained cycles require complete session coverage")
    return sessions


def reconcile_abandoned_session(root, verified_count):
    # The caller owns the exclusive report lock and has already validated
    # every durable cycle. A dead owner may leave exactly one open range.
    closed, pending = [], []
    for path in (root / "sessions").glob("session-*.json"):
        record = read_json(path)
        if record["status"] == "running":
            pending.append((path, record))
        else:
            closed.append((path.name, record))
    if not pending:
        session_ranges(closed, verified_count)
        return
    if len(pending) != 1:
        raise ValueError("ambiguous abandoned sessions")
    path, record = pending[0]
    start = record["first_cycle"]
    if (type(start) is not int or not 0 <= start <= verified_count or
            not record.get("started_utc") or "ended_utc" in record or "completed_cycles" in record):
        raise ValueError(f"invalid abandoned session: {path.name}")
    session_ranges(closed, start)
    write_json(path, {**record, "status": "owner_lost", "completed_cycles": verified_count,
                      "ended_utc": utc(), "end_time_basis": "observed_after_lock_reacquisition"})


def artifact_usage(root):
    files = bytes_count = 0
    for path in root.rglob("*"):
        item = path.lstat()
        if stat.S_ISLNK(item.st_mode):
            raise ValueError(f"unexpected symlink in retained artifacts: {path}")
        if stat.S_ISREG(item.st_mode):
            files += 1
            bytes_count += item.st_size
    return {"files": files, "bytes": bytes_count}


def process_metrics(pid):
    proc = Path("/proc") / str(pid)
    fields = dict(line.split(":", 1) for line in (proc / "status").read_text().splitlines() if ":" in line)
    return {"rss_kib": int(fields["VmRSS"].split()[0]), "threads": int(fields["Threads"]),
            "fd": len(list((proc / "fd").iterdir()))}


def sample(server, pending):
    return {"driver": process_metrics(os.getpid()), "fdb": process_metrics(server.pid),
            "lane_backlog": pending}


def per_lane_size(cycle, number):
    return SIZES[(cycle + number) % len(SIZES)]


def payload(seed, cycle, number):
    return hashlib.shake_256(f"at030:{seed}:{cycle}:{number}".encode()).digest(per_lane_size(cycle, number))


def sync_local_media(media):
    for item in media.iterdir():
        descriptor = os.open(item, os.O_RDONLY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
    sync_directory(media)


def race_archive(flow, name, media):
    reached_sync = threading.Event()
    continue_sync = threading.Event()

    def suspended_sync():
        reached_sync.set()
        if not continue_sync.wait(12):
            raise TimeoutError("archive synchronization barrier timed out")
        sync_local_media(media)

    with ThreadPoolExecutor(max_workers=1) as worker:
        owner = worker.submit(flow.archive, name, media, suspended_sync)
        try:
            assert reached_sync.wait(12), "expected writer to reach media sync"
            try:
                flow.archive(name, media, lambda: None)
            except RuntimeError as error:
                assert "reconciliation" in str(error), error
            else:
                raise AssertionError("concurrent archive bypassed unresolved Attempt")
            assert not flow.archive_events(), "candidate archive was prematurely published"
        finally:
            continue_sync.set()
        owner.result(timeout=15)
    flow.archive(name, media, lambda: None)


def exercise_lane(db, root, attempt, cycle, number, seed):
    work = attempt / f"lane-{number}"
    work.mkdir()
    media = work / "media"
    media.mkdir()
    flow = Flow(db, work, f"{attempt.name}-{number}", "AT030-MOCK")
    data = payload(seed, cycle, number)
    digest = hashlib.sha256(data).hexdigest()
    auth = ("at030-" + secrets.token_hex(8), secrets.token_hex(32))
    name = f"lane-{number}/object-{cycle:08d}"
    request = {"Bucket": BUCKET, "Key": name}
    calls = []

    def measured(operation, call):
        start = time.monotonic_ns()
        result = call()
        calls.append({"operation": operation, "milliseconds": (time.monotonic_ns() - start) / 1_000_000})
        return result

    def fetched(client, **options):
        reply = client.get_object(**request, **options)
        with reply["Body"] as stream:
            return stream.read()

    with gateway(flow, auth) as endpoint, closing(acceptance.sdk(endpoint, auth)) as client:
        reply = measured("PUT", lambda: client.put_object(**request, Body=data,
                         ChecksumSHA256=base64.b64encode(bytes.fromhex(digest)).decode()))
        assert reply["ResponseMetadata"]["HTTPStatusCode"] == 200
        assert measured("HEAD", lambda: client.head_object(**request))["ContentLength"] == len(data)
        assert measured("GET", lambda: fetched(client)) == data
        assert measured("RANGE", lambda: fetched(client, Range="bytes=0-63")) == data[:64]

        measured("ARCHIVE", lambda: race_archive(flow, name, media))
        obj, location, _ = flow.state(name)
        event, = flow.archive_events()
        assert location["state"] == "COMMITTED" and json.loads(event.value)["attempt"] == location["attempt"]
        assert obj["sha256"] == digest
        assert {item.name for item in media.iterdir()} == {location["name"], location["name"] + ".manifest"}
        archive_path = media / location["name"]
        assert file_hash(archive_path) == digest
        (work / "staging" / obj["id"]).unlink()
        acceptance.expect_error("InvalidObjectState", lambda: client.get_object(**request))

        flow.restore_volume = media
        flow.restore_gate.set()
        restored = measured("RESTORE_REQUEST", lambda: client.restore_object(**request, RestoreRequest={"Days": 1}))
        assert restored["ResponseMetadata"]["HTTPStatusCode"] == 202
        flow.restore_thread.join(timeout=12)
        assert not flow.restore_thread.is_alive(), "restore task did not drain"
        _, _, job = flow.state(name)
        assert job["state"] == "READY"
        restore_path = work / "restore" / job["id"]
        assert file_hash(restore_path) == digest
        assert measured("GET_RESTORED", lambda: fetched(client)) == data

    sync_directory(work)

    manifest = archive_path.with_name(archive_path.name + ".manifest")
    return {
        "lane": number, "size": len(data), "sha256": digest, "manifest_sha256": file_hash(manifest),
        "archive": str(archive_path.relative_to(root)), "restore": str(restore_path.relative_to(root)),
        "durable_event_count": 1, "blocked_duplicate_archives": 1, "expected_cold_refusals": 1, "latency_samples": calls,
    }


def inject_faults(db, attempt):
    work = attempt / "faults"
    work.mkdir()
    media = work / "media"
    media.mkdir()
    flow = Flow(db, work, f"{attempt.name}-faults", "AT030-MOCK")
    faults.verify_failed_seal(flow, media)
    faults.verify_bad_media(flow, media)
    return FAULT_SIGNALS


def exercise_cycle(db, server, root, attempt, index, args):
    python_threads = set(threading.enumerate())
    before = sample(server, 0)
    start = time.monotonic()
    peaks = {"driver": dict(before["driver"]), "fdb": dict(before["fdb"]), "lane_backlog": 0}
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        jobs = [pool.submit(exercise_lane, db, root, attempt, index, number, args.seed)
                for number in range(args.workers)]
        active = set(jobs)
        while active:
            observed = sample(server, sum(not job.done() for job in active))
            for process in ("driver", "fdb"):
                for name, value in observed[process].items():
                    peaks[process][name] = max(peaks[process][name], value)
            peaks["lane_backlog"] = max(peaks["lane_backlog"], observed["lane_backlog"])
            _, active = wait(active, timeout=0.20)
        lanes = [job.result() for job in jobs]
    injected = inject_faults(db, attempt) if index % args.fault_every == 0 else []
    deadline = time.monotonic() + 3
    remaining = set(threading.enumerate()) - python_threads
    while remaining and time.monotonic() < deadline:
        time.sleep(0.01)
        remaining = set(threading.enumerate()) - python_threads
    assert not remaining, f"Python exercise threads did not drain: {[thread.name for thread in remaining]}"
    sync_directory(attempt)
    sync_directory(attempt.parent)
    return {
        "cycle": index, "completed_utc": utc(), "seconds": time.monotonic() - start,
        "lanes": lanes, "fault_signals": injected, "completed_pending_tasks": 0, "remaining_python_threads": 0,
        "resources": {"before": before, "peak_during_load": peaks, "after": sample(server, 0)},
        "retained_artifacts_this_cycle": artifact_usage(attempt),
    }


def run(args):
    with report_root(args) as root:
        count = prior_cycles(root, args)
        if args.resume:
            # A previous process can observe a rename without successfully
            # syncing its directory. Durably confirm the verified entries
            # before making a session boundary authoritative.
            sync_directory(root / "cycles")
            sync_directory(root / "sessions")
            reconcile_abandoned_session(root, count)
        usage = artifact_usage(root / "attempts")
        session = root / "sessions" / f"session-{secrets.token_hex(8)}.json"
        started = utc()
        commit_id = source_commit()
        start_cycle = count
        status = "cycle_limit"
        last_error = None
        last_attempt = None
        checkpoint_publication_pending = False
        window = {"requested_seconds": args.run_seconds, "pause_seconds": args.pause,
                  "max_retained_bytes": args.max_bytes, "min_free_bytes": args.min_free_bytes,
                  "elapsed_seconds": None, "lowest_observed_free_bytes": None}
        write_json(session, {"started_utc": started, "status": "running", "first_cycle": count,
                             "source_commit": commit_id, "run_window": window})
        try:
            with fdb_probe.local_cluster(args.release, with_process=True,
                                         wrap_command=parent_exec.parent_bound_command) as (db, server):
                ready = time.monotonic()
                deadline = ready + args.run_seconds if args.run_seconds else None
                while args.cycles is None or count < args.cycles:
                    if deadline is not None and time.monotonic() >= deadline:
                        status = "duration_complete"
                        break
                    # Each lane discards its Staging file after archive and retains
                    # the media and restore copies plus a small manifest.
                    cycle_budget = sum(2 * per_lane_size(count, n) for n in range(args.workers)) + 64 * 1024
                    if usage["bytes"] + cycle_budget > args.max_bytes:
                        status = "artifact_cap"
                        break
                    free = min(shutil.disk_usage(root).free, shutil.disk_usage(tempfile.gettempdir()).free)
                    previous_free = window["lowest_observed_free_bytes"]
                    window["lowest_observed_free_bytes"] = free if previous_free is None else min(free, previous_free)
                    if free < args.min_free_bytes + cycle_budget:
                        status = "filesystem_reserve"
                        break
                    attempt = Path(tempfile.mkdtemp(prefix=f"cycle-{count:08d}-", dir=root / "attempts"))
                    last_attempt = str(attempt.relative_to(root))
                    report = exercise_cycle(db, server, root, attempt, count, args)
                    for field in usage:
                        usage[field] += report["retained_artifacts_this_cycle"][field]
                    report["retained_artifacts_total"] = usage
                    checkpoint_publication_pending = True
                    write_json(root / "cycles" / f"{count:08d}.json", report)
                    count += 1
                    checkpoint_publication_pending = False
                    print(f"cycle={count} lanes={len(report['lanes'])} retained_bytes={usage['bytes']} "
                          f"faults={len(report['fault_signals'])}", flush=True)
                    if args.pause:
                        time.sleep(min(args.pause, max(0, deadline - time.monotonic())) if deadline else args.pause)
                window["elapsed_seconds"] = time.monotonic() - ready
        except BaseException as error:
            status = "interrupted" if isinstance(error, KeyboardInterrupt) else "failed"
            last_error = f"{type(error).__name__}: {error}"
            raise
        finally:
            # Never close the session with an older count while the publication
            # could have succeeded. A new owner can prove the boundary on disk.
            if not checkpoint_publication_pending:
                write_json(session, {
                    "started_utc": started, "ended_utc": utc(), "first_cycle": start_cycle, "completed_cycles": count,
                    "status": status, "error": last_error, "last_attempt": last_attempt, "source_commit": commit_id,
                    "platform": platform.platform(), "fdb_topology": "single process, memory engine, loopback",
                    "artifact_usage": artifact_usage(root / "attempts"), "run_window": window,
                })
        print(f"status={status} completed={count} report={root}", flush=True)
        return status


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=lambda value: Path(value).resolve())
    parser.add_argument("report", type=lambda value: Path(os.path.abspath(value)))
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--cycles", type=int, help="total completed cycle target, including retained checkpoints")
    parser.add_argument("--run-seconds", type=int, help="stop before the next cycle after the elapsed budget")
    parser.add_argument("--workers", type=int, default=3)
    parser.add_argument("--seed", type=int, default=20261212)
    parser.add_argument("--fault-every", type=int, default=2)
    parser.add_argument("--max-bytes", type=int, default=DEFAULT_CAP, help="cap retained synthetic artifacts")
    parser.add_argument("--min-free-bytes", type=int, default=0, help="keep this filesystem space available")
    parser.add_argument("--pause", type=float, default=0, help="seconds to pause between cycles")
    args = parser.parse_args()
    if (not __debug__ or not 1 <= args.workers <= 8 or args.fault_every < 1 or
            not math.isfinite(args.pause) or args.pause < 0 or args.max_bytes < 1 or args.min_free_bytes < 0):
        parser.error("enable assertions and use valid bounded workload settings")
    if (args.cycles is not None and args.cycles < 1) or (args.run_seconds is not None and args.run_seconds < 1):
        parser.error("cycle and elapsed time limits must be positive")
    if args.cycles is None and args.run_seconds is None:
        args.cycles = 3
    os.environ["no_proxy"] = "127.0.0.1"
    fdb.api_version(740)
    if run(args) in {"artifact_cap", "filesystem_reserve"}:
        raise SystemExit(2)


if __name__ == "__main__":
    main()
