"""Export and restore a disposable recovery fixture on independent hosts."""

import argparse
from pathlib import Path
import hashlib
import json
import os
import re
import shutil
import socket
import stat
import struct
import tempfile
import time

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import Probe, commit, local_cluster
from tests.poc_recovery.backup_replay_probe import (
    END, LOST_TAIL, MEDIA_NAMES, OFFLINE_BYTES, RUN, SOURCE_LOST, SourceCommit, TimeBracket,
    capture_post_backup_events, capture_source_backup, persist, prepare_source, print_time_rpo,
    record_lost_tail, replay, verify_lost_tail, verify_source_offline,
)
from tests.poc_recovery.backup_restore_probe import agent, backup_tools, isolated_config, keyspace_digest, run_cli, snapshot
from tests.poc_recovery.disaster_probe import READONLY, prepare_unlock, update_evidence
from tests.poc_recovery.reconciliation_report import report_key
from tests.poc_recovery.replay_probe import Batch, Event


def package_digest(root):
    if root.is_symlink() or not root.is_dir():
        raise ValueError("expected a recovery package directory")
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        mode = path.lstat().st_mode
        if stat.S_ISDIR(mode):
            continue
        if not stat.S_ISREG(mode):
            raise ValueError(f"unexpected recovery package entry: {path}")
        with path.open("rb") as stream:
            member = hashlib.file_digest(stream, "sha256").digest()
        digest.update(tuples.pack((path.relative_to(root).as_posix(), member)))
    return digest.hexdigest()


def receipt_path(package):
    return package.with_name(package.name + ".received")


def receipt_bytes(package, expected):
    return tuples.pack((socket.gethostname(), str(package), expected))


def target_boot_id():
    return Path("/proc/sys/kernel/random/boot_id").read_text(encoding="ascii").strip()


def target_clock_ns():
    return time.clock_gettime_ns(time.CLOCK_BOOTTIME)


def check_receipt(package, expected):
    path = receipt_path(package)
    body = receipt_bytes(package, expected)
    if path.is_symlink() or not path.is_file():
        raise ValueError("missing durable receipt for the received recovery package")
    with path.open("rb") as stream:
        payload = stream.read(len(body) + 129)
    if payload == body:
        return None
    if payload.startswith(body) and len(payload) <= len(body) + 128:
        try:
            boot, receive_started_ns = tuples.unpack(payload[len(body):])
        except (ValueError, IndexError, struct.error):
            pass
        else:
            if (isinstance(boot, str) and re.fullmatch(r"[0-9a-f-]{36}", boot)
                    and type(receive_started_ns) is int and receive_started_ns > 0):
                return boot, receive_started_ns
    raise ValueError("durable receipt does not match this recovery package")


def target_receive_interval(receipt_clock, restore_started_ns, scoped_read_verified_ns):
    if receipt_clock is None:
        return "legacy_receipt", None
    boot, receive_started_ns = receipt_clock
    if boot != target_boot_id():
        return "boot_changed", None
    if not receive_started_ns <= restore_started_ns <= scoped_read_verified_ns:
        return "invalid_clock_order", None
    return "measured", (scoped_read_verified_ns - receive_started_ns) / 1e6


def sync_directory(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def receive_package(package, expected):
    started = time.monotonic_ns()
    receive_clock = (target_boot_id(), target_clock_ns())
    if package_digest(package) != expected:
        raise ValueError("recovery package does not match the pinned source digest")

    directories = [package]
    for path in sorted(package.rglob("*")):
        mode = path.lstat().st_mode
        if stat.S_ISDIR(mode):
            directories.append(path)
        elif stat.S_ISREG(mode):
            with path.open("rb") as stream:
                os.fsync(stream.fileno())
        else:
            raise ValueError(f"unexpected recovery package entry: {path}")
    for directory in reversed(directories):
        sync_directory(directory)
    sync_directory(package.parent)
    if package_digest(package) != expected:
        raise ValueError("recovery package changed during receipt verification")

    # Publish a fully synced receipt with no overwrite, including on replay.
    with tempfile.TemporaryDirectory(prefix=".cv-receive-", dir=package.parent) as directory:
        candidate = Path(directory) / "receipt"
        persist(candidate, receipt_bytes(package, expected) + tuples.pack(receive_clock))
        try:
            os.link(candidate, receipt_path(package))
        except FileExistsError:
            check_receipt(package, expected)
    sync_directory(package.parent)
    print(json.dumps({"target": socket.gethostname(), "received_sha256": expected,
                      "receive_verify_sync_ms": (time.monotonic_ns() - started) / 1e6},
                     sort_keys=True), flush=True)


def export_package(release, tools, package):
    backup_cli, _, agent_binary = tools
    package.mkdir(mode=0o700)
    with local_cluster(release, with_process=True, storage_engine="ssd") as (db, server):
        source = Probe(db, RUN)
        root, offsite, staging = prepare_source(source, package)
        config = isolated_config(server)
        with agent(agent_binary, config, package.with_name(package.name + "-source-agent.log")):
            backup, checkpoint, initial = capture_source_backup(source, backup_cli, config, root)
            versions, batches, pages, observed = capture_post_backup_events(source, checkpoint, offsite, staging)
            _, final = snapshot(db)
            _, scope_digest, deletion = record_lost_tail(source, package, checkpoint, versions[-1])
        assert (staging / "only-local").is_file()
        staging.rename(package.with_name(package.name + "-source-only-staging"))
        requested = time.monotonic_ns()
        server.terminate()
        server.wait(timeout=10)
        cut = TimeBracket(requested, time.monotonic_ns())
        verify_source_offline(source)

    events = tuple((batch.predecessor, batch.end, batch.events[0].operation, batch.events[0].version,
                    batch.events[0].page_digest, batch.events_digest) for batch in batches)
    clocks = tuple((item.sequence, item.version, item.clock.start_ns, item.clock.end_ns)
                   for item in (*observed, deletion))
    metadata = tuples.pack((socket.gethostname(), backup.relative_to(package).as_posix(), checkpoint,
                            keyspace_digest(initial), events, tuple(pages.items()), tuple(final.items()),
                            scope_digest, clocks, (cut.start_ns, cut.end_ns)))
    persist(package / "replay", metadata)
    print(json.dumps({"source": socket.gethostname(), "checkpoint": checkpoint, "source_offline_verified": True,
                      "package_sha256": package_digest(package)}, sort_keys=True), flush=True)


def restore_package(release, tools, package, expected, work):
    _, restore_cli, agent_binary = tools
    recovery_start_ns = time.monotonic_ns()
    target_restore_start_ns = target_clock_ns()
    if package_digest(package) != expected:
        raise ValueError("recovery package does not match the pinned source digest")
    receipt_clock = check_receipt(package, expected)
    staged = work / "received"
    shutil.copytree(package, staged, symlinks=True)
    if package_digest(staged) != expected:
        raise ValueError("private recovery copy does not match the pinned source digest")
    with (staged / "replay").open("rb") as stream:
        metadata = stream.read((1 << 20) + 1)
    if len(metadata) > 1 << 20:
        raise ValueError("recovery metadata exceeds the probe limit")
    origin, backup, checkpoint, checkpoint_digest, events, pages, final, scope_digest, clocks, cut = tuples.unpack(metadata)
    if not re.fullmatch(r"backup/backup-[a-zA-Z0-9_.:-]+", backup):
        raise ValueError("unexpected backup container path")
    assert not (staged / "source-staging").exists()
    batches = tuple(Batch(previous, end, (Event(end, operation, name, page),), fingerprint)
                    for previous, end, operation, name, page, fingerprint in events)
    observed = [SourceCommit(sequence, version, TimeBracket(start, finish)) for sequence, version, start, finish in clocks]
    offsite = staged / "offsite-media"
    with local_cluster(release, with_process=True, storage_engine="ssd") as (db, server):
        config = isolated_config(server)
        assert not snapshot(db)[1]
        started = time.monotonic_ns()
        with agent(agent_binary, config, work / "target-agent.log"):
            run_cli(restore_cli, "start", "--dest-cluster-file", str(config), "-r", (staged / backup).as_uri(),
                    "-v", str(checkpoint), "--user-data", "-w")
        _, restored = snapshot(db)
        assert keyspace_digest(restored) == checkpoint_digest
        restored_ns = time.monotonic_ns()
        target = Probe(db, RUN)
        gap, complete = replay(target, dict(final), checkpoint, batches, dict(pages), offsite)
        quarantine = target.transaction()
        quarantine[target.key("recovery-source-status")] = SOURCE_LOST
        quarantine[target.key("unresolved-source-suffix")] = tuples.pack((RUN, checkpoint, END, LOST_TAIL))
        commit(quarantine)
        unavailable = work / "offline.bundle"
        (offsite / MEDIA_NAMES[b"offline/2"]).rename(unavailable)
        verify_lost_tail(target, checkpoint, offsite, staged / "independent-scope", scope_digest, observed[-1].version)
        assert unavailable.read_bytes() == OFFLINE_BYTES
        scope = ("transfer-tenant", "approved-bucket", 1)
        update_evidence(target, {("business-write-scope",): tuples.pack(scope)})
        assert prepare_unlock(target) is None
        assert db[target.key("mode")] == READONLY
        assert db[report_key(target, "write-permit")] is None
        end_ns = time.monotonic_ns()
        target_read_verified_ns = target_clock_ns()
    target_clock_status, receive_to_read_ms = target_receive_interval(
        receipt_clock, target_restore_start_ns, target_read_verified_ns,
    )
    print_time_rpo(observed, TimeBracket(*cut), gap, complete)
    print(json.dumps({"source": origin, "target": socket.gethostname(), "checkpoint": checkpoint,
                      "restored_keys": len(restored), "checkpoint_sha256": checkpoint_digest,
                      "logical_watermark": complete.logical, "byte_watermark": complete.readable_bytes,
                      "pre_replay_restore_ms": (restored_ns - started) / 1e6,
                      "target_reconciliation_ms": (end_ns - restored_ns) / 1e6,
                      "target_scoped_read_recovery_ms": (end_ns - recovery_start_ns) / 1e6,
                      "target_receive_start_to_scoped_read_ms": receive_to_read_ms,
                      "target_receive_clock_status": target_clock_status,
                      "package_sha256": expected, "write_scope_alone_denied": True, "write_unlock": False}, sort_keys=True), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("export", "receive", "restore"))
    parser.add_argument("release", type=Path)
    parser.add_argument("client_root", type=Path)
    parser.add_argument("package", type=Path)
    parser.add_argument("--expected-sha256")
    args = parser.parse_args()
    if not __debug__:
        parser.error("the probe requires enabled assertions")
    if args.mode != "export" and not re.fullmatch(r"[0-9a-f]{64}", args.expected_sha256 or ""):
        parser.error("receive and restore require the source's independently pinned package SHA-256")
    release, package = args.release.resolve(), args.package.absolute()
    fdb.api_version(740)
    if args.mode == "receive":
        receive_package(package, args.expected_sha256)
        return
    tools = backup_tools(release, args.client_root.resolve())
    if args.mode == "export":
        export_package(release, tools, package)
    else:
        with tempfile.TemporaryDirectory(prefix="cryovault-backup-transfer-") as temporary:
            restore_package(release, tools, package, args.expected_sha256, Path(temporary))


if __name__ == "__main__":
    main()
