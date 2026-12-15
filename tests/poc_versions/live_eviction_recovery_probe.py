"""AT-050: recover a live-cache namespace removal after the worker exits."""

import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import tempfile

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import commit, local_cluster
from tests.poc_s3.acceptance import sdk
from tests.poc_s3.s3_flow import BUCKET, gateway, save_exclusive
from tests.poc_versions.live_eviction_probe import BODY, NAME, VERSION, Tiered, verify_versions
from tests.poc_versions.s3_version_probe import VersionHandler

EXIT_CODES = {"after-rename": 70, "after-sync": 71}


def worker(cluster_file, directory, phase):
    if (not re.fullmatch(r"cryovault:poc4@127\.0\.0\.1:\d+\n", cluster_file.read_text()) or
            not directory.is_dir() or directory.is_symlink() or directory.name != phase or
            not directory.parent.name.startswith("cryo-eviction-recovery-") or directory.parent.is_symlink() or
            directory.parent.stat().st_uid != os.geteuid() or directory.parent.stat().st_mode & 0o077):
        raise ValueError("expected a disposable cluster and matching private fixture directory")
    fdb.api_version(740)
    flow = Tiered(fdb.open(str(cluster_file)), directory, phase, reopen=True)
    kwargs = {phase.replace("-", "_"): lambda: os._exit(EXIT_CODES[phase])}
    flow.finish_eviction(**kwargs)
    raise AssertionError("worker did not reach the intended interruption point")


def state_pending(flow, ticket):
    tr = flow.transaction()
    assert tr[flow.stage_guard].value == b"EVICTING"
    assert tr[flow.stage_ref].value == b"LIVE"
    assert tr[flow.backend_ticket].value == ticket
    assert tr[flow.completion].value is None


def signed_history(flow):
    auth = ("live-eviction-recovery", secrets.token_hex(32))
    request = {"Bucket": BUCKET, "Key": NAME, "VersionId": VERSION}
    with gateway(flow, auth, VersionHandler) as endpoint, closing(sdk(endpoint, auth)) as client:
        assert client.head_object(**request)["VersionId"] == VERSION
        with client.get_object(**request)["Body"] as stream:
            assert stream.read() == BODY
        assert client.head_object(Bucket=BUCKET, Key=NAME)["VersionId"] == "2"


def recover(db, root, cluster_file, phase):
    directory = root / phase
    flow = Tiered(db, directory, phase)
    commit(flow.prepare_evict())
    ticket = db[flow.backend_ticket]
    original = flow.staged.stat()
    result = subprocess.run([sys.executable, "-m", "tests.poc_versions.live_eviction_recovery_probe",
                             str(cluster_file), "--phase", phase, "--directory", str(directory)], timeout=15)
    assert result.returncode == EXIT_CODES[phase], result.returncode

    resumed = Tiered(db, directory, phase, reopen=True)
    state_pending(resumed, ticket)
    quarantine = resumed.quarantine_path(ticket)
    assert not resumed.staged.exists() and quarantine.read_bytes() == BODY
    assert (quarantine.stat().st_dev, quarantine.stat().st_ino) == (original.st_dev, original.st_ino)
    signed_history(resumed)
    assert resumed.finish_eviction()
    verified = Tiered(db, directory, phase, reopen=True)
    assert not verified.finish_eviction()
    assert db[verified.completion] == ticket
    verify_versions(verified, hot=False)
    signed_history(verified)
    assert quarantine.read_bytes() == BODY and quarantine.stat().st_ino == original.st_ino
    return {"phase": phase, "child_exit": EXIT_CODES[phase], "receipt_recovered": True,
            "version_preserved": True, "quarantine_retained": True}


def reject_unproven(db, root):
    missing = Tiered(db, root / "missing", "missing")
    commit(missing.prepare_evict())
    ticket = db[missing.backend_ticket]
    hidden = missing.staged.with_name("unconfirmed-original")
    missing.staged.rename(hidden)
    assert not missing.finish_eviction()
    state_pending(missing, ticket)
    assert hidden.read_bytes() == BODY

    replaced = Tiered(db, root / "replacement", "replacement")
    commit(replaced.prepare_evict())
    ticket = db[replaced.backend_ticket]
    old = replaced.quarantine_path(ticket)
    replaced.staged.rename(old)
    save_exclusive(replaced.staged, BODY, durable=True)
    replacement = replaced.staged.stat()
    assert old.stat().st_ino != replacement.st_ino
    assert not replaced.finish_eviction()
    state_pending(replaced, ticket)
    db[replaced.generation] = tuples.pack((2,))
    assert not replaced.finish_eviction()
    state_pending(replaced, ticket)
    assert replaced.staged.stat().st_ino == replacement.st_ino and replaced.staged.read_bytes() == BODY
    assert old.read_bytes() == BODY
    return {"missing_backend_evidence_blocked": True, "same_digest_replacement_preserved": True,
            "stale_generation_blocked": True}


def reject_rebound_directory(db, root):
    before = Tiered(db, root / "rebound-before", "rebound-before")
    commit(before.prepare_evict())
    ticket = db[before.backend_ticket]
    original = before.staged.stat()
    old_directory = before.staged.parent.with_name("detached-staging")
    before.staged.parent.rename(old_directory)
    before.staged.parent.mkdir()
    (old_directory / before.staged.name).rename(before.staged)
    assert before.staged.stat().st_ino == original.st_ino
    assert not before.finish_eviction()
    state_pending(before, ticket)
    assert before.staged.read_bytes() == BODY and not before.quarantine_path(ticket).exists()
    signed_history(before)

    after = Tiered(db, root / "rebound-after", "rebound-after")
    commit(after.prepare_evict())
    ticket = db[after.backend_ticket]
    original = after.staged.stat()
    old_directory = after.staged.parent.with_name("detached-staging")

    def replace_directory():
        after.staged.parent.rename(old_directory)
        after.staged.parent.mkdir()
        save_exclusive(after.staged, BODY, durable=True)

    assert not after.finish_eviction(after_sync=replace_directory)
    state_pending(after, ticket)
    assert after.staged.read_bytes() == BODY and after.staged.stat().st_ino != original.st_ino
    kept = old_directory / after.quarantine_path(ticket).name
    assert kept.read_bytes() == BODY and kept.stat().st_ino == original.st_ino
    signed_history(after)
    assert not after.finish_eviction()
    state_pending(after, ticket)
    after.staged.parent.rename(after.staged.parent.with_name("replacement-staging"))
    old_directory.rename(after.staged.parent)
    assert after.finish_eviction()
    assert db[after.completion] == ticket
    assert not after.finish_eviction()
    verify_versions(after, hot=False)
    signed_history(after)
    assert after.quarantine_path(ticket).stat().st_ino == original.st_ino
    return {"rebound_directory_blocked_with_original_file": True,
            "rebound_after_sync_left_receipt_pending": True,
            "original_directory_reconciled_once": True, "signed_history_remained_readable": True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    parser.add_argument("--phase", choices=EXIT_CODES, help=argparse.SUPPRESS)
    parser.add_argument("--directory", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if not __debug__ or (args.phase is None) != (args.directory is None):
        parser.error("expected enabled assertions and a paired phase/directory for the private worker")
    if args.phase:
        worker(args.release, args.directory, args.phase)
        return
    fdb.api_version(740)
    with tempfile.TemporaryDirectory(prefix="cryo-eviction-recovery-") as work:
        with local_cluster(args.release.resolve(), with_process=True) as (db, server):
            cluster_file = Path(server.args[server.args.index("-C") + 1])
            for phase in EXIT_CODES:
                print(json.dumps(recover(db, Path(work), cluster_file, phase), sort_keys=True), flush=True)
            print(json.dumps(reject_unproven(db, Path(work)), sort_keys=True), flush=True)
            print(json.dumps(reject_rebound_directory(db, Path(work)), sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
