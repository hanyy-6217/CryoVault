"""AT-038 isolated cross-host spool readback with native FDB checkpoints."""

import argparse
from contextlib import closing
import json
from functools import partial
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import commit, local_cluster
from tests.poc_dataplane import mtls_resume_ssh, tcp_restart
from tests.poc_dataplane.fdb_checkpoint import Authority, LOST, apply_without_reply, fail_read, read_spool_proof
from tests.poc_dataplane.stream import Spool

SNAPSHOT = """
from contextlib import closing
from pathlib import Path
import sqlite3
import sys
import tempfile

with closing(sqlite3.connect('file:spool.db?mode=ro', uri=True)) as source:
    pages = source.execute('PRAGMA page_count').fetchone()[0]
    size = source.execute('PRAGMA page_size').fetchone()[0]
    if not 0 < pages * size <= 1024 * 1024:
        raise ValueError('unexpected fixture spool size')
    with tempfile.TemporaryDirectory(prefix='cv-mtls-snapshot-', dir='.') as work:
        path = Path(work) / 'snapshot.db'
        with closing(sqlite3.connect(path)) as snapshot:
            source.backup(snapshot)
        if path.stat().st_size > 1024 * 1024:
            raise ValueError('unexpected fixture snapshot size')
        sys.stdout.buffer.write(path.read_bytes())
"""


def child(cluster, path, stage):
    _, frames, _, _ = tcp_restart.fixture()
    with closing(Spool(path, tcp_restart.IDENTITY)) as spool:
        proof = read_spool_proof(spool, frames[1])
    apply_without_reply(cluster, proof, stage)


def inspect(host, work, db, cluster, boundaries, remote, stage):
    path = work / f"{stage}.db"
    command = f"cd {shlex.quote(remote)} && python3.11 -c {shlex.quote(SNAPSHOT)}"
    path.write_bytes(mtls_resume_ssh.ssh_output(host, command))
    identity = tcp_restart.IDENTITY
    _, frames, prefix, final = tcp_restart.fixture()
    first, second, third = frames
    authority = Authority(db)
    with closing(Spool(path, identity)) as spool:
        if stage == "interrupted":
            assert spool.checkpoint() == tuple(prefix["checkpoint"])
            assert spool.digest().hex() == prefix["sha256"]
            assert authority.current_boundary(identity) == (0, 0)
            fail_read(lambda: read_spool_proof(spool, second), "no durable spool evidence for frame")
            commit(authority.prepare(read_spool_proof(spool, first)))
            boundaries["after_receiver_terminated"] = authority.current_boundary(identity)
            assert boundaries["after_receiver_terminated"] == tuple(prefix["checkpoint"])
            read = authority.transaction()
            assert read[authority.receipt(identity, 1)].value is None
            return

        assert spool.checkpoint() == tuple(final["checkpoint"])
        assert spool.digest().hex() == final["sha256"]
        assert authority.current_boundary(identity) == tuple(prefix["checkpoint"])
        middle = read_spool_proof(spool, second)
        expected = tuples.pack((middle.offset, middle.size, middle.digest))
        receipt = authority.receipt(identity, 1)
        for fault, boundary, value in (
            ("before-commit", (1, second.offset), None),
            ("after-commit", (2, third.offset), expected),
        ):
            result = subprocess.run(
                [sys.executable, "-m", __spec__.name, "child", str(cluster), str(path), fault],
                capture_output=True, timeout=15,
            )
            assert result.returncode == LOST and not result.stdout, result.stderr.decode(errors="replace")
            boundaries[fault] = authority.current_boundary(identity)
            assert boundaries[fault] == boundary and db[receipt] == value
        assert authority.prepare(middle) is None
        tail = read_spool_proof(spool, third)
        commit(authority.prepare(tail))
        boundaries["resumed"] = authority.current_boundary(identity)
        assert boundaries["resumed"] == tuple(final["checkpoint"])
        replacement = (*identity[:3], identity[3] + 1, *identity[4:])
        commit(authority.prepare_selection(identity, replacement))
        fail_read(lambda: authority.prepare(tail), "stale attempt, epoch or volume")
        assert authority.current_boundary(replacement) == (0, 0)
        assert authority.current_boundary(identity) == tuple(final["checkpoint"])


def main():
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("mode", choices=("run", "child"))
    args.add_argument("target", help="SSH target in run mode")
    args.add_argument("directory")
    args.add_argument("release", help="FDB release directory in run mode")
    mode = args.parse_args()
    if not __debug__:
        args.error("assertions are required")
    fdb.api_version(740)
    if mode.mode == "child":
        if mode.release not in ("before-commit", "after-commit"):
            args.error("unknown child fault")
        child(Path(mode.target), Path(mode.directory), mode.release)
    boundaries = {}
    with tempfile.TemporaryDirectory(prefix="cv-mtls-fdb-") as work:
        with local_cluster(Path(mode.release).resolve(), with_process=True, storage_engine="ssd") as (db, server):
            cluster = Path(server.args[server.args.index("-C") + 1])
            commit(Authority(db).prepare_selection(None, tcp_restart.IDENTITY))
            evidence = mtls_resume_ssh.run(
                mode.target, mode.directory, inspect_spool=partial(inspect, mode.target, Path(work), db, cluster, boundaries),
            )
    print(json.dumps({**evidence, "native_fdb_checkpoints": boundaries,
                      "snapshot_path": "read-only SSH SQLite backup",
                      "old_owner_rejected": True}, sort_keys=True))


if __name__ == "__main__":
    main()
