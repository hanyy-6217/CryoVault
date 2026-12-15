"""AT-038 data-plane checkpoint with a native authority and local spool."""

import argparse
from dataclasses import dataclass, replace
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import Probe, commit, expect_conflict, local_cluster
from tests.poc_dataplane.stream import Ack, Frame, MAX_FRAME, Rejected, Spool

IDENTITY = (1, 7, 2, 3, 8, 9)
NEXT = (1, 8, 2, 4, 9, 10)
CONTENDER = (1, 9, 2, 5, 10, 11)
LOST = 79
PIECES = (b"confirmed first frame" * 21, b"locally durable before checkpoint" * 13, b"suffix" * 37)


def fixture_frame(index, identity=IDENTITY):
    payload = PIECES[index]
    return Frame(identity, index, sum(map(len, PIECES[:index])), payload, sha256(payload).digest())


@dataclass(frozen=True)
class SpoolProof:
    identity: tuple
    sequence: int
    offset: int
    size: int
    digest: bytes


def read_spool_proof(spool, frame):
    # Read back bytes and progress from one local snapshot before starting any
    # FDB transaction. The caller owns the dedicated spool through recovery.
    frame.validate(spool.identity)
    with spool.db:
        spool.db.execute("BEGIN")
        row = spool.db.execute(
            """SELECT offset,
                      CASE WHEN typeof(payload)='blob' AND length(payload) BETWEEN 1 AND ? THEN payload END,
                      CASE WHEN typeof(digest)='blob' AND length(digest)=32 THEN digest END
               FROM segments WHERE seq=?""", (MAX_FRAME, frame.seq)).fetchone()
        wanted = frame.offset, frame.payload, frame.digest
        next_seq, next_offset = spool.checkpoint()
        if row != wanted or next_seq <= frame.seq or next_offset < frame.offset + len(frame.payload):
            raise Rejected("no durable spool evidence for frame")
        # Reopening the spool independently validates its full prefix. Steady
        # state verifies one bounded frame against the same snapshot as progress.
    return SpoolProof(frame.identity, frame.seq, frame.offset, len(frame.payload), frame.digest)


class Authority(Probe):
    def __init__(self, db):
        super().__init__(db, "replication-checkpoint")

    def current_identity(self):
        tr = self.transaction()
        value = tr[self.key("active")].value
        return None if value is None else tuples.unpack(value)

    def prepare_selection(self, expected, desired):
        tr = self.transaction()
        active = self.key("active")
        current = tr[active].value
        if current != (None if expected is None else tuples.pack(expected)):
            raise Rejected("selection no longer matches active binding")
        if expected is not None:
            stream, attempt, copy, owner, stop, generation = expected
            new_stream, new_attempt, new_copy, new_owner, new_stop, new_generation = desired
            if (stream, copy) != (new_stream, new_copy):
                raise Rejected("selection changes the stream or copy")
            # This disposable fixture uses numeric attempts and fences. Each
            # component must be monotonic so raising one cannot hide a rollback.
            old_fences = (attempt, owner, stop, generation)
            new_fences = (new_attempt, new_owner, new_stop, new_generation)
            if new_fences == old_fences or any(new < old for new, old in zip(new_fences, old_fences, strict=True)):
                raise Rejected("selection must advance without regressing a fence")
        tr[active] = tuples.pack(desired)
        return tr

    def receipt(self, identity, seq):
        return self.key("receipt", *identity, seq)

    def boundary(self, identity):
        return self.key("checkpoint", *identity)

    def current_boundary(self, identity):
        tr = self.transaction()
        return self.read_boundary(tr, identity)

    def read_boundary(self, tr, identity):
        progress = tr[self.boundary(identity)].value
        return (0, 0) if progress is None else tuples.unpack(progress)

    def prepare(self, proof):
        tr = self.transaction()
        if tr[self.key("active")].value != tuples.pack(proof.identity):
            raise Rejected("stale attempt, epoch or volume")
        key = self.receipt(proof.identity, proof.sequence)
        evidence = tuples.pack((proof.offset, proof.size, proof.digest))
        previous = tr[key].value
        seq, offset = self.read_boundary(tr, proof.identity)
        if previous is not None:
            if previous != evidence or seq <= proof.sequence or offset < proof.offset + proof.size:
                raise Rejected("checkpoint receipt or durable boundary changed")
            return None
        if (seq, offset) != (proof.sequence, proof.offset):
            raise Rejected("frame is not at the authoritative checkpoint")
        tr[key] = evidence
        tr[self.boundary(proof.identity)] = tuples.pack((seq + 1, offset + proof.size))
        return tr


def apply_without_reply(cluster, proof, stage):
    if not re.fullmatch(r"cryovault:poc4@127\.0\.0\.1:[0-9]+\n", cluster.read_text()):
        raise ValueError("expected disposable loopback FDB")
    authority = Authority(fdb.open(str(cluster)))
    pending = authority.prepare(proof)
    assert pending is not None
    if stage == "after-commit":
        commit(pending)
    os._exit(LOST)


def checkpoint_without_reply(cluster, path, stage):
    spool = Spool(path, IDENTITY)
    try:
        proof = read_spool_proof(spool, fixture_frame(1))
    finally:
        spool.close()
    apply_without_reply(cluster, proof, stage)


def fail_read(action, reason):
    try:
        action()
    except Rejected as error:
        assert str(error) == reason
    else:
        raise AssertionError("checkpoint action unexpectedly succeeded")


def exercise(db, cluster, work):
    authority = Authority(db)
    commit(authority.prepare_selection(None, IDENTITY))
    assert authority.current_identity() == IDENTITY
    fail_read(lambda: authority.prepare_selection(None, IDENTITY), "selection no longer matches active binding")
    path = work / "spool.sqlite3"
    source = work / "source.bin"
    expected = b"".join(PIECES)
    source.write_bytes(expected)
    first, middle, last = [fixture_frame(index) for index in range(3)]
    spool = Spool(path, IDENTITY)
    try:
        fail_read(lambda: read_spool_proof(spool, first), "no durable spool evidence for frame")
        assert authority.current_boundary(IDENTITY) == (0, 0)
        assert spool.store(first) == Ack("SPOOL_DURABLE", 0, len(first.payload))
        assert spool.store(middle) == Ack("SPOOL_DURABLE", 1, last.offset)
        fail_read(lambda: authority.prepare(read_spool_proof(spool, middle)),
                  "frame is not at the authoritative checkpoint")
        assert authority.current_boundary(IDENTITY) == (0, 0)
        commit(authority.prepare(read_spool_proof(spool, first)))
    finally:
        spool.close()

    for stage, expected_boundary in (("before-commit", (1, middle.offset)), ("after-commit", (2, last.offset))):
        child = subprocess.run([sys.executable, "-m", __spec__.name, "--child-stage", stage,
                                str(cluster), str(path)], capture_output=True, timeout=15)
        assert child.returncode == LOST and not child.stdout, child.stderr.decode(errors="replace")
        assert authority.current_boundary(IDENTITY) == expected_boundary
        expected_receipt = tuples.pack((middle.offset, len(middle.payload), middle.digest))
        assert db[authority.receipt(IDENTITY, 1)] == (expected_receipt if stage == "after-commit" else None)

    spool = Spool(path, IDENTITY)
    try:
        assert spool.store(middle) == Ack("SPOOL_DURABLE", 1, last.offset)
        middle_proof = read_spool_proof(spool, middle)
        assert authority.prepare(middle_proof) is None
        invalid = replace(middle_proof, digest=sha256(b"wrong payload").digest())
        fail_read(lambda: authority.prepare(invalid), "checkpoint receipt or durable boundary changed")
        assert source.read_bytes() == expected
        assert spool.store(last) == Ack("SPOOL_DURABLE", 2, len(expected))
        with spool.db:
            spool.db.execute("UPDATE segments SET payload=? WHERE seq=?", (b"x" * len(last.payload), last.seq))
        fail_read(lambda: read_spool_proof(spool, last), "no durable spool evidence for frame")
        assert authority.current_boundary(IDENTITY) == (2, last.offset)
        with spool.db:
            spool.db.execute("UPDATE segments SET payload=? WHERE seq=?", (last.payload, last.seq))
        suffix = read_spool_proof(spool, last)
        delayed = authority.prepare(suffix)
        competing = authority.prepare_selection(IDENTITY, CONTENDER)
        commit(authority.prepare_selection(IDENTITY, NEXT))
        expect_conflict(delayed)
        expect_conflict(competing)
        assert authority.current_identity() == NEXT
        fail_read(lambda: authority.prepare_selection(IDENTITY, CONTENDER), "selection no longer matches active binding")
        fail_read(lambda: authority.prepare_selection(NEXT, IDENTITY), "selection must advance without regressing a fence")
        for field in (1, 3, 4, 5):
            older = list(CONTENDER)
            older[field] = IDENTITY[field]
            fail_read(lambda: authority.prepare_selection(NEXT, tuple(older)),
                      "selection must advance without regressing a fence")
        for field in (0, 2):
            foreign = list(CONTENDER)
            foreign[field] += 1
            fail_read(lambda: authority.prepare_selection(NEXT, tuple(foreign)), "selection changes the stream or copy")
        fail_read(lambda: authority.prepare(suffix), "stale attempt, epoch or volume")
        assert authority.current_identity() == NEXT
        assert authority.current_boundary(IDENTITY) == (2, last.offset)
        assert db[authority.receipt(IDENTITY, 2)] is None
        assert authority.current_boundary(CONTENDER) == authority.current_boundary(NEXT) == (0, 0)
        assert spool.digest() == sha256(expected).digest() and source.read_bytes() == expected

        successor = Spool(work / "next.sqlite3", NEXT)
        try:
            frame = fixture_frame(0, NEXT)
            successor.store(frame)
            commit(authority.prepare(read_spool_proof(successor, frame)))
            assert authority.current_boundary(NEXT) == (1, len(frame.payload))
            assert authority.current_boundary(IDENTITY) == (2, last.offset)
            assert successor.digest() == sha256(PIECES[0]).digest()
        finally:
            successor.close()
    finally:
        spool.close()
    print(f"AT-038 FDB checkpoint: local bytes {len(expected)}, FDB fenced at {last.offset}; "
          "lost pre/post-commit replies reconciled, exact replay idempotent, stale attempt returned native 1020; source retained")
    print(json.dumps({
        "active_binding": authority.current_identity(),
        "old_boundary": authority.current_boundary(IDENTITY),
        "active_boundary": authority.current_boundary(NEXT),
        "competing_boundary": authority.current_boundary(CONTENDER),
        "native_conflict_checks": ["prepared_old_checkpoint", "competing_selection"],
        "rejected_rollback_dimensions": ["attempt", "owner_epoch", "stop_epoch", "volume_generation"],
        "rejected_foreign_dimensions": ["stream", "copy"],
        "source_retained": source.read_bytes() == expected,
    }, sort_keys=True))


def main():
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("release", type=Path)
    args.add_argument("spool", nargs="?", type=Path, help=argparse.SUPPRESS)
    args.add_argument("--child-stage", choices=("before-commit", "after-commit"), help=argparse.SUPPRESS)
    mode = args.parse_args()
    if not __debug__:
        args.error("assertions are required")
    fdb.api_version(740)
    if mode.child_stage:
        if mode.spool is None:
            args.error("child stage requires the existing spool")
        checkpoint_without_reply(mode.release, mode.spool, mode.child_stage)
    if mode.spool:
        args.error("unexpected spool argument")
    with tempfile.TemporaryDirectory(prefix="cryovault-stream-checkpoint-") as work:
        with local_cluster(mode.release.resolve(), with_process=True, storage_engine="ssd") as (db, server):
            path = Path(server.args[server.args.index("-C") + 1])
            exercise(db, path, Path(work))


if __name__ == "__main__":
    main()
