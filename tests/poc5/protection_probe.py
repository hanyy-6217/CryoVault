"""AT-017/037 protection-state PoC on committed directory-backed replica proofs."""

import argparse
from dataclasses import dataclass
from hashlib import sha256
from itertools import combinations
from pathlib import Path
import tempfile

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import Probe, commit, expect_conflict, local_cluster
from tests.poc5.replica_probe import Drive, Replica
from tests.poc_s3.s3_flow import save_exclusive

DATA = (b"preserved source bytes" * 32, b"last segment" * 32)
DIGEST = sha256(b"".join(DATA)).digest()
SEGMENTS = [sha256(segment).digest() for segment in DATA]
HEALTHY = b"HEALTHY"
OFFLINE = b"OFFLINE"
CORRUPT = b"CORRUPT"
UNKNOWN = b"UNKNOWN"
STAGED = b"STAGED"
ARCHIVED = b"ARCHIVED"
PENDING = b"PENDING"
PROTECTED = b"PROTECTED"
DEGRADED = b"DEGRADED"


class Rejected(Exception):
    pass


@dataclass(frozen=True)
class Copy:
    slot: int
    epoch: int
    media: bytes
    generation: int
    site: bytes
    proof: bytes

    def fields(self):
        return (self.slot, self.epoch, self.media, self.generation, self.site, self.proof)

    def seal_key(self):
        return tuples.pack(("poc5-simulated-seal", self.proof))


class Protection(Probe):
    def configure(self, copies, *, count_offline=False):
        assert copies in (1, 2)
        tr = self.transaction()
        policy = self.key("policy")
        requested = tuples.pack((copies, count_offline))
        current = tr[policy].value
        if current is not None:
            if current != requested:
                raise Rejected("test policy is fixed for the protection run")
            return
        tr[policy] = requested
        tr[self.key("state")] = tuples.pack((STAGED, PENDING, False))
        commit(tr)

    def current(self):
        return tuples.unpack(self.db[self.key("state")])

    def rows(self, tr):
        scope = tuples.range(self.prefix + ("copy",))
        return [tuples.unpack(row.value) for row in tr.get_range(scope.start, scope.stop)]

    def evaluate(self, tr):
        required, count_offline = tuples.unpack(tr[self.key("policy")].value)
        rows = self.rows(tr)
        allowed = (HEALTHY, OFFLINE) if count_offline else (HEALTHY,)
        good = [row for row in rows if row[-1] in allowed]
        # A physical generation and site must both be distinct between copies.
        full = (bool(good) if required == 1 else
                any(a[2:4] != b[2:4] and a[4] != b[4] for a, b in combinations(good, 2)))
        old = tuples.unpack(tr[self.key("state")].value)
        ever_protected = old[2] or full
        protection = PROTECTED if full else DEGRADED if ever_protected else PENDING
        new = (ARCHIVED if rows else STAGED, protection, ever_protected)
        if new != old:
            encoded = tuples.pack(new)
            tr[self.key("state")] = encoded
            key = tuples.pack_with_versionstamp(self.prefix + ("transition", tuples.Versionstamp.incomplete()))
            tr.set_versionstamped_key(key, encoded)

    def prepare_copy(self, copy):
        tr = self.transaction()
        return tr if self.install_copy(tr, copy) else None

    def install_copy(self, tr, copy):
        fields = copy.fields()
        position = self.key("copy", copy.slot)
        existing = tr[position].value
        if existing:
            previous = tuples.unpack(existing)
            if previous[:-1] == fields:
                return False  # A duplicate must not revive an unhealthy slot.
            if previous[1] >= copy.epoch:
                raise Rejected("stale or changed copy identity")
        if tr[copy.proof].value != DIGEST or tr[copy.seal_key()].value != tuples.pack(fields):
            raise Rejected("no complete simulated replica receipt")
        if any(row[0] != copy.slot and row[2:4] == (copy.media, copy.generation)
               for row in self.rows(tr)):
            raise Rejected("physical media generation already bound to another slot")
        tr[position] = tuples.pack(fields + (HEALTHY,))
        self.evaluate(tr)
        return True

    def prepare_health(self, copy, status):
        tr = self.transaction()
        position = self.key("copy", copy.slot)
        existing = tr[position].value
        if not existing or tuples.unpack(existing)[:-1] != copy.fields():
            raise Rejected("health update for stale copy")
        assert status in (HEALTHY, OFFLINE, CORRUPT, UNKNOWN)
        tr[position] = tuples.pack(copy.fields() + (status,))
        self.evaluate(tr)
        return tr

    def transitions(self):
        scope = tuples.range(self.prefix + ("transition",))
        return [tuples.unpack(row.value) for row in self.db.get_range(scope.start, scope.stop)]


def replica_case(db, root, name):
    slot_dir = root / name
    for folder in ("source", "destination", "staging"):
        (slot_dir / folder).mkdir(parents=True)
    for i, data in enumerate(DATA):
        save_exclusive(slot_dir / "source" / f"segment-{i:02d}", data, durable=True)
    probe = Probe(db, name)
    return Replica(probe, slot_dir, Drive(slot_dir), SEGMENTS)


def finish_replica(replica):
    for i in range(len(DATA)):
        replica.transfer(i)
    destination = replica.root / "destination"
    assert tuple((destination / f"segment-{i:02d}").read_bytes() for i in range(len(DATA))) == DATA
    assert replica.publish(DIGEST)
    return replica.probe.key("replica")


def seal_copy(replica, slot, epoch, media, generation, site):
    copy = Copy(slot, epoch, media, generation, site, finish_replica(replica))
    tr = replica.probe.transaction()
    assert tr[copy.proof].value == DIGEST and tr[copy.seal_key()].value is None
    tr[copy.seal_key()] = tuples.pack(copy.fields())
    commit(tr)
    return copy


def rejected(thunk):
    try:
        thunk()
    except Rejected:
        return
    raise AssertionError("expected protection mutation to be rejected")


def exercise(db, root):
    policy = Protection(db, "replica-protection")
    policy.configure(2)
    fast_replica = replica_case(db, root, "fast")
    slow_replica = replica_case(db, root, "slow")
    assert policy.current() == (STAGED, PENDING, False)

    slow_replica.transfer(0)
    try:
        slow_replica.transfer(1, "before-metadata")
    except InterruptedError:
        pass
    else:
        raise AssertionError("slow-copy interruption did not occur")
    rejected(lambda: policy.prepare_copy(Copy(1, 1, b"tape-b", 7, b"east", slow_replica.probe.key("replica"))))
    fast = seal_copy(fast_replica, 0, 1, b"tape-a", 7, b"east")
    commit(policy.prepare_copy(fast))
    assert policy.current() == (ARCHIVED, PENDING, False)
    assert not slow_replica.publish(DIGEST)
    assert (slow_replica.root / "staging" / "segment-01").read_bytes() == DATA[1]
    assert (slow_replica.root / "source" / "segment-01").read_bytes() == DATA[1]
    commit(policy.prepare_health(fast, UNKNOWN))
    assert policy.current() == (ARCHIVED, PENDING, False)
    commit(policy.prepare_health(fast, HEALTHY))

    # Resume the slow replica at the committed segment boundary. A second
    # complete copy in the same site still cannot satisfy two-site policy.
    slow = seal_copy(slow_replica, 1, 1, b"tape-b", 7, b"east")
    commit(policy.prepare_copy(slow))
    assert policy.current() == (ARCHIVED, PENDING, False)
    rejected(lambda: policy.prepare_copy(Copy(2, 1, b"tape-c", 7, b"west", fast.proof)))
    duplicate_media = seal_copy(replica_case(db, root, "duplicate-media"), 2, 1, b"tape-a", 7, b"east")
    rejected(lambda: policy.prepare_copy(duplicate_media))
    assert policy.prepare_copy(slow) is None

    west = seal_copy(replica_case(db, root, "west"), 2, 1, b"tape-c", 7, b"west")
    commit(policy.prepare_copy(west))
    assert policy.current() == (ARCHIVED, PROTECTED, True)
    restarted = Protection(db, "replica-protection")
    restarted.configure(2)
    assert restarted.current() == (ARCHIVED, PROTECTED, True)

    commit(restarted.prepare_health(west, OFFLINE))
    restarted.configure(2)
    assert restarted.current() == (ARCHIVED, DEGRADED, True)
    assert restarted.prepare_copy(west) is None
    assert restarted.current() == (ARCHIVED, DEGRADED, True)
    commit(restarted.prepare_health(west, CORRUPT))
    assert restarted.current() == (ARCHIVED, DEGRADED, True)

    stale_health = restarted.prepare_health(west, UNKNOWN)
    repaired = seal_copy(replica_case(db, root, "repaired-west"), 2, 2, b"tape-d", 7, b"west")
    commit(restarted.prepare_copy(repaired))
    expect_conflict(stale_health)
    rejected(lambda: restarted.prepare_health(west, CORRUPT))
    rejected(lambda: restarted.prepare_copy(west))
    assert restarted.current() == (ARCHIVED, PROTECTED, True)
    assert restarted.transitions() == [(ARCHIVED, PENDING, False), (ARCHIVED, PROTECTED, True),
                                       (ARCHIVED, DEGRADED, True), (ARCHIVED, PROTECTED, True)]

    single = Protection(db, "one-copy-protection")
    single.configure(1, count_offline=True)
    commit(single.prepare_copy(fast))
    assert single.current() == (ARCHIVED, PROTECTED, True)
    commit(single.prepare_health(fast, OFFLINE))
    assert single.current() == (ARCHIVED, PROTECTED, True)
    assert single.transitions() == [(ARCHIVED, PROTECTED, True)]
    print("POC-5 AT-017/037: interrupted slow source preserved; fast ARCHIVED/PENDING independently; "
          "shared site and duplicate physical generation denied protection; persisted PROTECTED -> "
          "DEGRADED -> PROTECTED, stale health conflicted; policy-specific offline result verified")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    fdb.api_version(740)
    with tempfile.TemporaryDirectory(prefix="cryovault-replica-protection-") as work:
        with local_cluster(args.release.resolve()) as db:
            exercise(db, Path(work))


if __name__ == "__main__":
    main()
