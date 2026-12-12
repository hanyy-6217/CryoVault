"""AT-019 repair publication and placement retirement on disposable FDB and files."""

import argparse
from dataclasses import dataclass, replace
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import CONFLICT, Probe, commit, expect_conflict, local_cluster
from tests.poc5.protection_probe import (
    ARCHIVED, CORRUPT, DEGRADED, DIGEST, HEALTHY, OFFLINE, PENDING, PROTECTED, SEGMENTS,
    Copy, Protection, Rejected, rejected, replica_case, seal_copy,
)
from tests.poc5.replica_probe import Drive, Replica
from tests.poc_s3.s3_flow import save_exclusive

UNKNOWN = 1021
NATIVE_TRIALS = 160
MAX_BATCHES = 4
NATIVE_OPERATION = "native-repair"
REVISION = 2
PROTECTED_STATE = (ARCHIVED, PROTECTED, True)
DEGRADED_STATE = (ARCHIVED, DEGRADED, True)


@dataclass(frozen=True)
class RepairPlan:
    operation: str
    revision: int
    old: Copy
    source: Copy
    target: Copy

    def identity(self):
        return tuples.pack((self.revision, self.old.fields(), self.source.fields(), self.target.fields()))


class Repair(Protection):
    def placement(self, copy):
        return self.key("placement-ref", copy.media, copy.generation, copy.slot, copy.epoch)

    def retirement(self, copy):
        return self.key("retired-location", copy.media, copy.generation, copy.slot, copy.epoch)

    def install_initial(self, copy):
        tr = self.transaction()
        assert self.install_copy(tr, copy)
        tr[self.placement(copy)] = tuples.pack(copy.fields())
        commit(tr)

    def source_available(self, tr, copy):
        row = tr[self.key("copy", copy.slot)].value
        return (row == tuples.pack(copy.fields() + (HEALTHY,))
                and tr[self.placement(copy)].value == tuples.pack(copy.fields()))

    def prepare_switch(self, plan):
        tr = self.transaction()
        operation = self.key("repair-commit", plan.operation)
        receipt = plan.identity()
        current = tr[operation].value
        if current is not None:
            if current != receipt:
                raise Rejected("operation reused with another repair identity")
            return None
        if tr[self.key("policy-revision")].value != tuples.pack((plan.revision,)):
            raise Rejected("repair policy revision changed")
        if (plan.target.slot != plan.old.slot or plan.source.slot == plan.old.slot or
                plan.target.fields()[2:4] == plan.old.fields()[2:4]):
            raise Rejected("repair does not name separate source and new location")
        old = tr[self.key("copy", plan.old.slot)].value
        if (old is None or tuples.unpack(old)[:-1] != plan.old.fields() or
                tr[self.placement(plan.old)].value != tuples.pack(plan.old.fields())):
            raise Rejected("repair expected slot no longer active")
        if not self.source_available(tr, plan.source):
            raise Rejected("repair source unavailable or changed")
        if not self.install_copy(tr, plan.target):
            raise Rejected("missing original repair commit receipt")
        if tuples.unpack(tr[self.key("state")].value)[1] != PROTECTED:
            raise Rejected("verified target would not restore policy")
        tr[self.placement(plan.target)] = tuples.pack(plan.target.fields())
        del tr[self.placement(plan.old)]
        tr[self.retirement(plan.old)] = tuples.pack(plan.old.fields())
        tr[operation] = receipt
        return tr

    def old_location_eligible(self, copy):
        tr = self.transaction()
        if tr[self.retirement(copy)].value != tuples.pack(copy.fields()):
            return False
        refs = tuples.range(self.prefix + ("placement-ref", copy.media, copy.generation))
        if list(tr.get_range(refs.start, refs.stop, limit=1)):
            return False
        if any(tr[self.key(kind, copy.media, copy.generation)].value is not None
               for kind in ("reader", "recovery-hold")):
            return False
        return tuples.unpack(tr[self.key("state")].value)[1] == PROTECTED

    def view(self, old, *targets):
        tr = self.transaction()
        keys = (self.key("copy", old.slot), self.key("state"), self.placement(old),
                self.retirement(old), *(self.placement(target) for target in targets))
        return tuple(tr[key].value for key in keys)


def repair_candidate(repair, source, before, root, name):
    tr = repair.transaction()
    if not repair.source_available(tr, source):
        raise Rejected("repair source unavailable or changed")
    # Read simulated media bytes from the active source, instead of reseeding
    # the replacement with the known fixture object.
    data = tuple((before.root / "destination" / f"segment-{i:02d}").read_bytes()
                 for i in range(len(SEGMENTS)))
    if [sha256(segment).digest() for segment in data] != SEGMENTS:
        raise Rejected("readback did not match the source's archived digest")
    home = root / name
    for child in ("source", "destination", "staging"):
        (home / child).mkdir(parents=True)
    for i, chunk in enumerate(data):
        save_exclusive(home / "source" / f"segment-{i:02d}", chunk, durable=True)
    return Replica(Probe(repair.db, name), home, Drive(home), SEGMENTS)


def exercise(db, root):
    repair = Repair(db, "at019-repair")
    repair.configure(2)
    db[repair.key("policy-revision")] = tuples.pack((1,))
    source_media = replica_case(db, root, "repair-source-east")
    old_media = replica_case(db, root, "repair-old-west")
    source = seal_copy(source_media, 0, 1, b"east-a", 4, b"east")
    old = seal_copy(old_media, 1, 1, b"west-b", 5, b"west")
    repair.install_initial(source)
    repair.install_initial(old)
    assert repair.current() == (ARCHIVED, PROTECTED, True)

    commit(repair.prepare_health(old, CORRUPT))
    commit(repair.prepare_health(source, OFFLINE))
    state = repair.view(old)
    rejected(lambda: repair_candidate(repair, source, source_media, root, "unavailable"))
    assert not (root / "unavailable").exists() and repair.view(old) == state
    assert repair.current() == (ARCHIVED, DEGRADED, True)
    assert not repair.old_location_eligible(old)
    commit(repair.prepare_health(source, HEALTHY))

    media_chunk = source_media.root / "destination" / "segment-01"
    original = media_chunk.read_bytes()
    media_chunk.write_bytes(b"injected bad source bytes")
    state = repair.view(old)
    rejected(lambda: repair_candidate(repair, source, source_media, root, "damaged-source"))
    assert not (root / "damaged-source").exists() and repair.view(old) == state
    media_chunk.write_bytes(original)

    bad = repair_candidate(repair, source, source_media, root, "repair-corrupt")
    corrupted = bad.root / "destination" / "segment-01"
    save_exclusive(corrupted, b"not a verified target segment", durable=True)
    invalid = Copy(1, 2, b"west-c", 6, b"west", bad.probe.key("replica"))
    state = repair.view(old, invalid)
    try:
        seal_copy(bad, invalid.slot, invalid.epoch, invalid.media, invalid.generation, invalid.site)
    except RuntimeError as error:
        assert str(error) == "destination checksum mismatch"
    else:
        raise AssertionError("a corrupt destination was sealed")
    rejected(lambda: repair.prepare_switch(RepairPlan("corrupt-target", 1, old, source, invalid)))
    assert repair.view(old, invalid) == state

    same_site_replica = repair_candidate(repair, source, source_media, root, "repair-same-site")
    same_site = seal_copy(same_site_replica, 1, 2, b"east-d", 6, b"east")
    state = repair.view(old, same_site)
    rejected(lambda: repair.prepare_switch(RepairPlan("same-site", 1, old, source, same_site)))
    assert repair.view(old, same_site) == state

    target = seal_copy(repair_candidate(repair, source, source_media, root, "repair-verified"),
                       1, 2, b"west-c", 6, b"west-other-library")
    alternate = seal_copy(repair_candidate(repair, source, source_media, root, "repair-intervening"),
                          1, 3, b"west-d", 7, b"west-other-library")
    plan = RepairPlan("repair-verified", 1, old, source, target)
    stale_target = repair.prepare_switch(plan)
    proof = db[target.seal_key()]
    del db[target.seal_key()]
    expect_conflict(stale_target)
    rejected(lambda: repair.prepare_switch(plan))
    assert repair.view(old, target)[2:] == (tuples.pack(old.fields()), None, None)
    db[target.seal_key()] = proof

    stale_policy = repair.prepare_switch(plan)
    db[repair.key("policy-revision")] = tuples.pack((2,))
    expect_conflict(stale_policy)
    rejected(lambda: repair.prepare_switch(plan))
    assert repair.current() == (ARCHIVED, DEGRADED, True)
    plan = replace(plan, revision=2)

    stale_source = repair.prepare_switch(plan)
    commit(repair.prepare_health(source, OFFLINE))
    expect_conflict(stale_source)
    rejected(lambda: repair.prepare_switch(plan))
    assert repair.view(old, target)[2:] == (tuples.pack(old.fields()), None, None)
    commit(repair.prepare_health(source, HEALTHY))

    competitor = RepairPlan("repair-intervening", 2, old, source, alternate)
    prepared = repair.prepare_switch(plan)
    stale_slot = repair.prepare_switch(competitor)
    before = repair.view(old, target, alternate)
    assert before[2:] == (tuples.pack(old.fields()), None, None, None)
    shared_ref = repair.key("placement-ref", old.media, old.generation, "another object")
    db[shared_ref] = b"other reference"
    db[repair.key("reader", old.media, old.generation)] = b"held"
    db[repair.key("recovery-hold", old.media, old.generation)] = b"checkpoint"
    commit(prepared)
    expect_conflict(stale_slot)
    rejected(lambda: repair.prepare_switch(competitor))
    after = repair.view(old, target, alternate)
    assert after == (tuples.pack(target.fields() + (HEALTHY,)), tuples.pack((ARCHIVED, PROTECTED, True)),
                     None, tuples.pack(old.fields()), tuples.pack(target.fields()), None)
    assert repair.prepare_switch(plan) is None  # Lost response, lookup resolves the same switch.
    rejected(lambda: repair.prepare_switch(replace(plan, target=alternate)))
    assert repair.view(old, target, alternate) == after
    committed_repairs = tuples.range(repair.prefix + ("repair-commit",))
    assert [row.value for row in db.get_range(committed_repairs.start, committed_repairs.stop)] == [plan.identity()]
    assert not repair.old_location_eligible(old)
    del db[repair.key("reader", old.media, old.generation)]
    assert not repair.old_location_eligible(old)
    del db[repair.key("recovery-hold", old.media, old.generation)]
    assert db[shared_ref] == b"other reference" and not repair.old_location_eligible(old)
    del db[shared_ref]
    assert repair.old_location_eligible(old)

    for replica in (source_media, old_media):
        stored = b"".join((replica.root / "destination" / f"segment-{i:02d}").read_bytes()
                          for i in range(len(SEGMENTS)))
        assert sha256(stored).digest() == DIGEST
    assert repair.transitions() == [(ARCHIVED, b"PENDING", False), (ARCHIVED, PROTECTED, True),
                                    (ARCHIVED, DEGRADED, True), (ARCHIVED, PROTECTED, True)]
    print("AT-019 simulated repair: unavailable/corrupt source and corrupt/same-site target refused; actual "
          "target proof/policy/source/slot conflicts; one atomic switch restored protection; refs/pins/DR "
          "blocked old retirement, simulated media retained")
    return source, old, target, alternate


def native_case(db, index):
    return Repair(db, f"at019-native-repair-{index}")


def hold_keys(repair, old):
    return (repair.key("placement-ref", old.media, old.generation, "other-version"),
            repair.key("reader", old.media, old.generation),
            repair.key("recovery-hold", old.media, old.generation))


def seed_native(repair, plan):
    repair.configure(2)
    repair.db[repair.key("policy-revision")] = tuples.pack((plan.revision,))
    repair.install_initial(plan.source)
    repair.install_initial(plan.old)
    commit(repair.prepare_health(plan.old, CORRUPT))
    tr = repair.transaction()
    for key in hold_keys(repair, plan.old):
        tr[key] = b"hold"
    tr[repair.key("native-plan")] = plan.identity()
    commit(tr)


def native_client(cluster_file, first):
    if not re.fullmatch(r"cryovault:poc4@127\.0\.0\.1:\d+\n", Path(cluster_file).read_text()):
        raise ValueError("expected a disposable loopback cluster")
    fdb.api_version(740)
    fdb.options.set_client_buggify_section_activated_probability(100)
    fdb.options.set_client_buggify_section_fired_probability(25)
    fdb.options.set_client_buggify_enable()
    db = fdb.open(cluster_file)
    errors = {}
    for index in range(first, first + NATIVE_TRIALS):
        repair = native_case(db, index)
        try:
            revision, old, source, target = tuples.unpack(db[repair.key("native-plan")])
            plan = RepairPlan(NATIVE_OPERATION, revision, Copy(*old), Copy(*source), Copy(*target))
            prepared = repair.prepare_switch(plan)
        except fdb.FDBError:
            continue
        try:
            commit(prepared)
        except fdb.FDBError as error:
            errors[index] = error.code
    print(json.dumps(errors))


def repair_snapshot(repair, plan):
    tr = repair.transaction()
    keys = (repair.key("repair-commit", plan.operation), repair.key("copy", plan.old.slot),
            repair.placement(plan.old), repair.placement(plan.target), repair.retirement(plan.old),
            repair.key("state"), repair.key("copy", plan.source.slot), repair.placement(plan.source),
            *hold_keys(repair, plan.old))
    values = tuple(tr[key].value for key in keys)
    scope = tuples.range(repair.prefix + ("transition",))
    transitions = [tuples.unpack(row.value) for row in tr.get_range(scope.start, scope.stop)]
    return values, transitions


def reconcile_native(repair, plan, alternate):
    old = tuples.pack(plan.old.fields())
    target = tuples.pack(plan.target.fields())
    holds = (b"hold",) * 3
    source_fields = plan.source.fields()
    source = (tuples.pack(source_fields + (HEALTHY,)), tuples.pack(source_fields))
    expected = [(ARCHIVED, PENDING, False), PROTECTED_STATE, DEGRADED_STATE]
    before = (None, tuples.pack(plan.old.fields() + (CORRUPT,)), old, None, None,
              tuples.pack(DEGRADED_STATE), *source, *holds)
    after = (plan.identity(), tuples.pack(plan.target.fields() + (HEALTHY,)), None, target, old,
             tuples.pack(PROTECTED_STATE), *source, *holds)
    values, transitions = repair_snapshot(repair, plan)
    visible = values[0] is not None
    assert (values, transitions) == ((after, [*expected, PROTECTED_STATE]) if visible else (before, expected))
    assert not repair.old_location_eligible(plan.old)
    if not visible:
        retry = repair.prepare_switch(plan)
        if retry is not None:
            try:
                commit(retry)
            except fdb.FDBError as error:
                assert error.code == CONFLICT
    assert repair_snapshot(repair, plan) == (after, [*expected, PROTECTED_STATE])
    assert not repair.old_location_eligible(plan.old)
    assert repair.prepare_switch(plan) is None
    rejected(lambda: repair.prepare_switch(replace(plan, target=alternate)))
    commits = tuples.range(repair.prefix + ("repair-commit",))
    assert [row.value for row in repair.db.get_range(commits.start, commits.stop)] == [plan.identity()]

    # Replay must also preserve a legitimate successor, even if the original
    # operation's caller only sees the successful reply after that successor.
    commit(repair.prepare_health(plan.target, CORRUPT))
    successor = RepairPlan("native-successor", plan.revision, plan.target, plan.source, alternate)
    commit(repair.prepare_switch(successor))
    snapshot = repair_snapshot(repair, successor)
    assert snapshot[0][1] == tuples.pack(alternate.fields() + (HEALTHY,))
    assert snapshot[0][0] == successor.identity()
    assert snapshot[1] == [*expected, PROTECTED_STATE, DEGRADED_STATE, PROTECTED_STATE]
    assert repair.prepare_switch(plan) is None
    assert repair_snapshot(repair, successor) == snapshot
    assert [row.value for row in repair.db.get_range(commits.start, commits.stop)] == [
        plan.identity(), successor.identity(),
    ]
    assert not repair.old_location_eligible(plan.old)
    assert all(repair.db[key] == b"hold" for key in hold_keys(repair, plan.old))
    return "committed" if visible else "uncommitted"


def exercise_native(db, server, source, old, target, alternate):
    cluster_file = server.args[server.args.index("-C") + 1]
    plan = RepairPlan(NATIVE_OPERATION, REVISION, old, source, target)
    observed = {"committed": 0, "uncommitted": 0}
    for batch in range(MAX_BATCHES):
        first = batch * NATIVE_TRIALS
        for index in range(first, first + NATIVE_TRIALS):
            seed_native(native_case(db, index), plan)
        output = subprocess.check_output(
            [sys.executable, "-m", "tests.poc5.repair_probe", "--native-first", str(first), cluster_file],
            text=True, timeout=90,
        )
        for index, error in json.loads(output).items():
            if error == UNKNOWN:
                observed[reconcile_native(native_case(db, index), plan, alternate)] += 1
        if all(observed.values()):
            break
    assert all(observed.values()), f"native repair fault coverage incomplete: {observed}"
    print(f"AT-019 native {UNKNOWN} repair outcomes at first reconciliation read: {observed} "
          f"over {batch + 1} batches of {NATIVE_TRIALS}; exact original receipt, protected successor "
          "and old-location holds preserved", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    parser.add_argument("--native-first", type=int,
                        choices=range(0, MAX_BATCHES * NATIVE_TRIALS, NATIVE_TRIALS),
                        help=argparse.SUPPRESS)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    if args.native_first is not None:
        native_client(str(args.release), args.native_first)
        return
    fdb.api_version(740)
    with tempfile.TemporaryDirectory(prefix="cryovault-at019-repair-") as work:
        with local_cluster(args.release.resolve(), with_process=True) as (db, server):
            copies = exercise(db, Path(work))
            exercise_native(db, server, *copies)


if __name__ == "__main__":
    main()
