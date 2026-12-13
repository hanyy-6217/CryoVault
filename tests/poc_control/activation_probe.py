"""CV-006 PoC: PostgreSQL policy/outbox, FDB activation, etcd owner CAS."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from hashlib import sha256
import json
from pathlib import Path
from subprocess import CalledProcessError

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import commit, expect_conflict, local_cluster
from tests.poc_control.fixtures import etcd, postgres


class Conflict(Exception):
    """An operation identity, snapshot, or control epoch did not match."""


@dataclass(frozen=True)
class Policy:
    generation: int
    operation: str
    body: bytes

    def identity(self):
        return (self.generation, self.operation, sha256(self.body).digest())

    def record(self):
        return tuples.pack(self.identity() + (self.body,))


class Ledger:
    def __init__(self, pg):
        self.pg = pg
        pg.sql(Path(__file__).with_name("policy_ledger.sql").read_text())

    def submit(self, policy, *, actor="control-fixture"):
        receipt, = self.pg.sql("""
        SELECT submit_policy(:'generation'::bigint, :'operation', decode(:'body', 'hex'), :'actor');
        """, generation=policy.generation, operation=policy.operation, body=policy.body.hex(), actor=actor)
        return json.loads(receipt) if receipt else None

    def desired(self):
        records = self.pg.sql("""
        SELECT generation, operation, encode(body, 'hex')
        FROM desired JOIN outbox USING (generation) JOIN policy USING (generation);
        """)
        if not records:
            return None
        record, = records
        generation, operation, body = record.split("\t")
        return Policy(int(generation), operation, bytes.fromhex(body))


class Effective:
    def __init__(self, db):
        self.db = db

    @staticmethod
    def key(*parts):
        return tuples.pack(("cryovault-control-poc",) + parts)

    def transaction(self):
        tr = self.db.create_transaction()
        tr.options.set_timeout(4_000)
        return tr

    def prepare_publish(self, policy):
        tr = self.transaction()
        receipt = self.key("receipt", policy.operation)
        expected = tuples.pack(policy.identity())
        existing = tr[receipt].value
        if existing is not None:
            if existing != expected:
                raise Conflict("policy operation reused with different identity")
            return None
        key = self.key("effective")
        active = tr[key].value
        if active and tuples.unpack(active)[0] >= policy.generation:
            raise Conflict("policy generation cannot overwrite equal or newer effective generation")
        tr[key] = policy.record()
        tr[receipt] = expected
        return tr

    def state(self):
        tr = self.transaction()
        return tr[self.key("effective")].value, tr[self.key("owner")].value

    def prepare_mirror(self, coordinator, candidate, old_epoch, isolated):
        if not isolated or coordinator.owner() != candidate:
            raise Conflict("owner changed or isolation is unproved")
        tr = self.transaction()
        owner = self.key("owner")
        previous = tuples.unpack(tr[owner].value or tuples.pack((0, 0)))
        if previous == candidate:
            return None
        if previous[0] != old_epoch or candidate[0] <= old_epoch or candidate[1] <= previous[1]:
            raise Conflict("stale isolation proof or non-monotonic owner")
        tr[owner] = tuples.pack(candidate)
        return tr


def observed_consistent(ledger, coordinator, effective):
    """Observe agreement for this fixture. This does not authorize a command."""
    desired = ledger.desired()
    owner = coordinator.owner()
    active, mirror = effective.state()
    return (desired is not None and active == desired.record() and owner != (0, 0)
            and mirror == tuples.pack(owner) and coordinator.owner() == owner
            and ledger.desired() == desired)


def expect_rejected(operation, text):
    try:
        operation()
    except Conflict as error:
        assert text in str(error)
    else:
        raise AssertionError("expected control-plane comparison to reject mutation")


def exercise(pg, db, coordinator):
    ledger, effective = Ledger(pg), Effective(db)
    first = Policy(1, "policy-1", b'{"minimum_retention_days":90}')
    assert not observed_consistent(ledger, coordinator, effective)
    # Discard the first client's successful result to exercise post-commit
    # reconciliation using independent reads of the same operation identity.
    ledger.submit(first)
    saved, = pg.sql("SELECT to_jsonb(audit) FROM policy_audit AS audit;")
    first_receipt = json.loads(saved)
    assert ledger.submit(first) == first_receipt and ledger.desired() == first
    assert first_receipt["operation"] == first.operation
    assert first_receipt["generation"] == first.generation
    assert first_receipt["body_sha256"] == sha256(first.body).hexdigest()
    assert first_receipt["actor"] == "control-fixture"
    assert not observed_consistent(ledger, coordinator, effective)
    try:
        ledger.submit(Policy(2, first.operation, b'{"minimum_retention_days":60}'))
    except CalledProcessError as error:
        assert error.returncode == 3 and "23505" in error.stderr, error.stderr
    else:
        raise AssertionError("PG outbox uniqueness must abort the whole statement")
    assert ledger.desired() == first
    assert pg.sql("SELECT generation FROM desired;") == ["1"]
    assert pg.sql("SELECT generation FROM policy ORDER BY generation;") == ["1"]
    assert pg.sql("SELECT generation FROM outbox ORDER BY generation;") == ["1"]
    assert pg.sql("SELECT generation FROM policy_audit ORDER BY generation;") == ["1"]

    bad = Policy(2, "policy-audit-rejected", b"uncommitted fixture policy")
    pg.sql("ALTER TABLE policy_audit ADD CHECK (actor <> 'denied-test-actor');")
    try:
        ledger.submit(bad, actor="denied-test-actor")
    except CalledProcessError as error:
        assert error.returncode == 3 and "23514" in error.stderr, error.stderr
    else:
        raise AssertionError("an audit failure accepted the policy")
    assert ledger.desired() == first
    counts, = pg.sql("""
        SELECT (SELECT count(*) FROM policy), (SELECT count(*) FROM outbox),
               (SELECT count(*) FROM policy_audit);
    """)
    assert counts == "1\t1\t1"

    revision = coordinator.owner()[1]
    assert coordinator.compare_claim(revision, 1)
    owner_one = coordinator.owner()
    assert owner_one[0] == 1
    assert not coordinator.compare_claim(revision, 2)
    assert not observed_consistent(ledger, coordinator, effective)
    expect_rejected(lambda: effective.prepare_mirror(coordinator, owner_one, 0, False), "isolation")
    commit(effective.prepare_mirror(coordinator, owner_one, 0, True))
    assert not observed_consistent(ledger, coordinator, effective)

    first_publish = effective.prepare_publish(ledger.desired())
    interruption = effective.prepare_publish(first)
    interruption.cancel()
    assert effective.db[effective.key("receipt", first.operation)] is None
    assert effective.db[effective.key("effective")] is None
    repeated = effective.prepare_publish(first)
    commit(first_publish)
    # Discard the caller's outcome and recover by checking its stable receipt.
    expect_conflict(repeated)
    assert effective.prepare_publish(first) is None
    expect_rejected(lambda: effective.prepare_publish(Policy(1, first.operation, b"mismatch")), "identity")
    assert observed_consistent(ledger, coordinator, effective)

    second = Policy(2, "policy-2", b'{"minimum_retention_days":60}')
    third = Policy(3, "policy-3", b'{"minimum_retention_days":30}')
    with ThreadPoolExecutor(max_workers=2) as writers:
        second_results = list(writers.map(ledger.submit, (second, second)))
    second_receipt, duplicate = second_results
    assert second_receipt and duplicate == second_receipt and ledger.desired() == second
    assert not observed_consistent(ledger, coordinator, effective)
    delayed = effective.prepare_publish(ledger.desired())
    assert ledger.submit(third) and ledger.desired() == third
    commit(effective.prepare_publish(ledger.desired()))
    expect_conflict(delayed)
    expect_rejected(lambda: effective.prepare_publish(second), "newer")
    assert effective.prepare_publish(first) is None
    assert observed_consistent(ledger, coordinator, effective)
    assert ledger.submit(first) == first_receipt and ledger.desired() == third
    assert ledger.submit(Policy(2, "stale-generation", b"new request")) is None
    for request, actor in ((Policy(1, first.operation, b"altered body"), "control-fixture"),
                           (first, "different-actor")):
        try:
            ledger.submit(request, actor=actor)
        except CalledProcessError as error:
            assert error.returncode == 3 and "23505" in error.stderr, error.stderr
        else:
            raise AssertionError("different actor or body reused a policy receipt")
    assert pg.sql("SELECT generation FROM policy_audit ORDER BY generation;") == ["1", "2", "3"]
    assert pg.sql("SELECT generation FROM outbox ORDER BY generation;") == ["1", "2", "3"]

    previous_revision = owner_one[1]
    assert coordinator.compare_claim(previous_revision, 2)
    # Treat the response as lost and observe the new epoch by linearizable read.
    owner_two = coordinator.owner()
    assert owner_two[0] == 2 and owner_two[1] > previous_revision
    assert not coordinator.compare_claim(previous_revision, 3)
    assert not observed_consistent(ledger, coordinator, effective)
    expect_rejected(lambda: effective.prepare_mirror(coordinator, owner_one, 1, True), "changed")
    expect_rejected(lambda: effective.prepare_mirror(coordinator, owner_two, 1, False), "isolation")
    expect_rejected(lambda: effective.prepare_mirror(coordinator, owner_two, 0, True), "stale")
    mirror = effective.prepare_mirror(coordinator, owner_two, 1, True)
    competing_mirror = effective.prepare_mirror(coordinator, owner_two, 1, True)
    commit(mirror)
    expect_conflict(competing_mirror)
    assert effective.prepare_mirror(coordinator, owner_two, 1, True) is None
    assert observed_consistent(ledger, coordinator, effective)

    pg.sql("DELETE FROM outbox WHERE generation = 2;")
    assert ledger.submit(second) == second_receipt
    assert pg.sql("SELECT generation FROM outbox ORDER BY generation;") == ["1", "3"]
    assert pg.sql("SELECT generation FROM policy_audit ORDER BY generation;") == ["1", "2", "3"]
    assert observed_consistent(ledger, coordinator, effective)

    print("CV-006 policy: PG audit failure rolled back policy and Outbox; same ID recovered the original "
          "audit receipt after Outbox removal; FDB activation and receipt atomic",
          flush=True)
    print("CV-006 owner: etcd CAS rejected old revision; FDB mirror inactive before "
          "simulated isolation; unknown delivery reconciled by owner and durable receipt", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fdb_release", type=Path)
    parser.add_argument("etcd_binary", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    fdb.api_version(740)
    with postgres() as pg, local_cluster(args.fdb_release.resolve()) as db, etcd(args.etcd_binary.resolve()) as owner:
        exercise(pg, db, owner)


if __name__ == "__main__":
    main()
