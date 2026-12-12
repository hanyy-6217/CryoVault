"""AT-043: retain effective policy and fence stale admission in native services."""

import argparse
from contextlib import contextmanager
from dataclasses import dataclass, replace
from hashlib import sha256
from pathlib import Path
import subprocess

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import commit, expect_conflict, local_cluster
from tests.poc_control.activation_probe import Conflict, Effective, Ledger, Policy, expect_rejected
from tests.poc_control.fixtures import etcd, postgres


@dataclass(frozen=True)
class Admission:
    command: str
    effective: bytes
    owner: tuple

    def receipt(self):
        return tuples.pack((self.effective, self.owner))


def effective_policy(authority, tr):
    record = tr[authority.key("effective")].value
    if record is not None:
        try:
            generation, operation, digest, body = tuples.unpack(record)
            if (type(generation) is int and generation > 0 and isinstance(operation, str) and operation and
                    isinstance(body, bytes) and digest == sha256(body).digest() and
                    tr[authority.key("receipt", operation)].value == tuples.pack((generation, operation, digest))):
                return record
        except (TypeError, ValueError):
            pass
    raise Conflict("effective policy has no valid publication receipt")


def capture(authority, coordinator, command):
    tr = authority.transaction()
    policy = effective_policy(authority, tr)
    mirror = tr[authority.key("owner")].value
    owner = coordinator.owner()
    if owner == (0, 0) or mirror != tuples.pack(owner):
        raise Conflict("owner mirror not ready")
    return Admission(command, policy, owner)


def prepare_dispatch(authority, coordinator, admission):
    # This transaction records a simulated decision, not a hardware grant. The
    # real worker must enforce its independent epoch and device fencing.
    tr = authority.transaction()
    policy = effective_policy(authority, tr)
    mirror = tr[authority.key("owner")].value
    if policy != admission.effective:
        raise Conflict("effective policy changed")
    if coordinator.owner() != admission.owner or mirror != tuples.pack(admission.owner):
        raise Conflict("coordinator or owner mirror changed")
    key = authority.key("simulated-dispatch", admission.command)
    old = tr[key].value
    if old is not None:
        if old != admission.receipt():
            raise Conflict("already dispatched with a different policy or owner")
        return None
    tr[key] = admission.receipt()
    return tr


def dispatches(authority):
    keys = tuples.range(tuples.unpack(authority.key("simulated-dispatch")))
    return {tuples.unpack(row.key)[-1]: row.value for row in authority.db.get_range(keys.start, keys.stop)}


@contextmanager
def paused_policy_db(pg):
    subprocess.run(["podman", "pause", pg.name], check=True, capture_output=True, timeout=8)
    try:
        state = subprocess.check_output(["podman", "inspect", "--format", "{{.State.Paused}}", pg.name],
                                        text=True, timeout=5)
        assert state.strip() == "true"
        yield
    finally:
        subprocess.run(["podman", "unpause", pg.name], check=True, capture_output=True, timeout=8)


def exercise(pg, db, coordinator):
    ledger, active = Ledger(pg), Effective(db)
    first = Policy(1, "first", b'{"minimum_retention_days":90}')
    second = Policy(2, "second", b'{"minimum_retention_days":180}')
    assert ledger.submit(first)
    assert coordinator.compare_claim(0, 1)
    owner_one = coordinator.owner()
    commit(active.prepare_mirror(coordinator, owner_one, 0, True))
    commit(active.prepare_publish(first))
    assert ledger.submit(second)
    assert ledger.desired() == second and active.state() == (first.record(), tuples.pack(owner_one))
    expected = {}

    with paused_policy_db(pg):
        try:
            ledger.desired()
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
            pass
        else:
            raise AssertionError("stopped policy PostgreSQL served a read")
        live = capture(active, coordinator, "during-pg-outage")
        assert live.effective == first.record()
        commit(prepare_dispatch(active, coordinator, live))
        assert prepare_dispatch(active, coordinator, live) is None
        expected[live.command] = live.receipt()
        assert dispatches(active) == expected

    recovered = ledger.desired()
    assert recovered == second
    old = capture(active, coordinator, "prepared-before-policy")
    pending = prepare_dispatch(active, coordinator, old)
    commit(active.prepare_publish(recovered))
    expect_conflict(pending)
    expect_rejected(lambda: prepare_dispatch(active, coordinator, old), "effective policy")
    assert dispatches(active) == expected

    owned = capture(active, coordinator, "prepared-before-owner")
    pending = prepare_dispatch(active, coordinator, owned)
    assert coordinator.compare_claim(owner_one[1], 2)
    owner_two = coordinator.owner()
    assert owner_two[0] == 2 and owner_two[1] > owner_one[1]
    expect_rejected(lambda: capture(active, coordinator, "during-mirror-gap"), "mirror")
    expect_rejected(lambda: prepare_dispatch(active, coordinator, owned), "coordinator")
    expect_rejected(lambda: prepare_dispatch(active, coordinator, replace(owned, owner=owner_two)), "mirror")
    expect_rejected(lambda: active.prepare_mirror(coordinator, owner_two, 1, False), "isolation")
    assert dispatches(active) == expected

    commit(active.prepare_mirror(coordinator, owner_two, 1, True))
    expect_conflict(pending)
    expect_rejected(lambda: prepare_dispatch(active, coordinator, owned), "coordinator")
    fresh = capture(active, coordinator, owned.command)
    assert fresh.effective == second.record() and fresh.owner == owner_two
    commit(prepare_dispatch(active, coordinator, fresh))
    assert prepare_dispatch(active, coordinator, fresh) is None
    expected[fresh.command] = fresh.receipt()
    assert dispatches(active) == expected
    expect_rejected(lambda: prepare_dispatch(active, coordinator, replace(fresh, command=live.command)), "different")
    assert ledger.desired() == second and active.state() == (second.record(), tuples.pack(owner_two))

    intact = capture(active, coordinator, "prepared-before-receipt-loss")
    pending = prepare_dispatch(active, coordinator, intact)
    receipt = active.key("receipt", second.operation)
    original = db[receipt]
    del db[receipt]
    expect_conflict(pending)
    expect_rejected(lambda: capture(active, coordinator, "missing-receipt"), "publication receipt")
    expect_rejected(lambda: prepare_dispatch(active, coordinator, intact), "publication receipt")
    assert dispatches(active) == expected
    db[receipt] = original
    assert capture(active, coordinator, intact.command) == intact
    print("AT-043: real PostgreSQL paused with newer desired policy, old effective policy remained in use; "
          "native 1020 fenced pending policy and owner mutations; both epochs denied in mirror gap; "
          "missing publication receipt fenced, one simulated dispatch per valid decision", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fdb_release", type=Path)
    parser.add_argument("etcd_binary", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    fdb.api_version(740)
    with (postgres() as pg, local_cluster(args.fdb_release.resolve(), storage_engine="ssd") as db,
          etcd(args.etcd_binary.resolve()) as owner):
        exercise(pg, db, owner)


if __name__ == "__main__":
    main()
