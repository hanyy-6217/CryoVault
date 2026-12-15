"""P4-06: race Bundle publication with paged GC across all sixteen volumes."""

import argparse
import json
from pathlib import Path

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import ABANDONED, REAPING, VOLUMES, claim_gc, commit, expect_conflict, local_cluster
from tests.poc4.paged_gc_probe import PAGE_SIZE, REAPED, Reaper, Ticket, changed, check_page, rejected

RUNS = 20
MEMBERS = 4 * VOLUMES
OLD = b"old-reaper"
NEW = b"new-reaper"


def prepare(db, label):
    probe = Reaper(db, label, MEMBERS, volumes=VOLUMES)
    probe.begin_attempt()
    probe.seed_rows((b"A",))
    return probe


def assert_preserved(probe, attempt, before, after):
    for volume in probe.volumes:
        key = probe.key("vol_ref", volume, attempt)
        assert before[key] == after[key] == b"media-01"
    for member in range(probe.count):
        for key in (probe.key("shared", member), probe.directory(attempt, member), *probe.location_keys(attempt, member)):
            assert before[key] == after[key]
    assert probe.locations(list(range(probe.count))) == [probe.member_value(attempt, n) for n in range(probe.count)]
    assert [event.value for event in probe.events()] == [attempt]


def publish_first(db, index):
    probe = prepare(db, f"volumes-publish-first-{index}")
    revoke = probe.prepared_takeover()
    publish = probe.prepared_publish(b"A", 1)
    commit(publish)
    expect_conflict(revoke)
    assert probe.prepared_takeover() is None
    baseline = probe.snapshot()
    rejected(lambda: probe.prepare_page(Ticket(OLD, 1, 0, PAGE_SIZE)))
    rejected(lambda: probe.prepare_finish(OLD, 1))
    assert probe.snapshot() == baseline
    assert_preserved(probe, b"A", baseline, baseline)
    return publish.get_committed_version()


def start_after_revocation(probe):
    stale_publish = probe.prepared_publish(b"A", 1)
    revoke = probe.prepared_takeover()
    commit(revoke)
    expect_conflict(stale_publish)
    assert probe.db[probe.key("bnd", b"A")] == ABANDONED
    assert probe.prepared_publish(b"A", 1) is None and not probe.events()
    before = probe.snapshot()
    rejected(lambda: probe.prepare_page(Ticket(OLD, 1, 0, PAGE_SIZE)))
    assert probe.snapshot() == before
    probe.seed_rows((b"B",))
    winner = probe.prepared_publish(b"B", 2)
    commit(winner)
    claim_gc(probe, OLD, 1)
    return revoke.get_committed_version(), winner.get_committed_version()


def complete_page(probe, ticket):
    before = probe.snapshot()
    page = probe.prepare_page(ticket)
    size = page.get_approximate_size().wait()
    commit(page)
    after = probe.snapshot()
    check_page(probe, ticket, before, after)
    assert size <= 256 * 1024 and len(changed(before, after)) <= 300
    return size


def revoke_first(db, index):
    probe = prepare(db, f"volumes-gc-first-{index}")
    revoke_version, winner_version = start_after_revocation(probe)
    assert revoke_version < winner_version
    baseline = probe.snapshot()
    ticket = Ticket(OLD, 1, 0, PAGE_SIZE)
    stale_page = probe.prepare_page(ticket)
    winner_ref = probe.key("vol_ref", VOLUMES - 1, b"B")
    del probe.db[winner_ref]
    expect_conflict(stale_page)
    rejected(lambda: probe.prepare_page(ticket))
    assert changed(baseline, probe.snapshot()) == {winner_ref}
    assert not probe.confirmed(ticket)
    probe.db[winner_ref] = baseline[winner_ref]

    first_size = complete_page(probe, ticket)
    second = Ticket(OLD, 1, PAGE_SIZE, MEMBERS)
    old_page = probe.prepare_page(second)
    claim_gc(probe, NEW, 2)
    expect_conflict(old_page)
    rejected(lambda: probe.prepare_page(second))
    assert not probe.confirmed(second) and probe.confirmed(ticket)
    second_size = complete_page(probe, Ticket(NEW, 2, PAGE_SIZE, MEMBERS))

    old_refs = {probe.key("vol_ref", volume, b"A") for volume in probe.volumes}
    for kind, scope in (("pin", (VOLUMES - 1,)), ("unknown-io", (VOLUMES // 2,)),
                        ("pin", (b"unknown-volume", b"read-id")),
                        ("unknown-io", (b"stale-volume", 7, b"operation-id"))):
        pending = probe.prepare_finish(NEW, 2)
        key = probe.key(kind, b"A", *scope)
        probe.db[key] = b"active"
        expect_conflict(pending)
        rejected(lambda: probe.prepare_finish(NEW, 2))
        assert all(probe.db[ref] == b"media-01" for ref in old_refs)
        del probe.db[key]

    winner_io = probe.key("unknown-io", b"B", b"independent-operation")
    probe.db[winner_io] = b"active"
    stale_io = probe.transaction()
    assert stale_io[probe.key("bnd", b"A")].value == REAPING
    late_key = probe.key("unknown-io", b"A", b"late-operation")
    stale_io[late_key] = b"active"
    ready = probe.snapshot()
    finish = probe.prepare_finish(NEW, 2)
    commit(finish)
    expect_conflict(stale_io)
    final = probe.snapshot()
    assert changed(ready, final) == old_refs | {probe.key("bnd", b"A")}
    assert final[probe.key("bnd", b"A")] == REAPED
    assert final[winner_io] == b"active" and late_key not in final
    assert_preserved(probe, b"B", baseline, final)
    for member in range(MEMBERS):
        assert probe.directory(b"A", member) not in final
        assert all(key not in final for key in probe.location_keys(b"A", member))
    return {"revoke_version": revoke_version, "winner_version": winner_version,
            "finalization_version": finish.get_committed_version(), "max_page_bytes": max(first_size, second_size)}


def foreign_volume(db):
    probe = prepare(db, "foreign-volume-gc-page")
    start_after_revocation(probe)
    complete_page(probe, Ticket(OLD, 1, 0, PAGE_SIZE))
    _, _, foreign, _, _ = probe.location_keys(b"B", MEMBERS - 2)
    keys = list(probe.location_keys(b"A", MEMBERS - 1))
    assert tuples.unpack(keys[2])[3] != tuples.unpack(foreign)[3]
    keys[2] = foreign
    probe.db[probe.directory(b"A", MEMBERS - 1)] = tuples.pack(tuple(keys))
    baseline = probe.snapshot()
    ticket = Ticket(OLD, 1, PAGE_SIZE, MEMBERS)
    commit(probe.prepare_page(ticket))
    after = probe.snapshot()
    assert changed(baseline, after) == {probe.key("gc-isolated", b"A")}
    assert not probe.confirmed(ticket)
    rejected(lambda: probe.prepare_page(ticket))
    assert_preserved(probe, b"B", baseline, after)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("the probe requires enabled assertions")
    fdb.api_version(740)
    with local_cluster(args.release.resolve()) as db:
        for index in range(RUNS):
            a_version = publish_first(db, index)
            result = revoke_first(db, index)
            print(json.dumps({"run": index, "publish_first_version": a_version, **result}, sort_keys=True), flush=True)
        foreign_volume(db)
        print(json.dumps({"volumes": VOLUMES, "members": MEMBERS, "runs_per_order": RUNS,
                          "foreign_volume_quarantined": True, "unknown_attempt_io_blocks_finalization": True,
                          "finalized_attempt_rejects_late_io": True, "winner_io_preserved": True},
                         sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
