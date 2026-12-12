"""P4-14 fixture for source fencing when a disposable target is rebuilt."""

import json

import fdb.tuple as tuples

from tests.poc4.fdb_probe import commit, expect_conflict
from tests.poc_recovery.remote_ack_probe import (
    CHECKPOINT, FIRST, FIRST_END, NEXT, NEXT_END, Stream, assert_intact, assert_trimmed,
)


class Source(Stream):
    def activate(self, previous, target, checkpoint):
        """Install a verified admission supplied by the isolated test controller."""
        tr = self.transaction()
        active = self.key("active-target")
        if tr[active].value != (tuples.pack(previous) if previous else None):
            return None
        # This fixture can replay from exactly the durable cutoff. Installation
        # of a newer checkpoint and verification of site identity are separate.
        if (target[0] != (previous[0] + 1 if previous else 1) or
                (previous is not None and target[1] == previous[1]) or
                tr[self.cutoff].value != tuples.pack((checkpoint,))):
            return None
        watermark = self.key("target-watermark", *target)
        if tr[watermark].value is not None:
            return None
        tr[active] = tuples.pack(target)
        tr[watermark] = tuples.pack((checkpoint,))
        return tr

    def accept(self, delivery):
        target, receipt = delivery
        tr = self.transaction()
        if tr[self.key("active-target")].value != tuples.pack(target):
            return None
        _, _, end, _, _ = tuples.unpack(receipt)
        return self.prepare_source_confirmation(
            tr, receipt, self.key("target-watermark", *target),
            self.key("target-receipt", *target, end))

    def prepare_trim(self, end, expected_policy):
        tr = self.transaction()
        target = tuples.unpack(tr[self.key("active-target")].value)
        return self.prepare_scoped_trim(
            tr, end, expected_policy, self.key("target-watermark", *target),
            self.key("target-receipt", *target, end))


class Target(Stream):
    def start(self, incarnation):
        self.seed()
        self.db[self.key("incarnation")] = tuples.pack(incarnation)

    def deliver(self, receipt):
        tr = self.transaction()
        incarnation = tuples.unpack(tr[self.key("incarnation")].value)
        verified = self.target_receipt_at(tr, receipt)
        if verified is None:
            return None
        return incarnation, verified


def exercise_rebuild(source_db, old_db, rebuilt_db):
    source = Source(source_db, "target-rebuild")
    old = Target(old_db, "target-rebuild")
    rebuilt = Target(rebuilt_db, "target-rebuild")
    prior, current, replacement = (1, "site-a"), (2, "site-b"), (3, "site-c")
    source.seed()
    old.start(prior)
    rebuilt.start(current)
    first_receipt, next_receipt = source.receipt(FIRST), source.receipt(NEXT)
    for export in (FIRST, NEXT):
        source.source_seed(export, retain_until=0)
        commit(old.store_content(export))
        commit(old.prepare_target_confirmation(source.receipt(export)))

    commit(source.activate(None, prior, CHECKPOINT))
    commit(source.accept(old.deliver(first_receipt)))
    old_trim = source.prepare_trim(FIRST_END, 1)
    old_next = old.deliver(next_receipt)
    old_accept = source.accept(old_next)

    commit(source.activate(prior, current, CHECKPOINT))
    expect_conflict(old_trim)
    expect_conflict(old_accept)
    assert source.accept(old.deliver(first_receipt)) is None
    assert source.accept(old_next) is None
    assert source.activate(prior, current, CHECKPOINT) is None
    assert source.activate(current, prior, CHECKPOINT) is None
    assert source.prepare_trim(FIRST_END, 1) is None
    assert source.db[source.key("target-receipt", *prior, FIRST_END)] == first_receipt
    assert source.db[source.key("target-receipt", *prior, NEXT_END)] is None
    assert source.db[source.cutoff] == tuples.pack((CHECKPOINT,))
    assert_intact(source, FIRST)
    assert_intact(source, NEXT)

    # Restore only the events and a subset of the pages. A receipt from the
    # old target remains byte-for-byte correct for this range but cannot fill in.
    commit(rebuilt.store_content((*FIRST[:3], FIRST[3][:-1])))
    assert rebuilt.prepare_target_confirmation(first_receipt) is None
    assert rebuilt.deliver(first_receipt) is None
    assert source.prepare_trim(FIRST_END, 1) is None
    assert_intact(source, FIRST)
    assert_intact(source, NEXT)

    commit(rebuilt.store_content(FIRST))
    commit(rebuilt.prepare_target_confirmation(first_receipt))
    new_delivery = rebuilt.deliver(first_receipt)
    assert new_delivery == (current, first_receipt)
    assert old.deliver(first_receipt) == (prior, first_receipt)
    commit(source.accept(new_delivery))
    assert source.accept(new_delivery) is None
    commit(source.prepare_trim(FIRST_END, 1))
    assert_trimmed(source, rebuilt)
    assert_intact(old, FIRST)
    assert_intact(old, NEXT)

    # A later replacement cannot ask the source to replay data already trimmed.
    assert source.activate(current, replacement, CHECKPOINT) is None
    assert source.db[source.key("active-target")] == tuples.pack(current)
    assert source.db[source.key("target-watermark", *replacement)] is None
    assert source.db[source.key("target-receipt", *current, FIRST_END)] == first_receipt
    print(json.dumps({
        "case": "p4-14-target-rebuild", "isolated_fdb_instances": 3,
        "checkpoint": CHECKPOINT, "durable_cutoff": FIRST_END,
        "stale_trim_conflict": 1020, "stale_confirmation_conflict": 1020,
        "old_deliveries_rejected": 2, "partial_target_confirmation_blocked": True,
        "source_content_intact_until_new_receipt": True,
        "new_scope_receipt_accepted": True, "source_events_trimmed": len(FIRST[2]),
        "source_pages_trimmed": len(FIRST[3]), "next_source_boundary_retained": NEXT_END,
        "admission_below_trim_rejected": True,
    }, sort_keys=True), flush=True)
