"""P4-14 fixture for source fencing when a disposable target is rebuilt."""

from hashlib import sha256
import json

import fdb.tuple as tuples

from tests.poc4.fdb_probe import commit, expect_conflict
from tests.poc_recovery.reconciliation_report import receipt_fields
from tests.poc_recovery.remote_ack_probe import (
    CHECKPOINT, FIRST, FIRST_END, NEXT, NEXT_END, Stream, assert_intact, assert_trimmed,
)

REBUILDING = b"REBUILDING"
CHECKPOINT_VERSION_LIMIT = 256


def valid_target(target):
    return (isinstance(target, tuple) and len(target) == 2
            and type(target[0]) is int and target[0] > 0
            and isinstance(target[1], str) and bool(target[1]))


def valid_transition(previous, target):
    return (valid_target(target) and
            (target[0] == 1 if previous is None else
             valid_target(previous) and target[0] == previous[0] + 1 and target[1] != previous[1]))


def rebuild_identity(previous, target, checkpoint):
    return tuples.pack((REBUILDING, previous, target, checkpoint))


class Source(Stream):
    def begin_rebuild(self, previous, target, checkpoint):
        """Fence the old target before replacement work can change its evidence."""
        if previous is None or not valid_transition(previous, target) or type(checkpoint) is not int:
            return None
        tr = self.transaction()
        active = self.key("active-target")
        if (tr[active].value != tuples.pack(previous) or
                tr[self.cutoff].value != tuples.pack((checkpoint,))):
            return None
        tr[active] = rebuild_identity(previous, target, checkpoint)
        return tr

    def activate(self, previous, target, checkpoint, verified_admission=None):
        """Install a verified admission supplied by the isolated test controller."""
        if not valid_transition(previous, target) or type(checkpoint) is not int:
            return None
        if previous is not None and verified_admission != tuples.pack((target, checkpoint)):
            return None
        tr = self.transaction()
        active = self.key("active-target")
        expected = rebuild_identity(previous, target, checkpoint) if previous is not None else None
        if tr[active].value != expected:
            return None
        # This fixture can replay from exactly the durable cutoff. Installation
        # of a newer checkpoint and verification of site identity are separate.
        if tr[self.cutoff].value != tuples.pack((checkpoint,)):
            return None
        watermark = self.key("target-watermark", *target)
        if tr[watermark].value is not None:
            return None
        tr[active] = tuples.pack(target)
        tr[watermark] = tuples.pack((checkpoint,))
        return tr

    def accept(self, delivery):
        if not isinstance(delivery, tuple) or len(delivery) != 2:
            return None
        target, receipt = delivery
        fields = receipt_fields(receipt)
        if not valid_target(target) or len(fields) != 5 or type(fields[2]) is not int:
            return None
        tr = self.transaction()
        if tr[self.key("active-target")].value != tuples.pack(target):
            return None
        end = fields[2]
        return self.prepare_source_confirmation(
            tr, receipt, self.key("target-watermark", *target),
            self.key("target-receipt", *target, end))

    def prepare_trim(self, end, expected_policy):
        tr = self.transaction()
        target = receipt_fields(tr[self.key("active-target")].value)
        if not valid_target(target):
            return None
        return self.prepare_scoped_trim(
            tr, end, expected_policy, self.key("target-watermark", *target),
            self.key("target-receipt", *target, end))

    def observed_checkpoint(self):
        """Return the fixture controller's scoped observation of durable trim."""
        tr = self.transaction()
        target = receipt_fields(tr[self.key("active-target")].value)
        cutoff = receipt_fields(tr[self.cutoff].value)
        if not valid_target(target) or len(cutoff) != 1 or type(cutoff[0]) is not int:
            return None
        return tuples.pack((self.identity, target, cutoff[0]))


class Target(Stream):
    def start(self, incarnation):
        self.seed()
        tr = self.transaction()
        tr[self.key("incarnation")] = tuples.pack(incarnation)
        digest = self.state_digest(tr)
        assert digest == sha256(tuples.pack(())).digest()
        tr[self.key("checkpoint-state")] = tuples.pack((self.identity, incarnation, CHECKPOINT, digest))
        commit(tr)

    def state_digest(self, tr):
        span = tuples.range(self.prefix + ("version",))
        rows = list(tr.get_range(span.start, span.stop, limit=CHECKPOINT_VERSION_LIMIT + 1))
        if len(rows) > CHECKPOINT_VERSION_LIMIT:
            return None
        values = []
        key_fields = len(self.prefix) + 1
        for row in rows:
            fields = receipt_fields(row.key)[key_fields:]
            if len(fields) != 1 or not isinstance(fields[0], str) or row.value not in (b"LIVE", b"RETIRED"):
                return None
            values.append((fields[0], row.value))
        return sha256(tuples.pack(tuple(values))).digest()

    def matches_checkpoint_state(self, tr, incarnation, checkpoint):
        digest = self.state_digest(tr)
        return (digest is not None and tr[self.key("checkpoint-state")].value ==
                tuples.pack((self.identity, incarnation, checkpoint, digest)))

    def prepare_apply_checkpoint(self, end):
        tr = self.transaction()
        prior = self.checkpoint_at(tr)
        incarnation = receipt_fields(tr[self.key("incarnation")].value)
        confirmed = receipt_fields(tr[self.confirmed].value)
        if (type(end) is not int or prior is None or end <= prior or not valid_target(incarnation)
                or len(confirmed) != 1 or type(confirmed[0]) is not int or end > confirmed[0]
                or not self.matches_checkpoint_state(tr, incarnation, prior)
                or not self.verified_target_prefix(tr, end)):
            return None
        applied = receipt_fields(tr[self.key("checkpoint-applied")].value)
        if applied and (len(applied) != 5 or applied[3] != prior):
            return None
        for _, event in self.range_rows(tr, prior, end):
            action, _ = tuples.unpack(event)
            operation, separator, name = action.partition(":")
            if not separator or not name or operation not in ("retire", "archive"):
                return None
            tr[self.key("version", name)] = b"RETIRED" if operation == "retire" else b"LIVE"
        digest = self.state_digest(tr)
        if digest is None:
            return None
        tr[self.key("checkpoint-applied")] = tuples.pack((self.identity, incarnation, prior, end, digest))
        return tr

    def verified_application(self, tr, incarnation, prior, end):
        digest = self.state_digest(tr)
        observed = tr[self.key("checkpoint-applied")].value
        if (digest is not None and observed == tuples.pack((self.identity, incarnation, prior, end, digest))
                and self.verified_target_prefix(tr, end)):
            return digest
        return None

    def admission(self):
        """Return this fixture's independently observed identity and checkpoint."""
        tr = self.transaction()
        incarnation = receipt_fields(tr[self.key("incarnation")].value)
        checkpoint = self.checkpoint_at(tr)
        if not valid_target(incarnation) or checkpoint is None or tr[self.cutoff].value != tuples.pack((checkpoint,)):
            return None
        if not self.matches_checkpoint_state(tr, incarnation, checkpoint):
            return None
        return tuples.pack((incarnation, checkpoint))

    def resume_checkpoint(self, previous, target, checkpoint):
        """Admit an independently restored and verified applied checkpoint."""
        if previous is None or not valid_transition(previous, target) or type(checkpoint) is not int:
            return None
        tr = self.transaction()
        incarnation = self.key("incarnation")
        boundary = tuples.pack((checkpoint,))
        prior_checkpoint = self.checkpoint_at(tr)
        if (tr[incarnation].value != tuples.pack(previous) or prior_checkpoint is None
                or checkpoint < prior_checkpoint or tr[self.confirmed].value != boundary):
            return None
        digest = self.verified_application(tr, previous, prior_checkpoint, checkpoint)
        if digest is None:
            return None
        tr[self.key("checkpoint-state")] = tuples.pack((self.identity, target, checkpoint, digest))
        tr[incarnation] = tuples.pack(target)
        tr[self.checkpoint] = boundary
        tr[self.cutoff] = boundary
        return tr

    def roll_checkpoint(self, observed_source_cutoff):
        """Advance the live target using an independently observed source cutoff."""
        fields = receipt_fields(observed_source_cutoff)
        if (len(fields) != 3 or fields[0] != self.identity or not valid_target(fields[1])
                or type(fields[2]) is not int):
            return None
        _, incarnation, through = fields
        tr = self.transaction()
        prior = self.checkpoint_at(tr)
        boundary = tuples.pack((through,))
        confirmed = receipt_fields(tr[self.confirmed].value)
        if (prior is None or through <= prior or len(confirmed) != 1
                or type(confirmed[0]) is not int or through > confirmed[0]
                or tr[self.key("incarnation")].value != tuples.pack(incarnation)):
            return None
        digest = self.verified_application(tr, incarnation, prior, through)
        if digest is None:
            return None
        tr[self.key("checkpoint-state")] = tuples.pack((self.identity, incarnation, through, digest))
        tr[self.checkpoint] = boundary
        tr[self.cutoff] = boundary
        return tr

    def deliver(self, receipt):
        tr = self.transaction()
        incarnation = receipt_fields(tr[self.key("incarnation")].value)
        if not valid_target(incarnation):
            return None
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

    assert source.activate(prior, current, CHECKPOINT) is None
    assert source.begin_rebuild(prior, current, CHECKPOINT - 1) is None
    assert source.begin_rebuild(prior, replacement, CHECKPOINT) is None
    commit(source.begin_rebuild(prior, current, CHECKPOINT))
    expect_conflict(old_trim)
    expect_conflict(old_accept)
    # A new local controller sees the same durable freeze.
    source = Source(source_db, "target-rebuild")
    assert source.db[source.key("active-target")] == rebuild_identity(prior, current, CHECKPOINT)
    assert source.begin_rebuild(prior, current, CHECKPOINT) is None
    assert source.activate(prior, (2, "wrong-replacement"), CHECKPOINT,
                           tuples.pack(((2, "wrong-replacement"), CHECKPOINT))) is None
    assert source.activate(prior, current, CHECKPOINT + 1, tuples.pack((current, CHECKPOINT + 1))) is None
    assert source.activate(None, prior, CHECKPOINT) is None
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
    rebuilt.start(current)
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
    assert source.accept(new_delivery) is None
    assert source.prepare_trim(FIRST_END, 1) is None
    assert_intact(source, FIRST)
    assert_intact(source, NEXT)
    assert source.activate(prior, current, CHECKPOINT, old.admission()) is None
    commit(source.activate(prior, current, CHECKPOINT, rebuilt.admission()))
    commit(source.accept(new_delivery))
    assert source.accept(new_delivery) is None
    late_freeze = source.begin_rebuild(current, replacement, CHECKPOINT)
    assert late_freeze is not None
    commit(source.prepare_trim(FIRST_END, 1))
    expect_conflict(late_freeze)
    assert_trimmed(source, rebuilt)
    assert_intact(old, FIRST)
    assert_intact(old, NEXT)

    # A later replacement cannot ask the source to replay data already trimmed.
    assert source.activate(current, replacement, CHECKPOINT) is None
    assert source.begin_rebuild(current, replacement, CHECKPOINT) is None
    assert source.begin_rebuild(current, replacement, FIRST_END) is not None
    assert source.db[source.key("active-target")] == tuples.pack(current)
    assert source.db[source.key("target-watermark", *replacement)] is None
    assert source.db[source.key("target-receipt", *current, FIRST_END)] == first_receipt
    print(json.dumps({
        "case": "p4-14-target-rebuild", "isolated_fdb_instances": 3,
        "checkpoint": CHECKPOINT, "durable_cutoff": FIRST_END,
        "stale_trim_conflict": 1020, "stale_confirmation_conflict": 1020,
        "freeze_committed_before_rebuild": True, "freeze_retained_after_controller_reopen": True,
        "activation_required_matching_frozen_transition": True, "verified_new_receipt_blocked_before_activation": True,
        "trim_winner_rejected_late_freeze": 1020,
        "old_deliveries_rejected": 2, "partial_target_confirmation_blocked": True,
        "source_content_intact_until_new_receipt": True,
        "new_scope_receipt_accepted": True, "source_events_trimmed": len(FIRST[2]),
        "source_pages_trimmed": len(FIRST[3]), "next_source_boundary_retained": NEXT_END,
        "admission_below_trim_rejected": True,
    }, sort_keys=True), flush=True)
