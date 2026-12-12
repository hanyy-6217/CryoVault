"""AT-047/053: model format admission on FDB using native restore evidence."""

import fdb.tuple as tuples

from tests.poc4.fdb_probe import Probe, commit, expect_conflict
from tests.poc_recovery.reconciliation_report import receipt_fields, report_key, stamp_evidence, valid_revision

VOLUME = (b"old", 1, 7)
MIGRATION = 16
OPERATION = b"format-old-1"
WORKER = b"worker-old/epoch-7"
CLOSED = b"DRAINING"
FINISHED = b"CANCELLED_BEFORE_DEVICE_COMMAND"


class FormatAdmission(Probe):
    def __init__(self, db, case, checkpoint):
        super().__init__(db, f"physical-format-permit-{case}")
        self.checkpoint = checkpoint
        self.guard = self.key("guard")
        self.location = self.key("migrated-slot")
        self.policy = self.key("retention-protection")
        self.recovery = self.key("supported-recovery-path")
        self.recovery_revision = report_key(self, "evidence-revision")
        self.permit = self.key("permit")
        self.running = self.key("command-occupancy")
        self.migration = self.key("migration-occupancy")
        self.intent = self.key("format-intent", OPERATION)
        self.accepted = self.key("worker-acceptance", OPERATION)
        self.result = self.key("worker-result", OPERATION)
        self.terminal = self.key("completion", OPERATION)

    def seed(self, location, payload_digest):
        tr = self.transaction()
        tr[self.guard] = tuples.pack((VOLUME, CLOSED))
        tr[self.location] = tuples.pack((location, payload_digest))
        tr[self.policy] = tuples.pack((1, 1, False))
        commit(tr)

    def prepare_recovery_evidence(self, evidence):
        tr = self.transaction()
        if tr[self.recovery].value == evidence and valid_revision(tr[self.recovery_revision].value):
            return None
        if evidence is None:
            del tr[self.recovery]
        else:
            tr[self.recovery] = evidence
        stamp_evidence(self, tr)
        return tr

    def token(self, tr):
        policy = tr[self.policy].value
        fields = receipt_fields(policy)
        if len(fields) != 3:
            return None
        epoch, protection, hold = fields
        if (type(epoch) is not int or epoch <= 0 or type(protection) is not int or protection <= 0 or
                hold is not False or tr[self.guard].value != tuples.pack((VOLUME, CLOSED))
                or tr[self.running].value is not None or tr[self.migration].value is not None):
            return None
        evidence = tr[self.recovery].value
        revision = tr[self.recovery_revision].value
        fields = receipt_fields(evidence)
        if len(fields) != 6 or not valid_revision(revision):
            return None
        checkpoint, logical, byte_prefix, location, digest, observed_protection = fields
        if (type(checkpoint) is not int or checkpoint != self.checkpoint
                or type(observed_protection) is not int or observed_protection != protection
                or type(logical) is not int or type(byte_prefix) is not int or not MIGRATION <= byte_prefix <= logical
                or not isinstance(location, bytes) or not location
                or not isinstance(digest, str) or len(digest) != 64
                or any(char not in "0123456789abcdef" for char in digest)
                or tr[self.location].value != tuples.pack((location, digest))):
            return None
        return tuples.pack((OPERATION, VOLUME, policy, evidence, revision))

    def issue(self):
        tr = self.transaction()
        if tr[self.intent].value is not None or tr[self.permit].value is not None:
            return None
        token = self.token(tr)
        if token is None:
            return None
        tr[self.permit] = token
        tr[self.intent] = token
        return tr

    def admit(self):
        tr = self.transaction()
        token = self.token(tr)
        if (token is None or tr[self.permit].value != token or tr[self.intent].value != token
                or tr[self.accepted].value is not None):
            return None
        running = tuples.pack((OPERATION, VOLUME, WORKER))
        tr[self.running] = running
        tr[self.accepted] = running
        return tr

    def dispatch_migration(self):
        tr = self.transaction()
        if tr[self.guard].value != tuples.pack((VOLUME, b"ACTIVE")):
            return None
        tr[self.migration] = tuples.pack(VOLUME)
        return tr

    def release(self):
        tr = self.transaction()
        running = tr[self.running].value
        if running != tuples.pack((OPERATION, VOLUME, WORKER)):
            return None
        proof = tr[self.result].value
        if proof != tuples.pack((running, FINISHED)):
            return None
        del tr[self.running]
        del tr[self.permit]
        tr[self.terminal] = proof
        return tr


def exercise(source_db, checkpoint, gap, complete, location, payload_digest):
    stale = FormatAdmission(source_db, "policy-wins", checkpoint)
    stale.seed(location, payload_digest)
    older = tuples.pack((checkpoint, gap.logical, gap.readable_bytes, location, payload_digest, 1))
    ready = tuples.pack((checkpoint, complete.logical, complete.readable_bytes, location, payload_digest, 1))
    commit(stale.prepare_recovery_evidence(older))
    assert stale.issue() is None
    assert source_db[stale.intent] is None and source_db[stale.running] is None
    commit(stale.prepare_recovery_evidence(tuples.pack(
        (checkpoint - 1, complete.logical, complete.readable_bytes, location, payload_digest, 1))))
    assert stale.issue() is None
    commit(stale.prepare_recovery_evidence(ready))

    commit(stale.issue())
    original = source_db[stale.intent]
    pending = stale.admit()
    assert pending is not None
    # Retention commits first. A transaction prepared under the old permission
    # must conflict even though a permit intent was already durably issued.
    source_db[stale.policy] = tuples.pack((2, 1, True))
    expect_conflict(pending)
    assert stale.admit() is None and stale.dispatch_migration() is None
    assert source_db[stale.accepted] is None and source_db[stale.running] is None
    assert source_db[stale.intent] == original
    source_db[stale.policy] = tuples.pack((3, 1, False))
    assert stale.admit() is None

    revised = FormatAdmission(source_db, "recovery-evidence-wins", checkpoint)
    revised.seed(location, payload_digest)
    commit(revised.prepare_recovery_evidence(tuples.pack(
        (checkpoint, MIGRATION, complete.logical, location, payload_digest, 1))))
    assert revised.issue() is None  # Claims byte durability beyond the known logical point.
    commit(revised.prepare_recovery_evidence(ready))
    original_revision = source_db[revised.recovery_revision]
    assert revised.prepare_recovery_evidence(ready) is None and source_db[revised.recovery_revision] == original_revision
    for invalid in (None, b"invalid-stamp"):
        tr = revised.transaction()
        if invalid is None:
            del tr[revised.recovery_revision]
        else:
            tr[revised.recovery_revision] = invalid
        assert revised.token(tr) is None
        tr.cancel()

    commit(revised.issue())
    original = source_db[revised.intent]
    late = revised.admit()
    assert late is not None
    commit(revised.prepare_recovery_evidence(None))
    assert revised.admit() is None
    commit(revised.prepare_recovery_evidence(ready))
    assert source_db[revised.recovery] == ready and source_db[revised.recovery_revision] != original_revision
    expect_conflict(late)
    assert revised.admit() is None and revised.issue() is None
    assert source_db[revised.running] is None and source_db[revised.accepted] is None
    assert source_db[revised.intent] == original

    admitted = FormatAdmission(source_db, "command-wins", checkpoint)
    admitted.seed(location, payload_digest)
    commit(admitted.prepare_recovery_evidence(ready))
    commit(admitted.issue())
    commit(admitted.admit())
    occupancy = source_db[admitted.running]
    assert occupancy == tuples.pack((OPERATION, VOLUME, WORKER))

    # Protection changes after acceptance. It bars every stale or new
    # submission, while completion remains tied to the admitted command.
    source_db[admitted.policy] = tuples.pack((1, 2, False))
    commit(admitted.prepare_recovery_evidence(None))
    assert source_db[admitted.running] == occupancy
    commit(admitted.prepare_recovery_evidence(ready))
    assert source_db[admitted.running] == occupancy
    assert admitted.admit() is None and admitted.issue() is None
    assert admitted.dispatch_migration() is None
    print("AT-047/053 recovery evidence revision: identical retry retained its revision; missing or malformed revision "
          "and incoherent watermarks denied; byte-identical evidence restoration did not revive the permit; "
          "native 1020 rejected stale admission; accepted occupancy retained through evidence changes", flush=True)
    assert admitted.release() is None
    source_db[admitted.result] = tuples.pack((occupancy, b"TIMEOUT_UNKNOWN"))
    assert admitted.release() is None and source_db[admitted.running] == occupancy
    wrong_worker = tuples.pack((OPERATION, VOLUME, b"worker-replacement/epoch-8"))
    source_db[admitted.result] = tuples.pack((wrong_worker, FINISHED))
    assert admitted.release() is None and source_db[admitted.running] == occupancy
    assert source_db[admitted.terminal] is None
    source_db[admitted.result] = tuples.pack((occupancy, FINISHED))
    commit(admitted.release())
    assert admitted.release() is None and source_db[admitted.running] is None
    assert admitted.admit() is None and admitted.issue() is None
    assert source_db[admitted.terminal] == tuples.pack((occupancy, FINISHED))
    assert source_db[admitted.guard] == tuples.pack((VOLUME, CLOSED))
    assert admitted.dispatch_migration() is None
    print(f"AT-047/053 format permit at restored checkpoint {checkpoint}: "
          f"missing-page logical/byte {gap.logical}/{gap.readable_bytes} blocked issue; verified "
          f"route via {location!r} reached {complete.logical}/{complete.readable_bytes}; native "
          "1020 rejected obsolete admission; accepted occupancy survived protection change, "
          "timeout and wrong completion until exact simulated Worker acknowledgement", flush=True)
