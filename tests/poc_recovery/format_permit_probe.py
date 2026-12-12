"""AT-047/053: model format admission on FDB using native restore evidence."""

import fdb.tuple as tuples

from tests.poc4.fdb_probe import Probe, commit, expect_conflict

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

    def token(self, tr):
        policy = tr[self.policy].value
        if policy is None:
            return None
        _, protection, hold = tuples.unpack(policy)
        if (hold or tr[self.guard].value != tuples.pack((VOLUME, CLOSED))
                or tr[self.running].value is not None or tr[self.migration].value is not None):
            return None
        evidence = tr[self.recovery].value
        if evidence is None:
            return None
        checkpoint, logical, byte_prefix, location, digest, observed_protection = tuples.unpack(evidence)
        if (checkpoint != self.checkpoint or observed_protection != protection
                or min(logical, byte_prefix) < MIGRATION
                or tr[self.location].value != tuples.pack((location, digest))):
            return None
        return tuples.pack((OPERATION, VOLUME, policy, evidence))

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
    source_db[stale.recovery] = older
    assert stale.issue() is None
    assert source_db[stale.intent] is None and source_db[stale.running] is None
    source_db[stale.recovery] = tuples.pack(
        (checkpoint - 1, complete.logical, complete.readable_bytes, location, payload_digest, 1))
    assert stale.issue() is None
    source_db[stale.recovery] = ready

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

    admitted = FormatAdmission(source_db, "command-wins", checkpoint)
    admitted.seed(location, payload_digest)
    source_db[admitted.recovery] = ready
    commit(admitted.issue())
    commit(admitted.admit())
    occupancy = source_db[admitted.running]
    assert occupancy == tuples.pack((OPERATION, VOLUME, WORKER))

    # Protection changes after acceptance. It bars every stale or new
    # submission, while completion remains tied to the admitted command.
    source_db[admitted.policy] = tuples.pack((1, 2, False))
    assert admitted.admit() is None and admitted.issue() is None
    assert admitted.dispatch_migration() is None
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
