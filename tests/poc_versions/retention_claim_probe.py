"""AT-050: a new physical retention dependency fences both FDB collection paths."""

from hashlib import sha256

import fdb.tuple as tuples

from tests.poc4.fdb_probe import commit, expect_conflict
from tests.poc_versions.s3_version_probe import DATA, RETIRED, SOURCES, VersionFlow

NAME = "retained-object"
BODY = b"isolated old version bytes"
BLOB = sha256(BODY).hexdigest()
OPERATION = b"physical-retention-race"
POLICY = b"policy-1"


class RetainedLocation(VersionFlow):
    def policy_key(self):
        return self.key("physical-retention", BLOB)

    def dependency(self, source):
        return self.key("dependency", source, BLOB, "physical-retention")

    def token(self, source):
        return self.key("claim-policy", source, BLOB, OPERATION)

    def effect(self, source):
        return self.key("simulated-collection-ledger", source, BLOB, OPERATION)

    def seed(self):
        assert self.add(NAME, BODY) == "1"
        assert self.add(NAME, b"new current version") == "2"
        tr = self.transaction()
        tr[self.key("policy")] = POLICY
        tr[self.policy_key()] = tuples.pack((1, False))
        commit(tr)
        self.retire(NAME, "1", "retire-old", 40)

    def prepare_retention(self, epoch, held):
        tr = self.transaction()
        previous, _ = tuples.unpack(tr[self.policy_key()].value)
        assert epoch == previous + 1
        tr[self.policy_key()] = tuples.pack((epoch, held))
        for source in SOURCES:
            if held:
                tr[self.dependency(source)] = tuples.pack((epoch,))
            else:
                del tr[self.dependency(source)]
        return tr

    def prepare_scoped_claim(self, source):
        tr = self.prepare_claim(source, BLOB, OPERATION)
        if tr is None or tr == "replayed":
            return None
        epoch, held = tuples.unpack(tr[self.policy_key()].value)
        if held:
            return None
        tr[self.token(source)] = tuples.pack((source, BLOB, OPERATION, epoch))
        return tr

    def prepare_authorization(self, source):
        tr = self.transaction()
        epoch, held = tuples.unpack(tr[self.policy_key()].value)
        expected = tuples.pack((source, BLOB, OPERATION, epoch))
        if (held or tr[self.dependency(source)].value is not None
                or tr[self.key("source", source, BLOB)].value != b"CLAIMED"
                or tr[self.key("collection", source, BLOB)].value != OPERATION
                or tr[self.token(source)].value != expected
                or tr[self.effect(source)].value is not None):
            return None
        # The probe records authorization/accounting only. Backend bytes stay
        # untouched so every negative branch can independently verify survival.
        amount = len(BODY) if source == "tape" else 0
        tr[self.effect(source)] = tuples.pack((expected, amount))
        return tr


def fixture(db, root, case):
    flow = RetainedLocation(db, root, case, "mock-tape")
    flow.seed()
    return flow


def retained_bytes(flow):
    assert flow.database[flow.key("body", BLOB)] == BODY
    row = flow.database[flow.key("version", NAME, "1")]
    assert tuples.unpack(row) == (RETIRED, 1, BLOB)
    assert flow.read(NAME) == (DATA, "2", b"new current version")


def blocked(flow, *, claimed):
    tr = flow.transaction()
    retained = tuples.unpack(tr[flow.policy_key()].value)
    for source in SOURCES:
        state = tr[flow.key("source", source, BLOB)].value
        receipt = tr[flow.key("collection", source, BLOB)].value
        grant = tr[flow.token(source)].value
        assert tr[flow.effect(source)].value is None
        assert tr[flow.dependency(source)].value == (tuples.pack((retained[0],)) if retained[1] else None)
        if claimed:
            assert (state, receipt, grant) == (
                b"CLAIMED", OPERATION, tuples.pack((source, BLOB, OPERATION, 1)),
            )
            assert flow.prepare_claim(source, BLOB, OPERATION) == "replayed"
        else:
            assert (state, receipt, grant) == (b"ACTIVE", None, None)
        assert flow.prepare_scoped_claim(source) is None
        assert flow.prepare_authorization(source) is None
    retained_bytes(flow)


def exercise(db, root):
    for trial in range(20):
        early = fixture(db, root, f"physical-retention-wins-{trial}")
        claims = [early.prepare_scoped_claim(source) for source in SOURCES]
        commit(early.prepare_retention(2, True))
        for pending in claims:
            expect_conflict(pending)
        blocked(early, claimed=False)

        late = fixture(db, root, f"physical-claim-wins-{trial}")
        for source in SOURCES:
            commit(late.prepare_scoped_claim(source))
        pending_effects = [late.prepare_authorization(source) for source in SOURCES]
        commit(late.prepare_retention(2, True))
        for pending in pending_effects:
            expect_conflict(pending)
        blocked(late, claimed=True)
        commit(late.prepare_retention(3, False))
        blocked(late, claimed=True)

    healthy = fixture(db, root, "retention-unchanged-control")
    for source in SOURCES:
        commit(healthy.prepare_scoped_claim(source))
        commit(healthy.prepare_authorization(source))
        assert healthy.prepare_claim(source, BLOB, OPERATION) == "replayed"
        assert healthy.prepare_authorization(source) is None
        assert tuples.unpack(healthy.database[healthy.effect(source)])[1] == (
            len(BODY) if source == "tape" else 0
        )
    retained_bytes(healthy)
    print("AT-050 physical retention: 20 trials per ordering, native 1020 fenced both claim "
          "or authorization transactions; old replay could not restore authority after hold "
          "and release; no unsafe authorization/accounting records; stable-policy control recorded once",
          flush=True)
