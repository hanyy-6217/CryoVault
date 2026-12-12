"""CR4-002: native unknown Staging claim and isolated backend deletion recovery."""

from dataclasses import dataclass, replace
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess
import sys

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import commit, expect_conflict
from tests.poc_s3.s3_flow import save_exclusive
from tests.poc_versions.s3_version_probe import DATA, SOURCES, VersionFlow

UNKNOWN = 1021
TRIALS = 160
MAX_BATCHES = 4
BODY = b"isolated shared staging bytes"
BLOB = sha256(BODY).hexdigest()
NAME = "retiring"
HOLDER = "independent"


@dataclass(frozen=True)
class Ticket:
    blob: str = BLOB
    generation: int = 1
    operation: bytes = b"collect"
    owner: bytes = b"worker-a"

    def identity(self):
        return tuples.pack((self.blob, self.generation, self.operation, self.owner))


CLAIM = Ticket()
OTHER_OWNER = replace(CLAIM, owner=b"worker-b")
OTHER_OPERATION = replace(CLAIM, operation=b"another-operation")
OTHER_GENERATION = replace(CLAIM, generation=2)


class Collector:
    def __init__(self, db, root, case):
        self.flow = VersionFlow(db, root, f"stage-claim-{case}", "mock-tape")
        self.root = root / f"stage-claim-{case}"
        self.guard = self.flow.key("source", "staging", BLOB)
        self.operation = self.flow.key("collection", "staging", BLOB)
        self.generation = self.flow.key("source-generation", "staging", BLOB)
        self.ticket = self.flow.key("collection-ticket", "staging", BLOB)
        self.result = self.flow.key("collection-complete", "staging", BLOB)

    def payload(self, ticket):
        return self.root / f"generation-{ticket.generation}"

    def backend_receipt(self, ticket):
        return self.root / ("removed-" + sha256(ticket.identity()).hexdigest())

    def seed(self, *, shared=False):
        self.root.mkdir()
        self.payload(CLAIM).write_bytes(BODY)
        self.flow.database[self.generation] = tuples.pack((CLAIM.generation,))
        self.flow.database[self.flow.key("policy")] = b"policy-1"
        assert self.flow.add(NAME, BODY) == "1"
        if shared:
            assert self.flow.add(HOLDER, BODY) == "1"
        self.flow.retire(NAME, "1", "retire-target", 60)

    def prepare(self, ticket):
        tr = self.flow.prepare_claim("staging", ticket.blob, ticket.operation)
        if tr is None or tr == "replayed":
            return None
        if (ticket.blob != BLOB or tr[self.generation].value != tuples.pack((ticket.generation,))
                or tr[self.ticket].value is not None):
            return None
        tr[self.ticket] = ticket.identity()
        return tr

    def state(self, tr=None):
        if tr is None:
            tr = self.flow.transaction()
        return tuple(tr[key].value for key in
                     (self.guard, self.operation, self.generation, self.ticket, self.result))

    def owns(self, ticket, tr=None):
        return self.state(tr) == (b"CLAIMED", ticket.operation, tuples.pack((ticket.generation,)),
                                  ticket.identity(), None)

    def remove(self, ticket):
        # Only this isolated backend mutates its generation paths. An absent
        # payload without a matching durable backend receipt stays unresolved.
        if not self.owns(ticket):
            return "denied"
        receipt = self.backend_receipt(ticket)
        payload = self.payload(ticket)
        if receipt.exists():
            return "replayed" if receipt.read_bytes() == ticket.identity() and not payload.exists() else "unknown"
        if not payload.exists() or sha256(payload.read_bytes()).hexdigest() != ticket.blob:
            return "unknown"
        payload.unlink()
        save_exclusive(receipt, ticket.identity(), durable=True)
        return "removed"

    def prepare_complete(self, ticket):
        tr = self.flow.transaction()
        receipt = self.backend_receipt(ticket)
        if (not self.owns(ticket, tr) or self.payload(ticket).exists() or not receipt.exists()
                or receipt.read_bytes() != ticket.identity()):
            return None
        tr[self.result] = ticket.identity()
        return tr


def blocked_before_claim(collector):
    assert collector.state() == (b"ACTIVE", None, tuples.pack((CLAIM.generation,)), None, None)
    assert collector.remove(CLAIM) == "denied"
    assert collector.payload(CLAIM).read_bytes() == BODY
    assert not collector.backend_receipt(CLAIM).exists()


def assert_authorized(collector):
    for bad in (OTHER_OWNER, OTHER_OPERATION, OTHER_GENERATION):
        assert collector.remove(bad) == "denied"
        assert collector.prepare_complete(bad) is None
    assert collector.owns(CLAIM)
    assert collector.prepare_complete(CLAIM) is None


def assert_removed(collector):
    assert not collector.payload(CLAIM).exists()
    assert collector.backend_receipt(CLAIM).read_bytes() == CLAIM.identity()
    assert collector.state()[-1] is None


def resumed_completion(collector):
    assert collector.remove(CLAIM) == "replayed"
    interrupted = collector.prepare_complete(CLAIM)
    interrupted.cancel()
    assert collector.state()[-1] is None
    competing = collector.prepare_complete(CLAIM)
    commit(collector.prepare_complete(CLAIM))
    expect_conflict(competing)
    assert collector.state()[-1] == CLAIM.identity()
    assert collector.prepare_complete(CLAIM) is None
    assert collector.remove(CLAIM) == "denied"


def deterministic(db, root, cluster_file):
    case = "shared"
    collector = Collector(db, root, case)
    collector.seed(shared=True)
    flow = collector.flow
    assert flow.read(HOLDER, "1") == (DATA, "1", BODY)
    assert collector.prepare(CLAIM) is None
    for source in SOURCES:
        assert flow.prepare_claim(source, BLOB, b"collect") is None
    blocked_before_claim(collector)

    flow.retire(HOLDER, "1", "retire-independent-holder", 60)
    collector.prepare(CLAIM).cancel()
    blocked_before_claim(collector)
    assert collector.prepare(OTHER_GENERATION) is None
    claim, competitor = collector.prepare(CLAIM), collector.prepare(OTHER_OPERATION)
    commit(claim)
    expect_conflict(competitor)
    assert collector.prepare(OTHER_OPERATION) is None

    # Same-content generation two is a separate backend identity and must survive.
    collector.payload(OTHER_GENERATION).write_bytes(BODY)
    assert_authorized(collector)
    output = subprocess.check_output(
        [sys.executable, "-m", __spec__.name, "--scratch-remove", cluster_file, str(root)],
        text=True, timeout=15,
    )
    assert output.strip() == "removed"
    assert_removed(collector)
    restored = Collector(db, root, case)
    resumed_completion(restored)
    assert restored.payload(OTHER_GENERATION).read_bytes() == BODY
    assert flow.database[flow.key("source", "tape", BLOB)] == b"ACTIVE"
    assert flow.database[flow.key("collection", "tape", BLOB)] is None

    ambiguous = Collector(db, root, "unconfirmed-backend")
    ambiguous.seed()
    commit(ambiguous.prepare(CLAIM))
    ambiguous.payload(CLAIM).unlink()
    assert ambiguous.remove(CLAIM) == "unknown" and ambiguous.prepare_complete(CLAIM) is None
    assert ambiguous.owns(CLAIM) and ambiguous.state()[-1] is None
    print("AT-050 Staging: shared holder blocked both collectors; native 1020 fenced competing "
          "claim and completion; exact owner/operation/generation only; worker exited after "
          "scratch unlink, another completed it; missing backend proof stayed isolated", flush=True)


def require_loopback(cluster_file):
    if not re.fullmatch(r"cryovault:poc4@127\.0\.0\.1:\d+\n", Path(cluster_file).read_text()):
        raise ValueError("expected a disposable loopback cluster")


def scratch_worker(cluster_file, root):
    require_loopback(cluster_file)
    if not root.name.startswith("cryovault-version-retry-"):
        raise ValueError("expected the lifecycle probe's scratch root")
    fdb.api_version(740)
    print(Collector(fdb.open(cluster_file), root, "shared").remove(CLAIM))


def native_client(cluster_file, root, first):
    require_loopback(cluster_file)
    fdb.api_version(740)
    fdb.options.set_client_buggify_section_activated_probability(100)
    fdb.options.set_client_buggify_section_fired_probability(25)
    fdb.options.set_client_buggify_enable()
    db = fdb.open(cluster_file)
    results = {}
    for index in range(first, first + TRIALS):
        collector = Collector(db, root, f"native-{index}")
        try:
            tr = collector.prepare(CLAIM)
        except fdb.FDBError:
            continue
        try:
            commit(tr)
        except fdb.FDBError as error:
            results[index] = error.code
    print(json.dumps(results))


def exercise(db, root, server):
    cluster_file = server.args[server.args.index("-C") + 1]
    deterministic(db, root, cluster_file)
    outcomes = {"committed": 0, "uncommitted": 0}
    for batch in range(MAX_BATCHES):
        first = batch * TRIALS
        for index in range(first, first + TRIALS):
            Collector(db, root, f"native-{index}").seed()
        output = subprocess.check_output(
            [sys.executable, "-m", __spec__.name, cluster_file, str(root), str(first)],
            text=True, timeout=90,
        )
        for index, error in json.loads(output).items():
            if error != UNKNOWN:
                continue
            # A fresh FDB client resolves the actual outcome before touching payload.
            collector = Collector(db, root, f"native-{index}")
            assert collector.payload(CLAIM).read_bytes() == BODY
            assert not collector.backend_receipt(CLAIM).exists()
            if collector.owns(CLAIM):
                outcomes["committed"] += 1
                assert collector.prepare(CLAIM) is None
            else:
                outcomes["uncommitted"] += 1
                blocked_before_claim(collector)
                commit(collector.prepare(CLAIM))
            assert_authorized(collector)
            assert collector.remove(CLAIM) == "removed"
            assert_removed(collector)
            resumed_completion(Collector(db, root, f"native-{index}"))
        if all(outcomes.values()):
            break
    assert all(outcomes.values()), f"native fault coverage incomplete after {batch + 1} batches: {outcomes}"
    print(f"AT-050 native {UNKNOWN} Staging claim outcomes: {outcomes} over {batch + 1} batches "
          f"of {TRIALS}; every unknown resolved before a single scratch removal", flush=True)


if __name__ == "__main__":
    if not __debug__ or len(sys.argv) != 4:
        raise SystemExit("expected disposable cluster, scratch root and native start index")
    if sys.argv[1] == "--scratch-remove":
        scratch_worker(sys.argv[2], Path(sys.argv[3]))
    else:
        native_client(sys.argv[1], Path(sys.argv[2]), int(sys.argv[3]))
