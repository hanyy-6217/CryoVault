"""CR4-002: native unknown Staging claim and isolated backend deletion recovery."""

from dataclasses import dataclass, replace
from hashlib import sha256
import errno
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
from unittest.mock import patch

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import commit, expect_conflict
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
    owner_epoch: int = 1

    def identity(self):
        return tuples.pack((self.blob, self.generation, self.operation, self.owner, self.owner_epoch))


CLAIM = Ticket()
OTHER_OWNER = replace(CLAIM, owner=b"worker-b", owner_epoch=2)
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
        self.policy = self.flow.key("backend-policy", "staging", BLOB)
        self.claim_policy = self.flow.key("collection-policy", "staging", BLOB)
        self.backend_identity = self.flow.key("backend-identity", "staging", BLOB)
        self.started = self.flow.key("collection-started", "staging", BLOB)

    def payload(self, ticket):
        return self.root / f"generation-{ticket.generation}"

    def backend_receipt(self, ticket):
        return self.root / ("removed-" + sha256(ticket.identity()).hexdigest())

    def capture_path(self, ticket):
        return self.root / ("capture-" + sha256(ticket.identity()).hexdigest())

    def seed(self, *, shared=False):
        self.root.mkdir()
        self.payload(CLAIM).write_bytes(BODY)
        parent = self.root.stat()
        identity = self.payload(CLAIM).stat()
        self.flow.database[self.backend_identity] = tuples.pack(
            (parent.st_dev, parent.st_ino, identity.st_dev, identity.st_ino)
        )
        self.flow.database[self.policy] = tuples.pack((1, False))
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
        if (ticket.blob != BLOB or not ticket.owner or ticket.owner_epoch != 1
                or tr[self.generation].value != tuples.pack((ticket.generation,))
                or tr[self.ticket].value is not None):
            return None
        if not self.bind_policy(tr):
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

    def bind_policy(self, tr):
        policy = tr[self.policy].value
        _, hold = tuples.unpack(policy)
        if hold:
            return False
        tr[self.claim_policy] = policy
        return True

    def prepare_policy_change(self, hold):
        tr = self.flow.transaction()
        if tr[self.started].value is not None and tr[self.result].value is None:
            return None
        epoch, _ = tuples.unpack(tr[self.policy].value)
        tr[self.policy] = tuples.pack((epoch + 1, hold))
        return tr

    def prepare_takeover(self, original, successor):
        tr = self.flow.transaction()
        if (not self.owns(original, tr) or tr[self.started].value is not None
                or not successor.owner or successor.owner == original.owner
                or successor != replace(original, owner=successor.owner, owner_epoch=original.owner_epoch + 1)
                or not self.bind_policy(tr)):
            return None
        tr[self.ticket] = successor.identity()
        return tr

    def prepare_execution(self, ticket):
        tr = self.flow.transaction()
        if not self.owns(ticket, tr) or tr[self.started].value is not None:
            return None
        policy = tr[self.policy].value
        _, hold = tuples.unpack(policy)
        backend = tr[self.backend_identity].value
        if (hold or policy != tr[self.claim_policy].value or not backend
                or self.flow.has_reference_prefix(tr, ("ref", "staging", ticket.blob))
                or self.flow.has_collection_dependency(tr, "staging", ticket.blob)):
            return None
        accepted = tuples.pack((ticket.identity(), policy, backend))
        tr[self.started] = accepted
        return tr, accepted

    @staticmethod
    def open_regular(directory, name):
        try:
            fd = os.open(name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=directory)
        except OSError as error:
            if error.errno in (errno.ENOENT, errno.ELOOP):
                return None, None
            raise
        stream = os.fdopen(fd, "rb")
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            stream.close()
            return None, None
        return stream, info

    def open_backend(self, expected):
        try:
            directory = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        except OSError as error:
            if error.errno in (errno.ENOENT, errno.ENOTDIR, errno.ELOOP):
                return None
            raise
        info = os.fstat(directory)
        if (info.st_dev, info.st_ino) != expected:
            os.close(directory)
            return None
        return directory

    @staticmethod
    def entry_exists(directory, name):
        try:
            os.stat(name, dir_fd=directory, follow_symlinks=False)
        except FileNotFoundError:
            return False
        return True

    def verified_receipt(self, ticket, accepted):
        _, _, backend = tuples.unpack(accepted)
        directory = self.open_backend(tuples.unpack(backend)[:2])
        if directory is None:
            return False
        try:
            if (self.entry_exists(directory, self.payload(ticket).name)
                    or self.entry_exists(directory, self.capture_path(ticket).name)):
                return False
            receipt, _ = self.open_regular(directory, self.backend_receipt(ticket).name)
            if receipt is None:
                return False
            with receipt:
                return receipt.read(len(accepted) + 1) == accepted
        finally:
            os.close(directory)

    def matches_payload(self, directory, name, ticket, expected):
        source, info = self.open_regular(directory, name)
        if source is None:
            return False
        with source:
            return ((info.st_dev, info.st_ino) == expected
                    and sha256(source.read(len(BODY) + 1)).hexdigest() == ticket.blob)

    def execute_local_removal(self, ticket, accepted):
        _, _, packed_backend = tuples.unpack(accepted)
        backend = tuples.unpack(packed_backend)
        directory = self.open_backend(backend[:2])
        if directory is None:
            return "unknown"
        source = self.payload(ticket).name
        receipt = self.backend_receipt(ticket).name
        capture = self.capture_path(ticket).name
        try:
            if (self.entry_exists(directory, receipt)
                    or not self.matches_payload(directory, source, ticket, backend[2:])):
                return "unknown"
            try:
                os.mkdir(capture, 0o700, dir_fd=directory)
            except FileExistsError:
                return "unknown"
            isolated = os.open(capture, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
            try:
                try:
                    os.rename(source, "payload", src_dir_fd=directory, dst_dir_fd=isolated)
                except FileNotFoundError:
                    return "unknown"
                os.fsync(isolated)
                os.fsync(directory)
                # Check the object actually captured by rename before destroying it.
                if not self.matches_payload(isolated, "payload", ticket, backend[2:]):
                    return "unknown"
                os.unlink("payload", dir_fd=isolated)
                os.fsync(isolated)
            finally:
                os.close(isolated)
            os.rmdir(capture, dir_fd=directory)
            os.fsync(directory)
            flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
            with os.fdopen(os.open(receipt, flags, 0o600, dir_fd=directory), "wb") as result:
                result.write(accepted)
                result.flush()
                os.fsync(result.fileno())
            os.fsync(directory)
            return "removed" if self.verified_receipt(ticket, accepted) else "unknown"
        finally:
            os.close(directory)

    def remove(self, ticket, *, accept=commit):
        tr = self.flow.transaction()
        if not self.owns(ticket, tr):
            return "denied"
        accepted = tr[self.started].value
        if accepted is not None:
            return "replayed" if self.verified_receipt(ticket, accepted) else "unknown"
        pending = self.prepare_execution(ticket)
        if pending is None:
            return "denied"
        authorization, accepted = pending
        try:
            accept(authorization)
        except fdb.FDBError as error:
            if error.code != UNKNOWN:
                raise
            # If acceptance itself is unknown, never send a backend command.
            return "unknown"
        return self.execute_local_removal(ticket, accepted)

    def prepare_complete(self, ticket):
        tr = self.flow.transaction()
        accepted = tr[self.started].value
        if not self.owns(ticket, tr) or accepted is None or not self.verified_receipt(ticket, accepted):
            return None
        if tuples.unpack(accepted)[0] != ticket.identity():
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
    assert collector.backend_receipt(CLAIM).read_bytes() == collector.flow.database[collector.started]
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
    accepted, _ = ambiguous.prepare_execution(CLAIM)
    commit(accepted)
    ambiguous.payload(CLAIM).unlink()
    assert ambiguous.remove(CLAIM) == "unknown" and ambiguous.prepare_complete(CLAIM) is None
    assert ambiguous.owns(CLAIM) and ambiguous.state()[-1] is None
    print("AT-050 Staging: shared holder blocked both collectors; native 1020 fenced competing "
          "claim and completion; exact owner/operation/generation only; worker exited after "
          "scratch unlink, another completed it; missing backend proof stayed isolated", flush=True)


def exercise_execution_fences(db, root):
    counts = {"policy_first": 0, "takeover_first": 0, "execution_first": 0}
    for index in range(20):
        policy = Collector(db, root, f"execution-policy-{index}")
        policy.seed()
        commit(policy.prepare(CLAIM))
        pending, _ = policy.prepare_execution(CLAIM)
        commit(policy.prepare_policy_change(True))
        expect_conflict(pending)
        assert policy.remove(CLAIM) == "denied"
        assert policy.prepare_takeover(CLAIM, OTHER_OWNER) is None
        commit(policy.prepare_policy_change(False))
        assert policy.remove(CLAIM) == "denied"
        assert policy.payload(CLAIM).read_bytes() == BODY and not policy.backend_receipt(CLAIM).exists()
        counts["policy_first"] += 1

        takeover = Collector(db, root, f"execution-takeover-{index}")
        takeover.seed()
        commit(takeover.prepare(CLAIM))
        pending, _ = takeover.prepare_execution(CLAIM)
        assert takeover.prepare_takeover(CLAIM, replace(OTHER_OWNER, owner_epoch=1)) is None
        commit(takeover.prepare_takeover(CLAIM, OTHER_OWNER))
        expect_conflict(pending)
        assert takeover.remove(CLAIM) == "denied" and takeover.prepare_complete(CLAIM) is None
        assert takeover.payload(OTHER_OWNER).read_bytes() == BODY
        assert takeover.remove(OTHER_OWNER) == "removed"
        receipt = takeover.backend_receipt(OTHER_OWNER)
        receipt_identity = receipt.stat()
        assert takeover.remove(OTHER_OWNER) == "replayed"
        assert os.path.samestat(receipt_identity, receipt.stat())
        commit(takeover.prepare_complete(OTHER_OWNER))
        assert takeover.flow.database[takeover.result] == OTHER_OWNER.identity()
        assert takeover.prepare_complete(OTHER_OWNER) is None
        counts["takeover_first"] += 1

        uncertain = Collector(db, root, f"execution-unknown-{index}")
        uncertain.seed()
        commit(uncertain.prepare(CLAIM))
        pending_policy = uncertain.prepare_policy_change(True)
        pending_owner = uncertain.prepare_takeover(CLAIM, OTHER_OWNER)

        def lose_acceptance_reply(tr):
            commit(tr)
            raise fdb.FDBError(UNKNOWN)

        assert uncertain.remove(CLAIM, accept=lose_acceptance_reply) == "unknown"
        expect_conflict(pending_policy)
        expect_conflict(pending_owner)
        assert uncertain.prepare_policy_change(True) is None
        assert uncertain.prepare_takeover(CLAIM, OTHER_OWNER) is None
        # Even if bytes are present, accepted-and-unconfirmed forbids reissuing.
        assert uncertain.remove(CLAIM) == "unknown" and uncertain.prepare_complete(CLAIM) is None
        assert uncertain.payload(CLAIM).read_bytes() == BODY and not uncertain.backend_receipt(CLAIM).exists()
        counts["execution_first"] += 1

    reloaded = Collector(db, root, "execution-recovered-dependency")
    reloaded.seed()
    commit(reloaded.prepare(CLAIM))
    prepared, _ = reloaded.prepare_execution(CLAIM)
    # Restore a persisted dependency after claim, as in replay of authority.
    dependency = reloaded.flow.key("shared-dependency", BLOB, b"restore-checkpoint")
    db[dependency] = tuples.pack((2,))
    expect_conflict(prepared)
    assert reloaded.remove(CLAIM) == "denied"
    assert reloaded.payload(CLAIM).read_bytes() == BODY and db[reloaded.started] is None

    swapped = Collector(db, root, "execution-replaced-inode")
    swapped.seed()
    commit(swapped.prepare(CLAIM))
    payload = swapped.payload(CLAIM)
    original = payload.with_suffix(".original")
    payload.rename(original)
    payload.write_bytes(BODY)
    assert swapped.remove(CLAIM) == "unknown" and swapped.prepare_complete(CLAIM) is None
    assert payload.read_bytes() == original.read_bytes() == BODY
    forged = Collector(db, root, "execution-untrusted-receipt")
    forged.seed()
    commit(forged.prepare(CLAIM))
    pending, receipt = forged.prepare_execution(CLAIM)
    commit(pending)
    forged.payload(CLAIM).unlink()
    alternate_receipt = forged.root / "other-receipt"
    alternate_receipt.write_bytes(receipt)
    forged.backend_receipt(CLAIM).symlink_to(alternate_receipt)
    assert forged.remove(CLAIM) == "unknown" and forged.prepare_complete(CLAIM) is None

    print(json.dumps({**counts, "replaced_same_digest_inode_preserved": True, "symlink_receipt_rejected": True,
                      "recovered_dependency_blocked": True, "acceptance_response_lost_no_backend_reissue": True}, sort_keys=True), flush=True)


def exercise_backend_capture(db, root):
    raced = Collector(db, root, "execution-publish-after-check")
    raced.seed()
    commit(raced.prepare(CLAIM))
    original = raced.root / "original"
    live = raced.payload(CLAIM)
    original_inode = live.stat().st_ino
    replacement = raced.root / "newly-published"
    replacement.write_bytes(BODY)
    replacement_inode = replacement.stat().st_ino
    check = raced.matches_payload

    def publish_after_check(directory, name, ticket, expected):
        matched = check(directory, name, ticket, expected)
        if name == live.name:
            assert matched
            live.rename(original)
            replacement.rename(live)
        return matched

    with patch.object(raced, "matches_payload", side_effect=publish_after_check):
        assert raced.remove(CLAIM) == "unknown"
    captured = raced.capture_path(CLAIM) / "payload"
    assert original.stat().st_ino == original_inode and captured.stat().st_ino == replacement_inode
    assert original.read_bytes() == captured.read_bytes() == BODY
    reopened = Collector(db, root, "execution-publish-after-check")
    assert reopened.remove(CLAIM) == "unknown" and reopened.prepare_complete(CLAIM) is None
    assert captured.stat().st_ino == replacement_inode and not reopened.backend_receipt(CLAIM).exists()

    rebound = Collector(db, root, "execution-rebound-directory")
    rebound.seed()
    commit(rebound.prepare(CLAIM))
    previous = rebound.root.with_suffix(".previous")
    rebound.root.rename(previous)
    rebound.root.mkdir()
    same = rebound.payload(CLAIM)
    (previous / same.name).rename(same)
    assert rebound.remove(CLAIM) == "unknown" and rebound.prepare_complete(CLAIM) is None
    assert same.read_bytes() == BODY and not rebound.capture_path(CLAIM).exists()
    print("AT-050 Staging: publication between identity check and capture preserved both inodes; "
          "reopen issued no deletion; a rebound backend directory could not reuse the original inode", flush=True)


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
    exercise_execution_fences(db, root)
    exercise_backend_capture(db, root)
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
