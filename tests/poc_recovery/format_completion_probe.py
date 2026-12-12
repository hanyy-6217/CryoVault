"""AT-036: an unknown FDB completion for an already consumed format permit."""

from dataclasses import dataclass, replace
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import CONFLICT, Probe, commit

PERMITTED = b"PERMITTED"
EXECUTING = b"EXECUTING"
COMPLETE = b"COMPLETE"
UNKNOWN = 1021
TRIALS = 160
MAX_BATCHES = 4


class Rejected(Exception):
    pass


@dataclass(frozen=True)
class Format:
    operation: bytes
    volume: bytes
    old: int
    new: int
    owner_epoch: int
    stop_epoch: int

    def identity(self):
        return tuples.pack((self.operation, self.volume, self.old, self.new, self.owner_epoch, self.stop_epoch))

    def old_guard(self):
        return tuples.pack((b"LOCKED_FOR_FORMAT", self.operation, self.owner_epoch, self.stop_epoch))

    def new_guard(self):
        return tuples.pack((b"ACTIVE", self.owner_epoch, self.stop_epoch))


A = Format(b"format-a", b"volume-a", 4, 5, 7, 8)
B = Format(b"format-b", b"volume-b", 4, 5, 7, 8)


def media_records(fmt):
    return (("label", fmt.volume), ("index", b"clean-empty-index"), ("marker", fmt.identity()))


def verified_media(media, fmt):
    expected = media_records(fmt)
    try:
        values = tuple((media / name).read_bytes() for name, _ in expected)
    except FileNotFoundError as error:
        raise Rejected("media proof incomplete") from error
    if values != tuple(value for _, value in expected):
        raise Rejected("observed media identity changed")
    return sha256(tuples.pack(values)).digest()


def simulated_media(root, fmt):
    # Separate scratch records model an already completed media operation
    # with a verified label, index and marker after remount.
    media = root / fmt.volume.decode()
    media.mkdir()
    for name, identity in media_records(fmt):
        (media / name).write_bytes(identity)
    return media


class FormatProbe(Probe):
    def operation(self, fmt):
        return self.key("format-op", fmt.operation)

    def volume(self, fmt):
        return self.key("vol-cur", fmt.volume)

    def guard(self, fmt, generation):
        return self.key("guard", fmt.volume, generation)

    def effect(self, fmt):
        return self.key("simulated-format-command", fmt.operation)

    def proof(self, fmt):
        return self.key("verified-marker", fmt.operation)

    def confirmed(self, fmt):
        return self.key("confirmation-identity", fmt.operation)

    def seed(self, fmt, proof):
        tr = self.transaction()
        tr[self.volume(fmt)] = tuples.pack((fmt.old,))
        tr[self.guard(fmt, fmt.old)] = fmt.old_guard()
        tr[self.operation(fmt)] = tuples.pack((PERMITTED, fmt.identity()))
        commit(tr)
        commit(self.prepare_dispatch(fmt))
        self.db[self.proof(fmt)] = tuples.pack((fmt.identity(), proof))

    def prepare_dispatch(self, fmt):
        tr = self.transaction()
        if (tr[self.volume(fmt)].value != tuples.pack((fmt.old,))
                or tr[self.guard(fmt, fmt.old)].value != fmt.old_guard()
                or tr[self.operation(fmt)].value != tuples.pack((PERMITTED, fmt.identity()))
                or tr[self.effect(fmt)].value is not None):
            return None
        tr[self.operation(fmt)] = tuples.pack((EXECUTING, fmt.identity()))
        tr[self.effect(fmt)] = fmt.identity()
        return tr

    def prepare_complete(self, fmt, proof):
        tr = self.transaction()
        expected = tuples.pack((fmt.identity(), proof))
        executing = tuples.pack((EXECUTING, fmt.identity()))
        completed = tuples.pack((COMPLETE, expected))
        current = tr[self.operation(fmt)].value
        if fmt.new != fmt.old + 1 or current not in (executing, completed):
            raise Rejected("format identity changed")
        if (tr[self.proof(fmt)].value != expected or tr[self.effect(fmt)].value != fmt.identity()):
            raise Rejected("marker or command identity changed")
        if current == completed:
            if (tr[self.volume(fmt)].value != tuples.pack((fmt.new,))
                    or tr[self.guard(fmt, fmt.new)].value != fmt.new_guard()
                    or tr[self.guard(fmt, fmt.old)].value != b"RETIRED"
                    or tr[self.confirmed(fmt)].value != expected):
                raise Rejected("completion receipt disagrees with authority")
            return None
        if (tr[self.volume(fmt)].value != tuples.pack((fmt.old,))
                or tr[self.guard(fmt, fmt.old)].value != fmt.old_guard()
                or tr[self.guard(fmt, fmt.new)].value is not None
                or tr[self.confirmed(fmt)].value is not None):
            raise Rejected("pending operation disagrees with authority")
        tr[self.operation(fmt)] = completed
        tr[self.volume(fmt)] = tuples.pack((fmt.new,))
        tr[self.guard(fmt, fmt.old)] = b"RETIRED"
        tr[self.guard(fmt, fmt.new)] = fmt.new_guard()
        tr[self.confirmed(fmt)] = expected
        event_key = tuples.pack_with_versionstamp(
            self.prefix + ("format-confirmed", tuples.Versionstamp.incomplete(), fmt.operation))
        tr.set_versionstamped_key(event_key, expected)
        return tr

    def snapshot(self, fmt):
        tr = self.transaction()
        keys = (self.operation(fmt), self.volume(fmt), self.guard(fmt, fmt.old),
                self.guard(fmt, fmt.new), self.confirmed(fmt), self.effect(fmt), self.proof(fmt))
        return tuple(tr[key].value for key in keys)

    def events(self):
        events = tuples.range(self.prefix + ("format-confirmed",))
        return [(tuples.unpack(row.key)[-1], row.value)
                for row in self.db.get_range(events.start, events.stop)]


def expected(fmt, proof, completed):
    identity = fmt.identity()
    verified = tuples.pack((identity, proof))
    if completed:
        return (tuples.pack((COMPLETE, verified)), tuples.pack((fmt.new,)), b"RETIRED",
                fmt.new_guard(), verified, identity, verified)
    return (tuples.pack((EXECUTING, identity)), tuples.pack((fmt.old,)), fmt.old_guard(),
            None, None, identity, verified)


def reject(callback):
    try:
        callback()
    except Rejected:
        return
    raise AssertionError("a changed format proof or identity was accepted")


def assert_replay(probe, a_proof, b_proof):
    assert probe.prepare_complete(A, a_proof) is None
    assert probe.prepare_complete(B, b_proof) is None
    assert probe.prepare_dispatch(A) is None and probe.prepare_dispatch(B) is None
    for changed in (replace(A, volume=B.volume), replace(A, new=A.new + 1),
                    replace(A, owner_epoch=A.owner_epoch + 1), replace(A, stop_epoch=A.stop_epoch + 1)):
        reject(lambda: probe.prepare_complete(changed, a_proof))
        assert probe.prepare_dispatch(changed) is None
    reject(lambda: probe.prepare_complete(A, b_proof))
    assert probe.snapshot(A) == expected(A, a_proof, True)
    assert probe.snapshot(B) == expected(B, b_proof, True)
    assert dict(probe.events()) == {A.operation: expected(A, a_proof, True)[4],
                                    B.operation: expected(B, b_proof, True)[4]}
    assert len(probe.events()) == 2


def deterministic(db, a_proof, b_proof):
    probe = FormatProbe(db, "format-completion-independent")
    probe.seed(A, a_proof)
    probe.seed(B, b_proof)
    reject(lambda: probe.prepare_complete(replace(A, volume=B.volume), b_proof))
    assert probe.events() == []
    pending_a, pending_b = probe.prepare_complete(A, a_proof), probe.prepare_complete(B, b_proof)
    commit(pending_b)
    assert probe.snapshot(A) == expected(A, a_proof, False)
    commit(pending_a)
    assert [operation for operation, _ in probe.events()] == [B.operation, A.operation]
    assert_replay(probe, a_proof, b_proof)

    # Artificial partial authority states cannot be produced by the successful
    # transaction, but must be diagnosed if encountered during reconciliation.
    for key, bad in ((probe.volume(A), tuples.pack((A.old,))),
                     (probe.volume(A), tuples.pack((A.new + 1,))),
                     (probe.confirmed(A), None)):
        actual = db[key]
        if bad is None:
            del db[key]
        else:
            db[key] = bad
        reject(lambda: probe.prepare_complete(A, a_proof))
        assert probe.prepare_dispatch(A) is None
        db[key] = actual
    assert_replay(probe, a_proof, b_proof)
    print("AT-036 two volumes: independent native commits; cross-volume/epoch/marker replay "
          "and inconsistent completion authority refused; one simulated command and event per volume",
          flush=True)


def native_client(cluster_file, first):
    if not re.fullmatch(r"cryovault:poc4@127\.0\.0\.1:\d+\n", Path(cluster_file).read_text()):
        raise ValueError("expected a disposable loopback cluster")
    fdb.api_version(740)
    fdb.options.set_client_buggify_section_activated_probability(100)
    fdb.options.set_client_buggify_section_fired_probability(25)
    fdb.options.set_client_buggify_enable()
    db = fdb.open(cluster_file)
    errors = {}
    for index in range(first, first + TRIALS):
        probe = FormatProbe(db, f"format-completion-native-{index}")
        try:
            identity, proof = tuples.unpack(db[probe.proof(A)])
            assert identity == A.identity()
            pending = probe.prepare_complete(A, proof)
        except fdb.FDBError:
            continue
        try:
            commit(pending)
        except fdb.FDBError as error:
            errors[index] = error.code
    print(json.dumps(errors))


def reconcile(probe, a_proof, b_proof):
    current = probe.snapshot(A)
    completed = current[4] is not None
    assert current == expected(A, a_proof, completed)
    assert probe.snapshot(B) == expected(B, b_proof, False)
    assert probe.prepare_dispatch(A) is None and probe.prepare_dispatch(B) is None
    if not completed:
        retry = probe.prepare_complete(A, a_proof)
        if retry is not None:
            try:
                commit(retry)
            except fdb.FDBError as error:
                assert error.code == CONFLICT
    assert probe.snapshot(A) == expected(A, a_proof, True)
    assert probe.snapshot(B) == expected(B, b_proof, False)
    assert probe.events() == [(A.operation, expected(A, a_proof, True)[4])]
    commit(probe.prepare_complete(B, b_proof))
    assert_replay(probe, a_proof, b_proof)
    return "committed" if completed else "not-yet-visible"


def exercise(db, server):
    with tempfile.TemporaryDirectory(prefix="cryovault-format-proof-") as path:
        root = Path(path)
        a_media, b_media = simulated_media(root, A), simulated_media(root, B)
        a_proof, b_proof = verified_media(a_media, A), verified_media(b_media, B)
        marker = a_media / "marker"
        marker.write_bytes((b_media / "marker").read_bytes())
        reject(lambda: verified_media(a_media, A))
        marker.write_bytes(A.identity())
        assert verified_media(a_media, A) == a_proof
        deterministic(db, a_proof, b_proof)
        cluster_file = server.args[server.args.index("-C") + 1]
        observed = {"committed": 0, "not-yet-visible": 0}
        for batch in range(MAX_BATCHES):
            first = batch * TRIALS
            for index in range(first, first + TRIALS):
                probe = FormatProbe(db, f"format-completion-native-{index}")
                probe.seed(A, a_proof)
                probe.seed(B, b_proof)
            output = subprocess.check_output(
                [sys.executable, "-m", __spec__.name, cluster_file, str(first)], text=True, timeout=90)
            for index, error in json.loads(output).items():
                if error == UNKNOWN:
                    probe = FormatProbe(db, f"format-completion-native-{index}")
                    observed[reconcile(probe, a_proof, b_proof)] += 1
            if all(observed.values()):
                break
        assert all(observed.values()), f"native format completion outcomes incomplete: {observed}"
        print(f"AT-036 native {UNKNOWN} completion at first reconciliation read: {observed} "
              f"over {batch + 1} batches of {TRIALS}; one event per volume, no repeated simulated command",
              flush=True)


if __name__ == "__main__":
    if not __debug__ or len(sys.argv) != 3:
        raise SystemExit("expected a disposable cluster file and sample start")
    native_client(sys.argv[1], int(sys.argv[2]))
