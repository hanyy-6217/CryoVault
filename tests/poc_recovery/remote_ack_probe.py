"""P4-14 receipt delivery and trim boundaries on two disposable FDBs."""

from hashlib import sha256
import json
from pathlib import Path
import re
import signal
import subprocess
import sys

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import CONFLICT, Probe, commit, expect_conflict
from tests.poc_recovery.reconciliation_report import receipt_fields

CHECKPOINT = 10
FIRST_END = 18
NEXT_END = 25
NOW = 100
UNKNOWN = 1021
NATIVE_CASES = 120
NATIVE_ROUNDS = 3
PREFIX_SCAN_LIMIT = 64
CONSUMERS = ("replication", "recovery")


class Stream(Probe):
    def __init__(self, db, case):
        super().__init__(db, f"remote-ack-{case}")
        self.identity = f"stream-{case}"
        self.confirmed = self.key("confirmed")
        self.cutoff = self.key("cutoff")
        self.checkpoint = self.key("checkpoint")
        self.policy = self.key("retention-policy")

    def source_seed(self, export, retain_until):
        _, end, _, _ = export
        tr = self.store_content(export)
        receipt = self.receipt(export)
        tr[self.key("export", end)] = receipt
        tr[self.key("retain-until", end)] = tuples.pack((retain_until,))
        commit(tr)

    def seed(self):
        tr = self.transaction()
        tr[self.confirmed] = tuples.pack((CHECKPOINT,))
        tr[self.cutoff] = tuples.pack((CHECKPOINT,))
        tr[self.checkpoint] = tuples.pack((CHECKPOINT,))
        tr[self.policy] = tuples.pack((1, 0))
        for name in CONSUMERS:
            tr[self.key("consumer", name)] = tuples.pack((FIRST_END,))
        tr[self.key("supported-checkpoint")] = tuples.pack((FIRST_END,))
        commit(tr)

    def checkpoint_at(self, tr):
        fields = receipt_fields(tr[self.checkpoint].value)
        if len(fields) != 1 or type(fields[0]) is not int or fields[0] < CHECKPOINT:
            return None
        return fields[0]

    def receipt(self, export):
        predecessor, end, events, _ = export
        digest = sha256(tuples.pack(events)).digest()
        return tuples.pack((self.identity, predecessor, end, len(events), digest))

    def store_content(self, export):
        predecessor, end, events, pages = export
        sequences = tuple(sequence for sequence, _ in events)
        if (not sequences or sequences[-1] != end or sequences[0] <= predecessor or
                tuple(sorted(set(sequences))) != sequences):
            return None
        referenced = {(sequence, page_id) for sequence, event in events
                      for page_id in tuples.unpack(event)[1]}
        if (len(pages) != len({(sequence, page_id) for sequence, page_id, _ in pages}) or
                any((sequence, page_id) not in referenced or sha256(body).digest() != page_id
                    for sequence, page_id, body in pages)):
            return None
        tr = self.transaction()
        checkpoint = self.checkpoint_at(tr)
        if checkpoint is None or predecessor < checkpoint:
            return None
        confirmed = tuples.unpack(tr[self.confirmed].value)[0]
        if predecessor < confirmed < end:
            return None
        incoming = [(self.key("offered", end), self.receipt(export))]
        incoming.extend((self.key("event", sequence), event) for sequence, event in events)
        incoming.extend((self.key("manifest", sequence, digest), body) for sequence, digest, body in pages)
        for key, value in incoming:
            existing = tr[key].value
            if existing is None and end > confirmed:
                tr[key] = value
            elif existing != value:
                return None
        return tr

    def range_rows(self, tr, predecessor, end):
        return tuple((tuples.unpack(row.key)[-1], row.value)
                     for row in tr.get_range(self.key("event", predecessor + 1),
                                             self.key("event", end + 1)))

    def verified_rows(self, tr, receipt):
        _, predecessor, end, count, digest = tuples.unpack(receipt)
        events = self.range_rows(tr, predecessor, end)
        if (len(events) != count or not events or events[-1][0] != end or
                sha256(tuples.pack(events)).digest() != digest):
            return None
        return events

    def verified_content(self, tr, receipt):
        events = self.verified_rows(tr, receipt)
        if events is None:
            return False
        for sequence, event in events:
            _, page_ids = tuples.unpack(event)
            for page_id in page_ids:
                body = tr[self.key("manifest", sequence, page_id)].value
                if body is None or sha256(body).digest() != page_id:
                    return False
        return True

    def verified_target_prefix(self, tr, end, *, limit=PREFIX_SCAN_LIMIT):
        # This disposable fixture retains a small bounded receipt chain. The
        # production protocol requires a supported checkpoint and retained proof.
        previous = self.checkpoint_at(tr)
        if previous is None or end < previous:
            return False
        span = tr.get_range(self.key("receipt", previous + 1), self.key("receipt", end + 1),
                            limit=limit + 1)
        for index, row in enumerate(span):
            try:
                identity, predecessor, boundary, _, _ = tuples.unpack(row.value)
            except (TypeError, ValueError):
                return False
            if (index >= limit or identity != self.identity or predecessor != previous or
                    row.key != self.key("receipt", boundary) or
                    tr[self.key("offered", boundary)].value != row.value or
                    not self.verified_content(tr, row.value)):
                return False
            previous = boundary
        return previous == end

    def target_receipt(self, expected, *, timeout=None):
        tr = self.transaction()
        if timeout is not None:
            tr.options.set_timeout(timeout)
        return self.target_receipt_at(tr, expected)

    def target_receipt_at(self, tr, expected):
        _, _, end, _, _ = tuples.unpack(expected)
        checkpoint = self.checkpoint_at(tr)
        if checkpoint is None or end <= checkpoint:
            return None
        confirmed = tuples.unpack(tr[self.confirmed].value)[0]
        if (confirmed < end or tr[self.key("receipt", end)].value != expected or
                not self.verified_target_prefix(tr, end)):
            return None
        return expected

    def prepare_target_confirmation(self, receipt):
        stream, predecessor, end, _, _ = tuples.unpack(receipt)
        tr = self.transaction()
        if stream != self.identity or tr[self.key("offered", end)].value != receipt:
            return None
        marker = self.key("receipt", end)
        if (tr[marker].value is not None or tr[self.confirmed].value != tuples.pack((predecessor,)) or
                not self.verified_target_prefix(tr, predecessor, limit=PREFIX_SCAN_LIMIT - 1) or
                not self.verified_content(tr, receipt)):
            return None
        tr[marker] = receipt
        tr[self.confirmed] = tuples.pack((end,))
        return tr

    def accept_source_confirmation(self, receipt):
        _, _, end, _, _ = tuples.unpack(receipt)
        return self.prepare_source_confirmation(
            self.transaction(), receipt, self.confirmed, self.key("receipt", end))

    def prepare_source_confirmation(self, tr, receipt, watermark, marker):
        stream, predecessor, end, _, _ = tuples.unpack(receipt)
        if stream != self.identity or tr[self.key("export", end)].value != receipt:
            return None
        if tr[marker].value is not None or tr[watermark].value != tuples.pack((predecessor,)):
            return None
        tr[marker] = receipt
        tr[watermark] = tuples.pack((end,))
        return tr

    def prepare_trim(self, end, expected_policy):
        return self.prepare_scoped_trim(
            self.transaction(), end, expected_policy, self.confirmed, self.key("receipt", end))

    def prepare_scoped_trim(self, tr, end, expected_policy, watermark, marker):
        receipt = tr[self.key("export", end)].value
        if receipt is None or tr[marker].value != receipt:
            return None
        _, predecessor, _, _, _ = tuples.unpack(receipt)
        if tr[self.cutoff].value != tuples.pack((predecessor,)):
            return None
        guards = (watermark, self.key("supported-checkpoint"),
                  *(self.key("consumer", name) for name in CONSUMERS))
        for key in guards:
            progress = tr[key].value
            if progress is None or tuples.unpack(progress)[0] < end:
                return None
        policy = tr[self.policy].value
        if policy is None or tuples.unpack(policy)[0] != expected_policy:
            return None
        _, extra_hold = tuples.unpack(policy)
        retain_until = tuples.unpack(tr[self.key("retain-until", end)].value)[0]
        if NOW < retain_until + extra_hold:
            return None
        events = self.verified_rows(tr, receipt)
        if events is None:
            return None
        for sequence, record in events:
            _, page_ids = tuples.unpack(record)
            for page_id in page_ids:
                del tr[self.key("manifest", sequence, page_id)]
            del tr[self.key("event", sequence)]
        tr[self.cutoff] = tuples.pack((end,))
        return tr

    def snapshot_content(self, export):
        _, _, events, pages = export
        tr = self.transaction()
        return ([tr[self.key("event", sequence)].value for sequence, _ in events],
                [tr[self.key("manifest", sequence, digest)].value for sequence, digest, _ in pages])


def exported(predecessor, *entries):
    events = []
    pages = []
    for sequence, action, *bodies in entries:
        page_ids = tuple(sha256(body).digest() for body in bodies)
        events.append((sequence, tuples.pack((action, page_ids))))
        pages.extend((sequence, digest, body) for digest, body in zip(page_ids, bodies))
    return predecessor, entries[-1][0], tuple(events), tuple(pages)


FIRST = exported(CHECKPOINT, (13, "retire:old", b"first", b"second"), (FIRST_END, "archive:new", b"third"))
NEXT = exported(FIRST_END, (NEXT_END, "migrate:new", b"later-page"))


def assert_intact(stream, export):
    _, _, events, pages = export
    assert stream.snapshot_content(export) == ([data for _, data in events], [page for _, _, page in pages])


def assert_trimmed(source, target):
    assert source.db[source.cutoff] == tuples.pack((FIRST_END,))
    events, pages = source.snapshot_content(FIRST)
    assert events and pages and all(item is None for item in (*events, *pages))
    assert_intact(source, NEXT)
    assert_intact(target, FIRST)


def deterministic(source_db, target_db):
    source = Stream(source_db, "delivery")
    target = Stream(target_db, "delivery")
    source.seed()
    target.seed()
    source.source_seed(FIRST, retain_until=85)
    source.source_seed(NEXT, retain_until=110)
    later_receipt = target.receipt(NEXT)
    commit(target.store_content(NEXT))
    assert target.prepare_target_confirmation(later_receipt) is None

    receipt = target.receipt(FIRST)
    cache = target.store_content(FIRST)
    sequence, digest, body = FIRST[-1][1]
    page_key = target.key("manifest", sequence, digest)
    del cache[page_key]
    commit(cache)
    assert target.prepare_target_confirmation(receipt) is None
    target.db[page_key] = b"tampered"
    assert target.prepare_target_confirmation(receipt) is None
    target.db[page_key] = body
    interrupted = target.prepare_target_confirmation(receipt)
    interrupted.cancel()
    assert target.db[target.key("receipt", FIRST_END)] is None
    assert target.db[target.confirmed] == tuples.pack((CHECKPOINT,))
    assert_intact(target, FIRST)
    assert source.prepare_trim(FIRST_END, 1) is None
    assert_intact(source, FIRST)

    commit(target.prepare_target_confirmation(receipt))
    target = Stream(target_db, "delivery")
    target_receipt = target.target_receipt(receipt)
    assert target_receipt == receipt
    assert target.db[target.confirmed] == tuples.pack((FIRST_END,))
    assert target.prepare_target_confirmation(receipt) is None
    stream, previous, end, count, digest = tuples.unpack(receipt)
    for wrong in (("foreign", previous, end, count, digest),
                  (stream, previous - 1, end, count, digest),
                  (stream, previous, end, count + 1, digest),
                  (stream, previous, end, count, bytes(32))):
        assert source.accept_source_confirmation(tuples.pack(wrong)) is None

    interrupted = source.accept_source_confirmation(target_receipt)
    interrupted.cancel()
    assert source.db[source.key("receipt", FIRST_END)] is None
    assert source.db[source.confirmed] == tuples.pack((CHECKPOINT,))
    assert source.prepare_trim(FIRST_END, 1) is None
    assert_intact(source, FIRST)

    source = Stream(source_db, "delivery")
    commit(source.accept_source_confirmation(target_receipt))
    assert source.accept_source_confirmation(target_receipt) is None
    assert source.db[source.key("receipt", FIRST_END)] == target_receipt
    for guard in (source.key("consumer", "recovery"), source.key("supported-checkpoint")):
        source.db[guard] = tuples.pack((CHECKPOINT,))
        assert source.prepare_trim(FIRST_END, 1) is None
        assert_intact(source, FIRST)
        source.db[guard] = tuples.pack((FIRST_END,))

    stale_trim = source.prepare_trim(FIRST_END, 1)
    source.db[source.policy] = tuples.pack((2, 30))
    expect_conflict(stale_trim)
    assert source.prepare_trim(FIRST_END, 1) is None
    assert source.prepare_trim(FIRST_END, 2) is None
    assert_intact(source, FIRST)
    source.db[source.policy] = tuples.pack((3, 0))
    unexpected = source.key("event", 15)
    source.db[unexpected] = b"not part of the acknowledged export"
    assert source.prepare_trim(FIRST_END, 3) is None
    assert source.db[unexpected] == b"not part of the acknowledged export"
    assert_intact(source, FIRST)
    del source.db[unexpected]
    commit(source.prepare_trim(FIRST_END, 3))
    assert_trimmed(source, target)
    assert source.accept_source_confirmation(target_receipt) is None
    assert source.prepare_trim(FIRST_END, 3) is None
    print("P4-14: incomplete target, durable target/source acknowledgement absent, "
          "receipt identity mismatch, consumer/checkpoint lag, a retention-policy race and "
          "an unexpected stream row blocked trim; eligible trim removed exactly two events "
          "and three pages", flush=True)


def reconnect_integrity(source_db, target_db, target_server):
    source = Stream(source_db, "reconnect-integrity")
    target = Stream(target_db, "reconnect-integrity")
    source.seed()
    target.seed()
    source.source_seed(FIRST, retain_until=85)
    source.source_seed(NEXT, retain_until=110)
    first, next_receipt = target.receipt(FIRST), target.receipt(NEXT)
    commit(target.store_content(FIRST))
    commit(target.store_content(NEXT))
    changed_offer = exported(CHECKPOINT, (13, "archive:old", b"first", b"second"),
                             (FIRST_END, "archive:new", b"third"))
    assert target.store_content(changed_offer) is None
    crossing = exported(13, (FIRST_END, "archive:new", b"third"), (20, "retire:new", b"crossing"))
    pending_crossing = target.store_content(crossing)
    assert pending_crossing is not None
    commit(target.prepare_target_confirmation(first))
    expect_conflict(pending_crossing)
    assert target.store_content(crossing) is None and target.store_content(changed_offer) is None
    commit(target.store_content(FIRST))  # An exact duplicate remains harmless.
    assert target.target_receipt(first) == first
    assert_intact(target, FIRST)

    # The target already committed its receipt, but its response never got
    # to the source. Reopening a receipt read during the outage must fail.
    target_server.send_signal(signal.SIGSTOP)
    try:
        try:
            target.target_receipt(first, timeout=250)
        except fdb.FDBError as error:
            assert error.code == 1031
        else:
            raise AssertionError("receipt query succeeded during independent target outage")
        assert source.prepare_trim(FIRST_END, 1) is None
        assert_intact(source, FIRST)
    finally:
        target_server.send_signal(signal.SIGCONT)

    target = Stream(target_db, "reconnect-integrity")
    assert target.target_receipt(first) == first
    stale_next = target.prepare_target_confirmation(next_receipt)
    assert stale_next is not None
    sequence, digest, original = FIRST[-1][0]
    damaged = target.key("manifest", sequence, digest)
    del target.db[damaged]
    expect_conflict(stale_next)
    assert target.db[target.key("receipt", FIRST_END)] == first
    assert target.db[target.confirmed] == tuples.pack((FIRST_END,))
    assert target.target_receipt(first) is None
    assert target.prepare_target_confirmation(next_receipt) is None
    assert target.store_content(FIRST) is None  # Replay cannot silently repair a confirmed range.
    assert target.db[target.key("receipt", NEXT_END)] is None
    assert source.db[source.confirmed] == tuples.pack((CHECKPOINT,))
    assert source.prepare_trim(FIRST_END, 1) is None
    assert_intact(source, FIRST)

    # Deliberate isolated repair with the held source evidence.
    target.db[damaged] = original
    delivered = target.target_receipt(first)
    assert delivered == first
    commit(source.accept_source_confirmation(delivered))
    commit(target.prepare_target_confirmation(next_receipt))
    delivered = target.target_receipt(next_receipt)
    assert delivered == next_receipt
    commit(source.accept_source_confirmation(delivered))
    commit(source.prepare_trim(FIRST_END, 1))
    assert_trimmed(source, target)
    assert_intact(target, NEXT)
    print(json.dumps({"target_outage": 1031, "crossing_offer_conflict": 1020,
                      "stale_confirmation_conflict": 1020, "confirmed_while_damaged": FIRST_END,
                      "source_while_damaged": CHECKPOINT, "source_after_repair": NEXT_END,
                      "trimmed_through": FIRST_END}, sort_keys=True), flush=True)


def native_case(index, phase):
    return f"native-{index}" if phase == "source" else f"native-target-{index}"


def native_client(source_file, target_file, start, phase="source"):
    for cluster_file in (source_file, target_file):
        if not re.fullmatch(r"cryovault:poc4@127\.0\.0\.1:\d+\n", Path(cluster_file).read_text()):
            raise ValueError("expected two disposable loopback clusters")
    if Path(source_file).read_text() == Path(target_file).read_text():
        raise ValueError("expected distinct source and target clusters")
    fdb.api_version(740)
    fdb.options.set_client_buggify_section_activated_probability(100)
    fdb.options.set_client_buggify_section_fired_probability(25)
    fdb.options.set_client_buggify_enable()
    source_db, target_db = fdb.open(source_file), fdb.open(target_file)
    errors = {}
    for index in range(start, start + NATIVE_CASES):
        case = native_case(index, phase)
        source, target = Stream(source_db, case), Stream(target_db, case)
        try:
            if phase == "target":
                tr = target.prepare_target_confirmation(target.receipt(FIRST))
            else:
                receipt = target.target_receipt(target.receipt(FIRST))
                assert receipt is not None
                tr = source.accept_source_confirmation(receipt)
        except fdb.FDBError:
            continue
        assert tr is not None, (phase, case)
        try:
            commit(tr)
        except fdb.FDBError as error:
            errors[index] = error.code
    print(json.dumps(errors))


def cluster_file(server):
    return server.args[server.args.index("-C") + 1]


def confirmation_present(stream, expected, *, target=False):
    tr = stream.transaction()
    _, _, end, _, _ = tuples.unpack(expected)
    marker = tr[stream.key("receipt", end)].value
    assert marker is None or marker == expected
    assert tr[stream.confirmed].value == tuples.pack((end if marker else CHECKPOINT,))
    if target and marker is not None:
        assert stream.target_receipt_at(tr, expected) == expected
    return marker is not None


def reconcile_confirmation(stream, receipt, present, *, target=False):
    if not present:
        prepare = stream.prepare_target_confirmation if target else stream.accept_source_confirmation
        retry = prepare(receipt)
        if retry is not None:
            try:
                commit(retry)
            except fdb.FDBError as error:
                # Only an identical late commit may win this race. The
                # independent receipt check below must still succeed.
                assert error.code == CONFLICT
    assert confirmation_present(stream, receipt, target=target)


def sample_unknown(source_db, source_server, target_db, target_server, observed, start, phase):
    for index in range(start, start + NATIVE_CASES):
        case = native_case(index, phase)
        source, target = Stream(source_db, case), Stream(target_db, case)
        source.seed()
        target.seed()
        source.source_seed(FIRST, retain_until=85)
        source.source_seed(NEXT, retain_until=110)
        commit(target.store_content(FIRST))
        if phase == "target":
            commit(target.store_content(NEXT))
            assert target.prepare_target_confirmation(target.receipt(NEXT)) is None
        else:
            commit(target.prepare_target_confirmation(target.receipt(FIRST)))
    output = subprocess.check_output(
        [sys.executable, "-m", __spec__.name, cluster_file(source_server), cluster_file(target_server), str(start), phase],
        text=True, timeout=120,
    )
    errors = json.loads(output)
    for index in range(start, start + NATIVE_CASES):
        case = native_case(index, phase)
        source, target = Stream(source_db, case), Stream(target_db, case)
        expected = target.receipt(FIRST)
        if phase == "target":
            present = confirmation_present(target, expected, target=True)
            if errors.get(str(index)) == UNKNOWN:
                observed["committed" if present else "uncommitted"] += 1
            assert not confirmation_present(source, expected)
            assert source.prepare_trim(FIRST_END, 1) is None
            assert_intact(source, FIRST)
            assert target.db[target.key("receipt", NEXT_END)] is None
            reconcile_confirmation(target, expected, present, target=True)
            assert target.prepare_target_confirmation(expected) is None

        receipt = target.target_receipt(target.receipt(FIRST))
        assert receipt == expected
        present = confirmation_present(source, receipt)
        assert_intact(source, FIRST)
        if phase == "source" and errors.get(str(index)) == UNKNOWN:
            observed["committed" if present else "uncommitted"] += 1
        if not present:
            assert source.prepare_trim(FIRST_END, 1) is None
        reconcile_confirmation(source, receipt, present)
        assert source.accept_source_confirmation(receipt) is None
        assert source.db[source.key("receipt", FIRST_END)] == receipt
        commit(source.prepare_trim(FIRST_END, 1))
        assert_trimmed(source, target)
        if phase == "target":
            assert_intact(target, NEXT)


def exercise_unknown(source_db, source_server, target_db, target_server):
    for phase in ("target", "source"):
        observed = {"committed": 0, "uncommitted": 0}
        attempts = 0
        while attempts < NATIVE_CASES * NATIVE_ROUNDS and not all(observed.values()):
            sample_unknown(source_db, source_server, target_db, target_server, observed, attempts, phase)
            attempts += NATIVE_CASES
        assert all(observed.values()), (phase, attempts, observed)
        print(f"P4-14 native {UNKNOWN}, {attempts} {phase}-ack attempts: {observed}; "
              "durable target receipt reconciled, zero early source trims, exact scoped cleanup", flush=True)


if __name__ == "__main__":
    if not __debug__ or len(sys.argv) not in (4, 5):
        raise SystemExit("expected disposable source and target cluster files and fault-client offset and phase")
    source_file, target_file, offset = sys.argv[1:4]
    phase = sys.argv[4] if len(sys.argv) == 5 else "source"
    start = int(offset)
    if start not in range(0, NATIVE_CASES * NATIVE_ROUNDS, NATIVE_CASES):
        raise SystemExit("invalid fault-client offset")
    if phase not in ("source", "target"):
        raise SystemExit("invalid confirmation fault phase")
    native_client(source_file, target_file, start, phase)
