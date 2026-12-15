"""CR4-001 failure injection against disposable, loopback-only FoundationDB."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import json
from pathlib import Path
import random
import re
import signal
import subprocess
import sys
from threading import Barrier

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import (
    ACTIVE, COMMITTED, CONFLICT, PENDING, SEALED, Probe, commit, expect_conflict, local_cluster,
)

PREPARING = b"PREPARING"
TIMED_OUT = 1031
TOO_LARGE = 2101
UNKNOWN = 1021
NATIVE_FAULT_CASES = 160
MAX_NATIVE_BATCHES = 5
PLAN = ((b"version", 0, 100, 0, 4096, b"hash"),
        (b"version", 1, 100, 4096, 4096, b"hash2"))


def equal_fdb_error(future, code):
    try:
        future.wait()
    except fdb.FDBError as error:
        assert error.code == code, (error.code, code)
    else:
        raise AssertionError(f"expected FDB error {code}")


def inject_outage(db, server):
    probe = Probe(db, "publish-outage")
    probe.begin_attempt()
    fingerprint = probe.key("fingerprint")
    db[fingerprint] = b"immutable-request"

    def reconcile(expected, timeout):
        tr = probe.transaction()
        tr.options.set_timeout(timeout)
        if tr[fingerprint].value != expected:
            return "conflict"
        state, attempt, _ = tuples.unpack(tr[probe.key("archive")].value)
        if state == COMMITTED and tr[probe.key("bnd", attempt)].value == COMMITTED:
            return attempt
        return "pending"

    publish = probe.prepared_publish(b"A", 1)
    publish.options.set_timeout(750)
    server.send_signal(signal.SIGSTOP)
    try:
        equal_fdb_error(publish.commit(), TIMED_OUT)
        try:
            reconcile(b"immutable-request", 250)
        except fdb.FDBError as error:
            assert error.code == TIMED_OUT
        else:
            raise AssertionError("expected reconciliation to time out on stopped server")
    finally:
        server.send_signal(signal.SIGCONT)

    outcome = reconcile(b"immutable-request", 4000)
    if outcome == "pending":
        retry = probe.prepared_publish(b"A", 1)
        if retry != b"A":
            try:
                commit(retry)
            except fdb.FDBError as error:
                assert error.code == 1020
    assert reconcile(b"immutable-request", 4000) == b"A"
    assert reconcile(b"changed-request", 4000) == "conflict"
    assert db[probe.key("vol_ref", 0, b"A")] == b"media-01"
    assert [event.value for event in probe.events()] == [b"A"]
    print(f"P4-03: stopped isolated FDB during commit and reconciliation; both returned "
          f"{TIMED_OUT}; first recovered read={outcome!r}, one winner and event", flush=True)


def native_fault_client(cluster_file, first):
    if not re.fullmatch(r"cryovault:poc4@127\.0\.0\.1:\d+\n", Path(cluster_file).read_text()):
        raise ValueError("expected a disposable, loopback-only POC cluster")
    fdb.api_version(740)
    fdb.options.set_client_buggify_section_activated_probability(100)
    fdb.options.set_client_buggify_section_fired_probability(25)
    fdb.options.set_client_buggify_enable()
    db = fdb.open(cluster_file)
    outcomes = {}
    for index in range(first, first + NATIVE_FAULT_CASES):
        probe = Probe(db, f"native-unknown-{index}")
        try:
            commit(probe.prepared_publish(b"A", 1))
        except fdb.FDBError as error:
            outcomes[index] = error.code
    print(json.dumps(outcomes))


def publication_observation(probe, tr):
    state, attempt, epoch = tuples.unpack(tr[probe.key("archive")].value)
    assert (attempt, epoch) == (b"A", 1)
    bundle = tr[probe.key("bnd", attempt)].value
    events = tuples.range(probe.prefix + ("event",))
    values = [row.value for row in tr.get_range(events.start, events.stop)]
    assert tr[probe.key("vol_ref", 0, attempt)].value == b"media-01"
    assert (state, bundle, values) in ((PENDING, SEALED, []), (COMMITTED, COMMITTED, [b"A"]))
    return "committed" if state == COMMITTED else "pending"


def finish_replay(probe, retry):
    if retry != b"A":
        assert retry is not None
        try:
            commit(retry)
        except fdb.FDBError as error:
            assert error.code == CONFLICT
    assert publication_observation(probe, probe.transaction()) == "committed"


def late_original(db):
    probe = Probe(db, "native-unknown-late-original")
    probe.begin_attempt()
    original = probe.prepared_publish(b"A", 1)
    pinned = probe.transaction()
    read_version = pinned.get_read_version().wait()
    retry = probe.prepared_publish(b"A", 1)
    commit(original)
    assert original.get_committed_version() > read_version
    assert publication_observation(probe, pinned) == "pending"
    expect_conflict(retry)
    assert publication_observation(probe, probe.transaction()) == "committed"
    print("P4-03: late original committed after the pinned read and fenced the prepared retry; one event", flush=True)


def exercise_native_unknown(db, server):
    cluster_file = server.args[server.args.index("-C") + 1]
    observed = {"committed": 0, "pending": 0}
    for batch in range(MAX_NATIVE_BATCHES):
        first = batch * NATIVE_FAULT_CASES
        for index in range(first, first + NATIVE_FAULT_CASES):
            Probe(db, f"native-unknown-{index}").begin_attempt()
        result = subprocess.check_output(
            [sys.executable, "-m", "tests.poc4.fault_probe", "--native-fault-client", str(first), cluster_file],
            text=True, timeout=90,
        )
        for index, code in json.loads(result).items():
            if code != UNKNOWN:
                continue
            probe = Probe(db, f"native-unknown-{index}")
            outcome = publication_observation(probe, probe.transaction())
            observed[outcome] += 1
            if outcome == "pending":
                finish_replay(probe, probe.prepared_publish(b"A", 1))
        print(f"P4-03: native FDB {UNKNOWN} after batch {batch + 1}: {observed}", flush=True)
        if all(observed.values()):
            break
    assert all(observed.values()), f"native publication coverage incomplete after {MAX_NATIVE_BATCHES} batches: {observed}"


def batch_keys(probe, attempt, number, row):
    version, chunk, lba, offset, *_ = row
    return (probe.key("batch", attempt, number),
            probe.key("chk", attempt, version, 0, chunk),
            probe.key("t_idx", "test-media", 1, lba, offset, attempt, version, 0, chunk))


def batch_status(tr, probe, attempt, number, row):
    payload = tuples.pack(row)
    observed = [future.value for future in (tr[key] for key in batch_keys(probe, attempt, number, row))]
    if all(value is None for value in observed):
        return "missing"
    return "confirmed" if observed == [payload] * len(observed) else "mismatch"


def bind_attempt_fences(probe, tr, attempt):
    for volume in probe.volumes:
        admission = probe.key("attempt-fence", attempt, volume)
        live = tr[probe.key("fence", volume)].value
        assert live and tr[admission].value is None
        assert tr[probe.key("guard", volume)].value == ACTIVE
        assert tr[probe.key("vol_ref", volume, attempt)].value == b"media-01"
        tr[admission] = live


def attempt_fences_match(probe, tr, attempt):
    for volume in probe.volumes:
        bound = tr[probe.key("attempt-fence", attempt, volume)].value
        if (not bound or tr[probe.key("fence", volume)].value != bound
                or tr[probe.key("guard", volume)].value != ACTIVE
                or tr[probe.key("vol_ref", volume, attempt)].value != b"media-01"):
            return False
    return True


def try_batch(probe, attempt, epoch, number, row):
    if not 0 <= number < len(PLAN) or row != PLAN[number]:
        return None
    tr = probe.transaction()
    if tr[probe.key("archive")].value != tuples.pack((PENDING, attempt, epoch)):
        return None
    if tr[probe.key("bnd", attempt)].value != PREPARING:
        return None
    if not attempt_fences_match(probe, tr, attempt):
        return None
    status = batch_status(tr, probe, attempt, number, row)
    if status != "missing":
        return "replayed" if status == "confirmed" else None
    payload = tuples.pack(row)
    for key in batch_keys(probe, attempt, number, row):
        tr[key] = payload
    return tr


def seal(probe, attempt, epoch, receipts):
    tr = probe.transaction()
    if tr[probe.key("archive")].value != tuples.pack((PENDING, attempt, epoch)):
        return None
    if tr[probe.key("bnd", attempt)].value != PREPARING:
        return None
    if set(receipts) != set(probe.volumes) or not attempt_fences_match(probe, tr, attempt):
        return None
    if any(batch_status(tr, probe, attempt, number, row) != "confirmed" for number, row in enumerate(PLAN)):
        return None
    for volume, expected in expected_receipts(tr, probe, attempt, epoch).items():
        if expected[3] is None or receipts[volume] != expected:
            return None
        tr[probe.key("sealed-fence", attempt, volume)] = expected[3]
    tr[probe.key("seal-proof", attempt)] = seal_proof(probe, receipts)
    tr[probe.key("bnd", attempt)] = SEALED
    return tr


def seal_proof(probe, receipts):
    return tuples.pack(tuple(receipts[volume] for volume in probe.volumes))


def expected_receipts(tr, probe, attempt, epoch):
    digest = sha256(b"".join(map(tuples.pack, PLAN))).digest()
    return {volume: (attempt, epoch, volume, tr[probe.key("fence", volume)].value,
                     b"synced", digest, len(PLAN), sum(row[4] for row in PLAN)) for volume in probe.volumes}


def prepared_media_publish(probe, attempt, epoch):
    tr = probe.prepared_publish(attempt, epoch)
    if tr is None or isinstance(tr, bytes):
        return tr
    if not attempt_fences_match(probe, tr, attempt):
        return None
    receipts = expected_receipts(tr, probe, attempt, epoch)
    if tr[probe.key("seal-proof", attempt)].value != seal_proof(probe, receipts):
        return None
    for volume, receipt in receipts.items():
        if receipt[3] is None or tr[probe.key("sealed-fence", attempt, volume)].value != receipt[3]:
            return None
    return tr


def exercise_batches_and_receipts(db):
    probe = Probe(db, "batches-receipts", 2)
    probe.begin_attempt()
    tr = probe.transaction()
    tr[probe.key("bnd", b"A")] = PREPARING
    for volume in probe.volumes:
        tr[probe.key("fence", volume)] = b"drive-9/media-generation-1/owner-1"
    bind_attempt_fences(probe, tr, b"A")
    commit(tr)
    digest = sha256(b"".join(map(tuples.pack, PLAN))).digest()
    good = {v: (b"A", 1, v, db[probe.key("fence", v)], b"synced", digest, 2, 8192)
            for v in probe.volumes}
    commit(try_batch(probe, b"A", 1, 0, PLAN[0]))
    assert try_batch(probe, b"A", 1, 0, PLAN[0]) == "replayed"
    assert try_batch(probe, b"A", 1, 0, PLAN[1]) is None
    assert seal(probe, b"A", 1, good) is None
    for field, corrupt in enumerate((b"other-version", 0, 200, 0, 8192, b"wrong-checksum")):
        actual = list(PLAN[1])
        actual[field] = corrupt
        assert try_batch(probe, b"A", 1, 1, tuple(actual)) is None
        assert db[probe.key("batch", b"A", 1)] is None
    delayed = try_batch(probe, b"A", 1, 1, PLAN[1])
    commit(try_batch(probe, b"A", 1, 1, PLAN[1]))
    assert seal(probe, b"A", 1, {0: good[0]}) is None
    for field, corrupt in enumerate((b"other-attempt", 2, 9, b"old-owner", b"unknown",
                                      b"incorrect-manifest", 1, 4096)):
        receipt = list(good[1])
        receipt[field] = corrupt
        assert seal(probe, b"A", 1, {0: good[0], 1: tuple(receipt)}) is None
        assert not probe.events()
    commit(seal(probe, b"A", 1, good))
    expect_conflict(delayed)
    assert try_batch(probe, b"A", 1, 0, PLAN[0]) is None
    late_publish = prepared_media_publish(probe, b"A", 1)
    db[probe.key("fence", 1)] = b"drive-9/media-generation-1/owner-2"
    expect_conflict(late_publish)
    assert prepared_media_publish(probe, b"A", 1) is None
    assert not probe.events()

    takeover = probe.prepared_takeover()
    takeover[probe.key("bnd", b"B")] = PREPARING
    bind_attempt_fences(probe, takeover, b"B")
    commit(takeover)
    for n, row in enumerate(PLAN):
        assert try_batch(probe, b"A", 1, n, row) is None
        commit(try_batch(probe, b"B", 2, n, row))
    for attempt in (b"A", b"B"):
        for row in PLAN:
            version, chunk, lba, offset, *_ = row
            key = probe.key("t_idx", "test-media", 1, lba, offset, attempt, version, 0, chunk)
            assert db[key] == tuples.pack(row)
    receipts = {v: (b"B", 2, v, db[probe.key("fence", v)], b"synced", digest, 2, 8192)
                for v in probe.volumes}
    commit(seal(probe, b"B", 2, receipts))
    assert [db[probe.key("sealed-fence", b"B", v)] for v in probe.volumes] == [
        receipts[v][3] for v in probe.volumes
    ]
    commit(prepared_media_publish(probe, b"B", 2))
    assert prepared_media_publish(probe, b"B", 2) == b"B"
    assert [event.value for event in probe.events()] == [b"B"]
    print("P4-02/04/12: replay, conflicting/missing batch, six invalid manifest fields, late write, eight "
          "bad receipt fields, missing volume and stale device fence; B reused A's coordinates", flush=True)


def prepared_slot(probe, version, owner):
    tr = probe.transaction()
    slot = probe.key("slot", version, 0)
    if tr[slot].value is not None:
        return None
    tr[slot] = owner
    return tr


def exercise_overwrite(db):
    for reverse in (False, True):
        for run in range(20):
            name = f"overwrite-{int(reverse)}-{run}"
            ns = Probe(db, name)
            versions = [Probe(db, f"{name}-{v}") for v in ("old", "new")]
            for label, probe in zip((b"old", b"new"), versions):
                tr = ns.transaction()
                tr[ns.key("ns_cur")] = label
                tr[ns.key("ns_ver", label)] = b"staging"
                commit(tr)
                probe.begin_attempt()
                probe.prewrite(1)
                win = prepared_slot(ns, label, b"intended")
                lose = prepared_slot(ns, label, b"other")
                commit(win)
                expect_conflict(lose)
            for probe in (versions[::-1] if reverse else versions):
                commit(probe.prepared_publish(b"A", 1))
                tr = ns.transaction()
                assert tr[ns.key("ns_cur")].value == b"new"
                for label in (b"old", b"new"):
                    assert tr[ns.key("ns_ver", label)].value == b"staging"
                    assert tr[ns.key("slot", label, 0)].value == b"intended"
            assert all(probe.locations([0]) == [b"member"] for probe in versions)
    print("P4-05: 20 trials per publish order; current version stays new; both historical "
          "and current positions resolve; competing slot claims conflict", flush=True)


def exercise_budget(db):
    probe = Probe(db, "byte-budget", 16)
    probe.begin_attempt()
    for volume in probe.volumes:
        db[probe.key("vol_ref", volume, b"A")] = b"media-01"
    keys = [probe.key("max-sample", b"A", i, b"K" * 9200) for i in range(6)]
    batch = probe.transaction()
    batch.options.set_size_limit(256 * 1024)
    for key in keys:
        batch[key] = b"V" * 90000
    assert batch.get_approximate_size().wait() > 256 * 1024
    equal_fdb_error(batch.commit(), TOO_LARGE)
    assert all(db[key] is None for key in keys)
    for start in range(0, len(keys), 2):
        smaller = probe.transaction()
        smaller.options.set_size_limit(256 * 1024)
        for key in keys[start:start + 2]:
            smaller[key] = b"V" * 90000
        assert smaller.get_approximate_size().wait() <= 256 * 1024
        commit(smaller)
    assert probe.locations([0]) == [None] and not probe.events()
    print("P4-09: oversized batch returned FDB 2101, zero partial writes; six 9 KiB "
          "keys/90,000-byte values accepted in three batches without publication", flush=True)


def seeded_races(db):
    for seed in range(10):
        probe = Probe(db, f"seeded-publish-gc-{seed}")
        probe.begin_attempt()
        probe.prewrite(1)
        barrier = Barrier(4)

        def contender(name):
            if name == "publish":
                action = probe.prepared_publish(b"A", 1)
            elif name == "takeover":
                action = probe.prepared_takeover()
            else:
                action = probe.transaction()
                assert action[probe.key("guard", 0)].value == ACTIVE
                action[probe.key("guard", 0)] = b"DRAINING"
            barrier.wait(timeout=5)
            try:
                commit(action)
                return name, "committed"
            except fdb.FDBError as error:
                assert error.code == 1020
                return name, "conflict"

        order = ["publish", "takeover", "drain"]
        random.Random(seed).shuffle(order)
        with ThreadPoolExecutor(max_workers=3) as pool:
            jobs = [pool.submit(contender, name) for name in order]
            barrier.wait(timeout=5)
            outcomes = dict(job.result() for job in jobs)
        if outcomes["publish"] == "committed":
            assert outcomes["takeover"] == "conflict"
            assert probe.locations([0]) == [b"member"]
        else:
            assert outcomes["takeover"] == "committed" or outcomes["drain"] == "committed"
            assert probe.locations([0]) == [None]
        assert len(probe.events()) == int(outcomes["publish"] == "committed")
        print(f"P4 seeded concurrency {seed}: {outcomes}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release_dir", type=Path)
    parser.add_argument("--native-fault-client", type=int, metavar="FIRST", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if not __debug__:
        parser.error("the probe requires enabled assertions")
    if args.native_fault_client is not None:
        native_fault_client(str(args.release_dir), args.native_fault_client)
        return
    fdb.api_version(740)
    with local_cluster(args.release_dir.resolve(), with_process=True) as (db, server):
        inject_outage(db, server)
        late_original(db)
        exercise_native_unknown(db, server)
        exercise_batches_and_receipts(db)
        exercise_overwrite(db)
        exercise_budget(db)
        seeded_races(db)


if __name__ == "__main__":
    main()
