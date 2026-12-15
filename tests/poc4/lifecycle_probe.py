"""CR4-001 lifecycle faults using FDB; physical command/receipt evidence is modeled."""

import argparse
from hashlib import sha256
from pathlib import Path

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import ACTIVE, COMMITTED, HELD, RUNNING, Probe, commit, expect_conflict, local_cluster
from tests.poc4.member_progress_probe import exercise_manifest_recovery, exercise_unknown
from tests.poc4.read_handoff_probe import exercise as exercise_read_handoff
from tests.poc_recovery.fdb_watermark_probe import exercise as exercise_remote


def exercise_retirement(db):
    probe = Probe(db, "retirement")
    probe.begin_attempt()
    probe.prewrite(1)
    commit(probe.prepared_publish(b"A", 1))
    reply = probe.key("reply")
    db[reply] = b"A"
    db[probe.key("current-version")] = b"new-version"
    del db[reply]
    deadline = 10

    def retry(now):
        if now >= deadline:
            return "expired"
        return probe.prepared_publish(b"A", 1)

    archive = probe.key("archive")
    bundle = probe.key("bnd", b"A")
    location = probe.key("loc", b"A", 0)
    committed = tuples.pack((COMMITTED, b"A", 1))
    tombstone = tuples.pack((b"EXPIRED", b"A", 1))
    blockers = {
        probe.key("placement_ref", b"A", 0): b"member",
        probe.key("read-pin", 0): RUNNING,
        probe.key("recovery-hold"): b"checkpoint",
        probe.key("vol_ref", 0, b"A"): b"media-01",
    }

    def retire(now):
        tr = probe.transaction()
        if now < deadline or tr[archive].value != committed or tr[bundle].value != COMMITTED:
            return None
        if any(tr[key].value is not None for key in blockers):
            return None
        tr[archive] = tombstone
        del tr[bundle]
        del tr[location]
        return tr

    db[probe.key("read-pin", 0)] = RUNNING
    db[probe.key("recovery-hold")] = b"checkpoint"
    published_events = [(row.key, row.value) for row in probe.events()]
    assert len(published_events) == 1
    assert retry(9) == b"A"
    assert retry(10) == "expired"
    assert retire(9) is None
    for key in blockers:
        assert db[key] == blockers[key]
        assert retire(10) is None
        assert probe.locations([0]) == [b"member"]
        del db[key]

    for key, value in blockers.items():
        stale_retire = retire(10)
        db[key] = value
        expect_conflict(stale_retire)
        assert retire(10) is None
        assert db[archive] == committed and db[bundle] == COMMITTED and db[key] == value
        assert probe.locations([0]) == [b"member"]
        del db[key]

    # Independently committed history must survive retirement of this location.
    other = Probe(db, "retirement-independent-history")
    other.begin_attempt()
    other.prewrite(1)
    commit(other.prepared_publish(b"A", 1))
    competing_retire = retire(10)
    commit(retire(10))
    expect_conflict(competing_retire)
    assert retire(10) is None and db[archive] == tombstone
    assert probe.locations([0]) == [None] and db[location] is None
    assert other.locations([0]) == [b"member"]
    assert retry(12) == "expired"
    assert not probe.prepared_takeover()
    assert [(row.key, row.value) for row in probe.events()] == published_events
    print("P4-10: cache removal and expiry; four late dependency writes and concurrent retirement "
          "caused native 1020; exact location retired, independent history and original event preserved",
          flush=True)


def exercise_drain(db):
    for take_first in (False, True):
        for run in range(20):
            probe = Probe(db, f"admission-{int(take_first)}-{run}")
            slot = probe.key("slot")
            pin = probe.key("read-pin", 0)
            fence = probe.key("device")
            command = probe.key("format-lock")
            proof = probe.key("fenced-proof")
            probe.begin_attempt()
            db[slot] = b"old"
            db[fence] = b"uuid/1/owner-1"
            acquire = probe.transaction()
            assert acquire[slot].value == b"old"
            assert acquire[probe.key("guard", 0)].value == ACTIVE
            acquire[pin] = HELD
            if take_first:
                commit(acquire)
            db[slot] = b"new"
            if not take_first:
                expect_conflict(acquire)
                assert db[pin] is None
                continue

            def dispatch(media):
                tr = probe.transaction()
                if (tr[pin].value != HELD or tr[fence].value != media or
                        tr[probe.key("guard", 0)].value != ACTIVE):
                    return None
                tr[pin] = RUNNING
                return tr

            assert dispatch(b"wrong-uuid/1/owner-1") is None
            assert dispatch(b"uuid/2/owner-1") is None
            late = dispatch(b"uuid/1/owner-1")
            commit(dispatch(b"uuid/1/owner-1"))
            probe.close_admission()
            expect_conflict(late)
            db[probe.key("lease")] = b"expired"
            del db[probe.key("vol_ref", 0, b"A")]
            db[fence] = b"uuid/1/owner-2"
            assert dispatch(b"uuid/1/owner-1") is None

            def release():
                tr = probe.transaction()
                if tr[proof].value != tr[fence].value:
                    return None
                assert tr[pin].value == RUNNING
                del tr[pin]
                return tr

            def format_lock(media):
                tr = probe.transaction()
                if (tr[probe.key("guard", 0)].value != b"DRAINING" or tr[pin].value is not None
                        or tr[fence].value != media or tr[proof].value != media
                        or tr[probe.key("vol_ref", 0, b"A")].value is not None):
                    return None
                tr[command] = media
                return tr

            assert release() is None and format_lock(db[fence]) is None
            assert db[command] is None
            db[proof] = b"uuid/1/owner-2"
            assert format_lock(db[fence]) is None
            commit(release())
            assert format_lock(b"uuid/2/owner-2") is None
            commit(format_lock(db[fence]))
            assert db[command] == b"uuid/1/owner-2"
    print("P4-07/11 model: slot race x20 per order; wrong UUID/generation, stale worker and "
          "expired lease blocked; format lock followed fenced queue proof", flush=True)


def exercise_consumption(db):
    probe = Probe(db, "consumption")
    cursor = probe.key("cursor")
    cutoff = probe.key("cutoff")
    stage = probe.key("storage-tier")
    task = probe.key("replicate", b"version", 1)
    copy_epoch = probe.key("authoritative-copy-epoch")
    event_range = tuples.range(probe.prefix + ("event",))
    pages = (b"version-copy-from-old-slot", b"version-copy-from-current-slot")
    digests = tuple(sha256(page).digest() for page in pages)
    db[stage] = b"staging"
    db[copy_epoch] = tuples.pack((0,))
    publish = probe.transaction()
    for sequence, digest in enumerate(digests):
        encoded_key = tuples.pack_with_versionstamp(
            probe.prefix + ("event", tuples.Versionstamp.incomplete(sequence)))
        publish.set_versionstamped_key(encoded_key, tuples.pack((sequence, digest)))
    assert db[stage] == b"staging" and db[task] is None
    assert not list(db.get_range(event_range.start, event_range.stop))
    commit(publish)
    events = list(db.get_range(event_range.start, event_range.stop))
    stamps = [tuples.unpack(event.key)[-1] for event in events]
    assert stamps[0].tr_version == stamps[1].tr_version
    assert [stamp.user_version for stamp in stamps] == [0, 1]

    def disposition(event):
        return probe.key("consumed", event.key)

    def consume(event):
        tr = probe.transaction()
        last = tr[cursor].value or event_range.start
        lower = tr[cutoff].value or event_range.start
        if last < lower:
            return "reinitialize"
        earliest = list(tr.get_range(fdb.KeySelector.first_greater_than(last), event_range.stop, limit=1))
        if not earliest or earliest[0].key != event.key:
            return None
        sequence, body_hash = tuples.unpack(earliest[0].value)
        body = tr[probe.key("page", body_hash)].value
        if body is None or sha256(body).digest() != body_hash:
            return None
        result = b"superseded"
        if tr[copy_epoch].value == tuples.pack((sequence,)):
            if tr[task].value is None:
                tr[task] = body
            tr[stage] = b"archived"
            result = b"applied"
        tr[disposition(event)] = tuples.pack((result, body_hash))
        tr[cursor] = event.key
        return tr

    old, current = events
    assert consume(current) is None and consume(old) is None
    assert db[stage] == b"staging" and db[cursor] is None
    db[probe.key("page", digests[0])] = b"corrupt"
    assert consume(old) is None
    for body_hash, page in zip(digests, pages, strict=True):
        db[probe.key("page", body_hash)] = page

    interrupted = consume(old)
    interrupted.cancel()
    assert db[cursor] is None and db[task] is None and db[disposition(old)] is None

    # Switch the copy while its earlier event is already prepared. The former
    # plan must not create a task from a retired slot or advance the cursor.
    prepared = consume(old)
    db[copy_epoch] = tuples.pack((1,))
    expect_conflict(prepared)
    assert db[stage] == b"staging" and db[task] is None
    assert db[cursor] is None and db[disposition(old)] is None

    commit(consume(old))
    assert db[disposition(old)] == tuples.pack((b"superseded", digests[0]))
    assert db[cursor] == old.key and db[stage] == b"staging" and db[task] is None
    assert consume(old) is None

    raced = consume(current)
    commit(consume(current))
    expect_conflict(raced)
    assert consume(current) is None and db[stage] == b"archived"
    assert db[task] == pages[1] and db[cursor] == current.key
    assert db[disposition(current)] == tuples.pack((b"applied", digests[1]))

    def trim():
        tr = probe.transaction()
        boundary = events[0].key
        for watermark in (cursor, probe.key("remote-ack"), probe.key("oldest-checkpoint")):
            position = tr[watermark].value
            if position is None or position < boundary:
                return None
        tr[cutoff] = boundary
        del tr[events[0].key]
        return tr

    assert trim() is None
    db[probe.key("remote-ack")] = events[1].key
    assert trim() is None
    db[probe.key("oldest-checkpoint")] = events[0].key
    commit(trim())
    assert db[events[0].key] is None and db[events[1].key] == events[1].value
    del db[cursor]
    assert consume(events[1]) == "reinitialize"
    print("P4-08/13/14: out-of-order/duplicate delivery, missing/corrupt pages, committed "
          "consumer conflict and pre-commit interruption, old copy change caused native 1020; "
          "superseded event recorded with no task, current task applied once, guarded trimming "
          "and stale cursor", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release_dir", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("the probe requires enabled assertions")
    fdb.api_version(740)
    release = args.release_dir.resolve()
    with local_cluster(release, with_process=True) as (db, server):
        exercise_retirement(db)
        exercise_drain(db)
        exercise_read_handoff(db, server)
        exercise_consumption(db)
        exercise_manifest_recovery(db)
        exercise_unknown(db, server)
        with local_cluster(release) as replica:
            exercise_remote(db, replica)


if __name__ == "__main__":
    main()
