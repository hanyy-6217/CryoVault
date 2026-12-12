"""CR4-001 lifecycle faults using FDB; physical command/receipt evidence is modeled."""

import argparse
from hashlib import sha256
from pathlib import Path

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import ACTIVE, HELD, RUNNING, Probe, commit, expect_conflict, local_cluster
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

    def retire(now):
        tr = probe.transaction()
        if now < deadline or any(tr[probe.key(*field)].value is not None for field in blockers):
            return None
        assert tr[probe.key("bnd", b"A")].value == b"COMMITTED"
        tr[probe.key("archive")] = tuples.pack((b"EXPIRED", b"A", 1))
        del tr[probe.key("bnd", b"A")]
        del tr[probe.key("loc", b"A", 0)]
        return tr

    blockers = (("placement_ref", b"A", 0), ("read-pin", 0), ("recovery-hold",),
                ("vol_ref", 0, b"A"))
    db[probe.key("read-pin", 0)] = RUNNING
    db[probe.key("recovery-hold")] = b"checkpoint"
    assert retry(9) == b"A"
    assert retry(10) == "expired"
    assert retire(9) is None
    for field in blockers:
        assert retire(10) is None
        assert probe.locations([0]) == [b"member"]
        del db[probe.key(*field)]
    commit(retire(10))
    assert probe.locations([0]) == [None]
    assert retry(12) == "expired"
    assert not probe.prepared_takeover()
    assert len(probe.events()) == 1
    print("P4-10: cache removal, expiry, four independent retention fences and terminal tombstone", flush=True)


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
    event_range = tuples.range(probe.prefix + ("event",))
    db[stage] = b"staging"
    page = b"version-copy-1"
    digest = sha256(page).digest()
    publish = probe.transaction()
    for i in range(2):
        encoded_key = tuples.pack_with_versionstamp(
            probe.prefix + ("event", tuples.Versionstamp.incomplete(i)))
        publish.set_versionstamped_key(encoded_key, tuples.pack((i, digest)))
    assert db[stage] == b"staging" and db[task] is None
    assert not list(db.get_range(event_range.start, event_range.stop))
    commit(publish)
    events = list(db.get_range(event_range.start, event_range.stop))
    stamps = [tuples.unpack(event.key)[-1] for event in events]
    assert stamps[0].tr_version == stamps[1].tr_version
    assert [stamp.user_version for stamp in stamps] == [0, 1]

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
        if tr[task].value is None:
            tr[task] = body
        if tr[probe.key("authoritative-copy-epoch")].value == tuples.pack((sequence,)):
            tr[stage] = b"archived"
        tr[cursor] = event.key
        return tr

    assert consume(events[1]) is None and consume(events[0]) is None
    assert db[stage] == b"staging" and db[cursor] is None
    db[probe.key("page", digest)] = b"corrupt"
    assert consume(events[0]) is None
    db[probe.key("page", digest)] = page
    db[probe.key("authoritative-copy-epoch")] = tuples.pack((1,))
    interrupted = consume(events[0])
    interrupted.cancel()
    assert db[cursor] is None and db[task] is None
    raced = consume(events[0])
    commit(consume(events[0]))
    expect_conflict(raced)
    assert consume(events[0]) is None and db[stage] == b"staging"
    commit(consume(events[1]))
    assert consume(events[1]) is None and db[stage] == b"archived"
    assert db[task] == page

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
          "consumer conflict and pre-commit interruption, two event orders per version, "
          "guarded trimming and stale cursor", flush=True)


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
