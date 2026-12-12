"""Restore a checkpoint and confirmed event prefix into a separate test FDB."""

import argparse
from dataclasses import replace
from pathlib import Path

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import Probe, commit, expect_conflict, local_cluster
from tests.poc_recovery.replay_probe import Batch, Event, batch_digest, confirmed_prefix, digest

READONLY = b"RECOVERY_READONLY"
READY = b"WRITABLE_TEST_SCOPE"
MAINTENANCE = b"MAINTENANCE"
PREFIX_ONLY = b"VERIFY_KNOWN_PREFIX"
SOURCE_LOST = b"ISOLATED_AFTER_SOURCE_LOSS"
CHECKPOINT = 10
END = 18


class ReplayRejected(Exception):
    pass


def source_batch(probe, predecessor, seq, operation, identifier, payload):
    event = Event(seq, operation, identifier, digest(payload))
    tr = probe.transaction()
    apply_change(probe, tr, event, payload)
    span = tuples.pack_with_versionstamp(probe.prefix + ("journal", tuples.Versionstamp.incomplete(), seq))
    tr.set_versionstamped_key(span, tuples.pack((seq, operation, identifier, event.page_digest)))
    tr[probe.key("page", event.page_digest)] = payload
    commit(tr)
    return Batch(predecessor, seq, (event,), batch_digest((event,)))


def apply_change(fixture, tr, event, payload):
    version = fixture.key("version", event.version)
    location = fixture.key("location", event.version)
    if event.operation == "retire":
        tr[version] = b"RETIRED"
        del tr[location]
    elif event.operation == "archive":
        if tr[version].value == b"LIVE":
            tr[location] = payload
    elif event.operation == "accept":
        assert tr[version].value is None
        tr[version] = b"LIVE"
        tr[location] = payload
    elif event.operation == "migrate":
        assert tr[version].value == b"LIVE"
        expected, replacement = tuples.unpack(payload)
        assert tr[location].value == expected
        tr[location] = replacement
    elif event.operation == "format-intent":
        tr[fixture.key("format-intent", event.version)] = payload
    elif event.operation == "format-result":
        old, new, proof = tuples.unpack(payload)
        assert tr[fixture.key("format-intent", event.version)].value == old
        assert tr[fixture.key("volume", event.version)].value == old
        assert proof and old != new
        tr[fixture.key("volume", event.version)] = new
        del tr[fixture.key("format-intent", event.version)]
    else:
        raise ValueError(f"unsupported recovery event {event.operation}")


def replay_identity(event, previous):
    return tuples.pack((event.sequence, previous, event.operation, event.version, event.page_digest))


def confirm_events(fixture, events, end):
    """Record a prefix already authenticated by confirmed_prefix."""
    tr = fixture.transaction()
    marker = fixture.key("confirmed")
    last = tuples.unpack(tr[marker].value or tuples.pack((CHECKPOINT,)))[0]
    previous = CHECKPOINT
    known_boundary = last == CHECKPOINT
    for event in events:
        expected = replay_identity(event, previous)
        key = fixture.key("confirmed-event", event.sequence)
        if event.sequence <= previous or (event.sequence <= last and tr[key].value != expected):
            raise ReplayRejected("changed confirmed event or non-monotonic sequence")
        if event.sequence > last:
            tr[key] = expected
        elif event.sequence == last:
            known_boundary = True
        previous = event.sequence
    if previous != end or not known_boundary:
        raise ReplayRejected("invalid confirmed prefix boundary")
    tr[marker] = tuples.pack((end,))
    commit(tr)


def outcome(fixture, tr, event, previous):
    expected = replay_identity(event, previous)
    applied = tr[fixture.key("applied", event.sequence)].value
    cursor = tuples.unpack(tr[fixture.key("cursor")].value)[0]
    confirmed = tuples.unpack(tr[fixture.key("confirmed")].value or tuples.pack((CHECKPOINT,)))[0]
    if (event.sequence > confirmed or
            tr[fixture.key("confirmed-event", event.sequence)].value != expected):
        raise ReplayRejected("event was not confirmed for this recovery run")
    if applied is not None:
        if applied != expected or cursor < event.sequence:
            raise ReplayRejected("inconsistent durable replay receipt")
        return True
    if cursor != previous or event.sequence <= previous:
        raise ReplayRejected("event does not follow the persisted replay cursor")
    return False


def prepare_apply(fixture, event, previous, pages):
    tr = fixture.transaction()
    if outcome(fixture, tr, event, previous):
        return None
    if tr[fixture.key("mode")].value != READONLY:
        raise ReplayRejected("replay attempted outside readonly recovery")
    payload = pages.get(event.page_digest)
    if payload is None or digest(payload) != event.page_digest:
        raise ReplayRejected("event page is unavailable or corrupt")
    apply_change(fixture, tr, event, payload)
    tr[fixture.key("applied", event.sequence)] = replay_identity(event, previous)
    tr[fixture.key("cursor")] = tuples.pack((event.sequence,))
    return tr


def prepare_unlock(fixture):
    tr = fixture.transaction()
    if (tr[fixture.key("mode")].value != READONLY or
            tr[fixture.key("recovery-source-status")].value != PREFIX_ONLY or
            tr[fixture.key("unresolved-source-suffix")].value is not None):
        return None
    for key in ("cursor", "confirmed"):
        if tr[fixture.key(key)].value != tuples.pack((END,)):
            return None
    if any(tr[fixture.key(evidence)].value != b"verified" for evidence in
           ("old-incarnation-fenced", "policy", "approval")):
        return None
    entries = tuples.range(fixture.prefix + ("format-intent",))
    if list(tr.get_range(entries.start, entries.stop, limit=1)):
        return None
    generation = tr[fixture.key("volume", "cold")].value
    if not generation:
        return None
    for version in ("survivor", "staging-only"):
        location = tr[fixture.key("location", version)].value
        if not location or tr[fixture.key("external-media-proof", location)].value != b"verified":
            return None
        if generation != tr[fixture.key("verified-generation", location)].value:
            return None
    tr[fixture.key("mode")] = READY
    return tr


def prepare_scoped_repair(fixture, version, original, replacement):
    tr = fixture.transaction()
    scope = tuples.pack((version, original, replacement))
    generation = tr[fixture.key("volume", "cold")].value
    if (tr[fixture.key("mode")].value != MAINTENANCE or
            tr[fixture.key("repair-scope")].value != scope or
            tr[fixture.key("approval")].value != b"verified" or
            tr[fixture.key("recovery-source-status")].value != PREFIX_ONLY or
            tr[fixture.key("unresolved-source-suffix")].value is not None or
            tr[fixture.key("version", version)].value != b"LIVE" or
            tr[fixture.key("location", version)].value != original or
            tr[fixture.key("external-media-proof", replacement)].value != b"verified" or
            not generation or tr[fixture.key("verified-generation", replacement)].value != generation):
        return None
    tr[fixture.key("location", version)] = replacement
    tr[fixture.key("mode")] = READONLY
    del tr[fixture.key("repair-scope")]
    return tr


def exercise(source_db, restored_db):
    source = Probe(source_db, "disaster-source")
    restored = Probe(restored_db, "disaster-target")
    snapshot = {
        ("version", "old"): b"LIVE", ("version", "survivor"): b"LIVE",
        ("location", "old"): b"old/1", ("location", "survivor"): b"old/1",
        ("volume", "old"): b"1", ("volume", "cold"): b"7",
    }
    init = source.transaction()
    for path, value in snapshot.items():
        init[source.key(*path)] = value
    commit(init)
    checkpoint = source.transaction()
    read_version = checkpoint.get_read_version().wait()
    batches = (
        source_batch(source, 10, 11, "retire", "old", b"permanent"),
        source_batch(source, 11, 12, "archive", "old", b"unproven-tape-candidate"),
        source_batch(source, 12, 13, "migrate", "survivor", tuples.pack((b"old/1", b"cold/7"))),
        source_batch(source, 13, 15, "format-intent", "old", b"1"),
        source_batch(source, 15, 17, "format-result", "old", tuples.pack((b"1", b"2", b"verified"))),
        source_batch(source, 17, 18, "accept", "staging-only", b"local-staging"),
    )
    journal = tuples.range(source.prefix + ("journal",))
    rows = list(source_db.get_range(journal.start, journal.stop))
    assert [tuples.unpack(row.value)[0] for row in rows] == [batch.end for batch in batches]
    assert all(int.from_bytes(tuples.unpack(row.key)[-2].tr_version[:8], "big") > read_version for row in rows)
    tr = restored.transaction()
    tr[restored.key("checkpoint-read-version")] = tuples.pack((read_version,))
    tr[restored.key("cursor")] = tuples.pack((CHECKPOINT,))
    tr[restored.key("mode")] = READONLY
    tr[restored.key("recovery-source-status")] = PREFIX_ONLY
    for path, expected in snapshot.items():
        value = checkpoint[source.key(*path)].value
        assert value == expected
        tr[restored.key(*path)] = value
    commit(tr)

    pages = {e.page_digest: source_db[source.key("page", e.page_digest)]
             for batch in batches for e in batch.events}
    end, events = confirmed_prefix(CHECKPOINT, batches[1:], pages)
    assert end == CHECKPOINT and not events
    corrupt = replace(batches[-1], events_digest=digest(b"bad-range"))
    end, events = confirmed_prefix(CHECKPOINT, batches[:-1] + (corrupt,), pages)
    assert end == 17 and len(events) == 5
    result_page = batches[4].events[0].page_digest
    incomplete = {key: body for key, body in pages.items() if key != result_page}
    end, events = confirmed_prefix(CHECKPOINT, batches, incomplete)
    assert end == 15
    confirm_events(restored, events, end)
    previous = CHECKPOINT
    for event in events:
        if event.operation == "retire":
            interrupted = prepare_apply(restored, event, previous, pages)
            interrupted.cancel()
            assert restored_db[restored.key("cursor")] == tuples.pack((CHECKPOINT,))
            race = prepare_apply(restored, event, previous, pages)
        commit(prepare_apply(restored, event, previous, pages))
        if event.operation == "retire":
            expect_conflict(race)
        assert prepare_apply(restored, event, previous, pages) is None
        previous = event.sequence
    assert restored_db[restored.key("version", "old")] == b"RETIRED"
    assert restored_db[restored.key("location", "old")] is None
    assert restored_db[restored.key("volume", "old")] == b"1"
    assert restored_db[restored.key("mode")] == READONLY
    assert prepare_unlock(restored) is None

    last, confirmed = confirmed_prefix(CHECKPOINT, batches, pages)
    assert last == END and len(confirmed) == len(batches)
    confirm_events(restored, confirmed, last)
    predecessors = {batch.end: batch.predecessor for batch in batches}
    for event in confirmed:
        predecessor = predecessors[event.sequence]
        if event.sequence <= previous:
            assert prepare_apply(restored, event, predecessor, pages) is None
            continue
        assert predecessor == previous
        commit(prepare_apply(restored, event, previous, pages))
        previous = event.sequence

    assert restored_db[restored.key("volume", "old")] == b"2"
    assert restored_db[restored.key("location", "survivor")] == b"cold/7"
    assert restored_db[restored.key("version", "staging-only")] == b"LIVE"
    for path in (("version", "old"), ("location", "old"), ("location", "survivor"),
                 ("volume", "old"), ("location", "staging-only")):
        assert restored_db[restored.key(*path)] == source_db[source.key(*path)]
    assert prepare_unlock(restored) is None
    for evidence in ("old-incarnation-fenced", "policy", "approval"):
        restored_db[restored.key(evidence)] = b"verified"
    restored_db[restored.key("external-media-proof", b"cold/7")] = b"verified"
    restored_db[restored.key("verified-generation", b"cold/7")] = b"6"
    assert prepare_unlock(restored) is None
    restored_db[restored.key("verified-generation", b"cold/7")] = b"7"
    assert prepare_unlock(restored) is None  # Logical recovery alone did not protect Staging bytes.
    ev = restored.transaction()
    ev[restored.key("external-media-proof", b"cold-copy/7")] = b"verified"
    ev[restored.key("verified-generation", b"cold-copy/7")] = b"7"
    commit(ev)
    original = b"local-staging"
    replacement = b"cold-copy/7"
    assert prepare_scoped_repair(restored, "staging-only", original, replacement) is None
    ev = restored.transaction()
    assert ev[restored.key("approval")].value == b"verified"
    assert ev[restored.key("mode")].value == READONLY
    ev[restored.key("mode")] = MAINTENANCE
    ev[restored.key("repair-scope")] = tuples.pack(("staging-only", original, replacement))
    commit(ev)
    assert prepare_unlock(restored) is None
    assert prepare_scoped_repair(restored, "survivor", b"cold/7", replacement) is None
    commit(prepare_scoped_repair(restored, "staging-only", original, replacement))
    assert restored_db[restored.key("mode")] == READONLY

    before_cut = prepare_unlock(restored)
    assert before_cut is not None
    restored_db.clear(restored.key("volume", "cold"))
    expect_conflict(before_cut)
    assert prepare_unlock(restored) is None
    restored_db[restored.key("volume", "cold")] = b"7"
    before_cut = prepare_unlock(restored)
    restored_db[restored.key("recovery-source-status")] = SOURCE_LOST
    expect_conflict(before_cut)
    assert restored_db[restored.key("unresolved-source-suffix")] is None
    assert prepare_unlock(restored) is None
    restored_db[restored.key("recovery-source-status")] = PREFIX_ONLY
    stale = prepare_unlock(restored)
    restored_db[restored.key("approval")] = b"revoked"
    expect_conflict(stale)
    assert prepare_unlock(restored) is None
    restored_db[restored.key("approval")] = b"verified"
    commit(prepare_unlock(restored))
    assert restored_db[restored.key("mode")] == READY
    print(f"CR4-003 checkpoint rv={read_version}; incomplete logical watermark=15; final=18; "
          "no resurrection, migration and format generations verified, scoped maintenance returned to readonly; "
          "lost-source authority and stale approval blocked")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release_dir", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("the probe requires enabled assertions")
    fdb.api_version(740)
    release = args.release_dir.resolve()
    with local_cluster(release) as source, local_cluster(release) as target:
        exercise(source, target)


if __name__ == "__main__":
    main()
