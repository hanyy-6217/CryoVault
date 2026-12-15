"""Restore a checkpoint and confirmed event prefix into a separate test FDB."""

import argparse
from dataclasses import replace
import json
from pathlib import Path
import struct
import tempfile

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import Probe, commit, expect_conflict, local_cluster
from tests.poc_recovery.reconciliation_report import (
    encode_report, prepare_report, prepare_report_approval, receipt_prefix_digest, report_key,
    reviewed_report_fingerprint, stamp_evidence, write_scope_fields,
)
from tests.poc_recovery.replay_probe import Batch, Event, batch_digest, confirmed_prefix, digest

READONLY = b"RECOVERY_READONLY"
READY = b"WRITABLE_TEST_SCOPE"
MAINTENANCE = b"MAINTENANCE"
PREFIX_ONLY = b"VERIFY_KNOWN_PREFIX"
SOURCE_LOST = b"ISOLATED_AFTER_SOURCE_LOSS"
CHECKPOINT = 10
END = 18
WRITE_SCOPE = ("recovered-tenant", "approved-bucket", 3, b"7")


class ReplayRejected(Exception):
    pass


def record_authority_change(fixture, tr):
    # Shared replay helpers also serve fixtures that do not publish reports.
    if tr[report_key(fixture, "evidence-revision")].value is not None:
        stamp_evidence(fixture, tr)
    mode = fixture.key("mode")
    if tr[mode].value == READY:
        tr[mode] = READONLY
        del tr[report_key(fixture, "write-permit")]


def update_evidence(fixture, changes):
    tr = fixture.transaction()
    for parts, value in changes.items():
        key = fixture.key(*parts)
        if value is None:
            del tr[key]
        else:
            tr[key] = value
    record_authority_change(fixture, tr)
    commit(tr)


def source_batch(probe, predecessor, seq, operation, identifier, payload):
    event = Event(seq, operation, identifier, digest(payload))
    tr = probe.transaction()
    apply_change(probe, tr, event, payload)
    span = tuples.pack_with_versionstamp(probe.prefix + ("journal", tuples.Versionstamp.incomplete(), seq))
    tr.set_versionstamped_key(span, tuples.pack((seq, operation, identifier, event.page_digest)))
    tr[probe.key("page", event.page_digest)] = payload
    commit(tr)
    return Batch(predecessor, seq, (event,), batch_digest((event,)))


def format_generation(value):
    if (not isinstance(value, bytes) or not 1 <= len(value) <= 20 or not value.isdigit()
            or (len(value) > 1 and value.startswith(b"0")) or int(value) >= 2**64):
        raise ReplayRejected("invalid format generation encoding")
    return int(value)


def apply_format_change(fixture, tr, event, payload):
    intent, volume = (fixture.key(kind, event.version) for kind in ("format-intent", "volume"))
    if event.operation == "format-intent":
        format_generation(payload)
        if tr[volume].value != payload or tr[intent].value is not None:
            raise ReplayRejected("format intent does not match an unclaimed current generation")
        tr[intent] = payload
        return
    try:
        old, new, proof = tuples.unpack(payload)
    except (ValueError, TypeError, IndexError, struct.error) as error:
        raise ReplayRejected("invalid format result page") from error
    if (format_generation(new) != format_generation(old) + 1 or not isinstance(proof, bytes) or not proof
            or tr[intent].value != old or tr[volume].value != old):
        raise ReplayRejected("format result does not match the current intent and next generation")
    tr[volume] = new
    del tr[intent]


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
    elif event.operation in ("format-intent", "format-result"):
        apply_format_change(fixture, tr, event, payload)
    else:
        raise ValueError(f"unsupported recovery event {event.operation}")


def replay_identity(event, previous):
    return tuples.pack((event.sequence, previous, event.operation, event.version, event.page_digest))


def confirm_events(fixture, events, end):
    """Record a prefix already authenticated by confirmed_prefix."""
    tr = fixture.transaction()
    marker = fixture.key("confirmed")
    fingerprint = fixture.key("confirmed-receipt-digest")
    prior = tr[marker].value
    prior_digest = tr[fingerprint].value
    last = tuples.unpack(prior or tuples.pack((CHECKPOINT,)))[0]
    previous = CHECKPOINT
    known_boundary = last == CHECKPOINT
    receipts = []
    for event in events:
        expected = replay_identity(event, previous)
        receipts.append(expected)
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
    confirmed = tuples.pack((end,))
    confirmed_digest = receipt_prefix_digest(CHECKPOINT, end, receipts)
    tr[marker] = confirmed
    tr[fingerprint] = confirmed_digest
    if prior != confirmed or prior_digest != confirmed_digest:
        record_authority_change(fixture, tr)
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
    record_authority_change(fixture, tr)
    return tr


def verify_format_transition_replay(db):
    result = "format-result"
    intent = "format-intent"
    cases = (
        ("stale-intent", intent, b"4", None),
        ("duplicate-intent", intent, b"5", b"5"),
        ("no-intent", result, tuples.pack((b"5", b"6", b"verified")), None),
        ("old-authority", result, tuples.pack((b"4", b"5", b"verified")), b"4"),
        ("unchanged", result, tuples.pack((b"5", b"5", b"verified")), b"5"),
        ("rollback", result, tuples.pack((b"5", b"4", b"verified")), b"5"),
        ("skipped", result, tuples.pack((b"5", b"7", b"verified")), b"5"),
        ("noncanonical", result, tuples.pack((b"5", b"06", b"verified")), b"5"),
        ("unbounded", result, tuples.pack((b"5", b"18446744073709551616", b"verified")), b"5"),
        ("missing-proof", result, tuples.pack((b"5", b"6", b"")), b"5"),
        ("malformed", result, tuples.pack((b"5", b"6")), b"5"),
        ("normal", result, tuples.pack((b"5", b"6", b"verified")), b"5"),
        ("authority-race", result, tuples.pack((b"5", b"6", b"verified")), b"5"),
    )
    for label, operation, payload, pending in cases:
        fixture = Probe(db, f"format-replay-{label}")
        volume = "test-volume"
        event = Event(11, operation, volume, digest(payload))
        pages = {event.page_digest: payload}
        batch = Batch(CHECKPOINT, event.sequence, (event,), batch_digest((event,)))
        end, events = confirmed_prefix(CHECKPOINT, (batch,), pages)
        assert end == 11 and tuple(events) == (event,)
        state = {("volume", volume): b"5", ("mode",): READONLY, ("cursor",): tuples.pack((CHECKPOINT,))}
        if pending is not None:
            state[(intent, volume)] = pending
        update_evidence(fixture, state)
        confirm_events(fixture, events, end)

        if label in ("normal", "authority-race"):
            prepared = prepare_apply(fixture, event, CHECKPOINT, pages)
            if label == "normal":
                commit(prepared)
                assert prepare_apply(fixture, event, CHECKPOINT, pages) is None
                assert db[fixture.key("volume", volume)] == b"6"
                assert db[fixture.key(intent, volume)] is None
                assert db[fixture.key("applied", event.sequence)] == replay_identity(event, CHECKPOINT)
                assert db[fixture.key("cursor")] == tuples.pack((end,))
                assert db[fixture.key("mode")] == READONLY
                continue
            update_evidence(fixture, {("volume", volume): b"6"})
            expect_conflict(prepared)

        try:
            prepare_apply(fixture, event, CHECKPOINT, pages)
        except ReplayRejected:
            pass
        else:
            raise AssertionError(f"format replay admitted invalid transition: {label}")
        assert db[fixture.key("volume", volume)] == (b"6" if label == "authority-race" else b"5")
        assert db[fixture.key(intent, volume)] == pending
        assert db[fixture.key("applied", event.sequence)] is None
        assert db[fixture.key("cursor")] == tuples.pack((CHECKPOINT,))
        assert db[fixture.key("mode")] == READONLY
    print("CR4-003 format replay: 11 invalid confirmed pages rejected; authoritative generation change "
          "conflicted with the prepared FDB transaction; +1 transition and idempotent replay passed", flush=True)


def operation_permit(fixture, action, fingerprint, binding):
    return tuples.pack((fixture.prefix[-1], action, fingerprint, binding))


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
    binding = write_scope_fields(tr[fixture.key("business-write-scope")].value, generation)
    if binding is None:
        return None
    for version in ("survivor", "staging-only"):
        location = tr[fixture.key("location", version)].value
        if not location or tr[fixture.key("external-media-proof", location)].value != b"verified":
            return None
        if generation != tr[fixture.key("verified-generation", location)].value:
            return None
    fingerprint = reviewed_report_fingerprint(fixture, tr, END)
    if fingerprint is None:
        return None
    tr[report_key(fixture, "write-permit")] = operation_permit(fixture, "business-put", fingerprint, binding)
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
    record_authority_change(fixture, tr)
    return tr


def record_test_media(fixture, tr, directory, position, version, volume, generation,
                      observed_generation=None):
    # Independent test-file read supplies the checksum. The Label identity
    # and location fields are synthetic, as they would be on an LTFS mount.
    file = Path(directory) / position.decode().replace("/", "-")
    data = (version.encode() + b": known sample\n") * 100
    file.write_bytes(data)
    recorded = bytes.fromhex(digest(data))
    observed = bytes.fromhex(digest(file.read_bytes()))
    attempt = b"attempt-" + position
    tr[fixture.key("audit-placement", position)] = tuples.pack(
        (version, volume, generation, attempt, recorded, b"COMMITTED"))
    tr[fixture.key("audit-medium", position)] = tuples.pack(
        (b"L3", volume, observed_generation or generation, attempt, observed))


def save_report(fixture):
    tr, report = prepare_report(fixture, END, READONLY)
    assert tr is not None
    commit(tr)
    body = encode_report(report)
    fingerprint = bytes.fromhex(digest(body))
    assert fixture.db[report_key(fixture, "report", fingerprint)] == body
    return report, fingerprint


def prepare_normal_operation(fixture, action, permit=None, *, binding=None):
    assert action in ("business-put", "destroy")
    tr = fixture.transaction()
    if permit is None or tr[fixture.key("mode")].value != READY:
        return None
    scope = write_scope_fields(tr[fixture.key("business-write-scope")].value,
                               tr[fixture.key("volume", "cold")].value)
    if scope is None or binding != scope or type(binding[2]) is not int:
        return None
    fingerprint = reviewed_report_fingerprint(fixture, tr, END)
    if fingerprint is None or permit != operation_permit(fixture, action, fingerprint, scope):
        return None
    authority = "write-permit" if action == "business-put" else "independent-destroy-permit"
    if tr[report_key(fixture, authority)].value != permit:
        return None
    tr[fixture.key("normal-operation", action, *scope[:2])] = permit
    return tr


def check_readonly_operations(fixture):
    for action in ("business-put", "destroy"):
        assert prepare_normal_operation(fixture, action) is None
        assert fixture.db[fixture.key("normal-operation", action)] is None


def verify_initial_report(fixture, directory):
    tr = fixture.transaction()
    record_test_media(fixture, tr, directory, b"old/1", "old", "old", b"1")
    record_test_media(fixture, tr, directory, b"cold/7", "survivor", "cold", b"6")
    record_test_media(fixture, tr, directory, b"mirror/2", "survivor", "mirror", b"2", b"1")
    tr[fixture.key("volume", "mirror")] = b"2"
    tr[fixture.key("audit-domain", "cold")] = b"rack-a"
    tr[fixture.key("audit-domain", "mirror")] = b"rack-a"
    tr[fixture.key("audit-required-domains", "survivor")] = tuples.pack((2,))
    record_authority_change(fixture, tr)
    commit(tr)
    report, _ = save_report(fixture)
    expected = {
        "D1": "retired_media_quarantined",
        "D2": "stale_placement_generation",
        "D3": "media_identity_mismatch",
    }
    for dimension, code in expected.items():
        assert any(row["code"] == code for row in report["dimensions"][dimension]), report
    assert {row["code"] for row in report["dimensions"]["D4"]} == {
        "event_prefix_incomplete", "unresolved_format_operation", "insufficient_distinct_failure_domains",
    }
    check_readonly_operations(fixture)
    print(f"AT-044 initial persisted report: {encode_report(report).decode()}", flush=True)


def approve_complete_report(fixture, directory):
    tr = fixture.transaction()
    record_test_media(fixture, tr, directory, b"cold/7", "survivor", "cold", b"7")
    record_test_media(fixture, tr, directory, b"mirror/2", "survivor", "mirror", b"2")
    record_test_media(fixture, tr, directory, b"cold-copy/7", "staging-only", "cold", b"7")
    tr[fixture.key("audit-required-domains", "staging-only")] = tuples.pack((1,))
    record_authority_change(fixture, tr)
    commit(tr)
    report, _ = save_report(fixture)
    finding, = report["dimensions"]["D4"]
    assert finding["code"] == "insufficient_distinct_failure_domains"
    assert (finding["verified_copies"], finding["verified_domains"], finding["required_domains"]) == (2, 1, 2)
    assert prepare_unlock(fixture) is None
    check_readonly_operations(fixture)
    update_evidence(fixture, {("audit-domain", "mirror"): b"rack-b"})
    return review_current_report(fixture)


def review_current_report(fixture):
    report, fingerprint = save_report(fixture)
    assert not any(row["blocking"] for rows in report["dimensions"].values() for row in rows)
    assert prepare_unlock(fixture) is None  # A complete report alone cannot authorize the transition.
    commit(prepare_report_approval(fixture, END, READONLY, fingerprint))
    return fingerprint


def exercise(source_db, restored_db, directory):
    verify_format_transition_replay(restored_db)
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
    tr[restored.key("checkpoint-event")] = tuples.pack((CHECKPOINT,))
    tr[restored.key("cursor")] = tuples.pack((CHECKPOINT,))
    tr[restored.key("mode")] = READONLY
    tr[restored.key("recovery-source-status")] = PREFIX_ONLY
    tr[restored.key("business-write-scope")] = tuples.pack(WRITE_SCOPE[:3])
    stamp_evidence(restored, tr)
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
    verify_initial_report(restored, directory)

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
    update_evidence(restored, {
        ("old-incarnation-fenced",): b"verified", ("policy",): b"verified", ("approval",): b"verified",
        ("external-media-proof", b"cold/7"): b"verified", ("verified-generation", b"cold/7"): b"6",
    })
    assert prepare_unlock(restored) is None
    update_evidence(restored, {("verified-generation", b"cold/7"): b"7"})
    assert prepare_unlock(restored) is None  # Logical recovery alone did not protect Staging bytes.
    ev = restored.transaction()
    ev[restored.key("external-media-proof", b"cold-copy/7")] = b"verified"
    ev[restored.key("verified-generation", b"cold-copy/7")] = b"7"
    record_authority_change(restored, ev)
    commit(ev)
    original = b"local-staging"
    replacement = b"cold-copy/7"
    assert prepare_scoped_repair(restored, "staging-only", original, replacement) is None
    ev = restored.transaction()
    assert ev[restored.key("approval")].value == b"verified"
    assert ev[restored.key("mode")].value == READONLY
    ev[restored.key("mode")] = MAINTENANCE
    ev[restored.key("repair-scope")] = tuples.pack(("staging-only", original, replacement))
    record_authority_change(restored, ev)
    commit(ev)
    assert prepare_unlock(restored) is None
    assert prepare_scoped_repair(restored, "survivor", b"cold/7", replacement) is None
    commit(prepare_scoped_repair(restored, "staging-only", original, replacement))
    assert restored_db[restored.key("mode")] == READONLY
    first_review = approve_complete_report(restored, directory)

    receipt = restored_db[restored.key("applied", 13)]
    update_evidence(restored, {("applied", 13): None})
    report, _ = save_report(restored)
    assert any(row["code"] == "event_receipt_mismatch" for row in report["dimensions"]["D4"])
    assert prepare_unlock(restored) is None
    check_readonly_operations(restored)
    assert restored_db[restored.key("confirmed-event", 13)] == receipt
    update_evidence(restored, {("applied", 13): b"invalid", ("confirmed-event", 13): b"invalid"})
    report, _ = save_report(restored)
    assert any(row["code"] == "event_receipt_mismatch" for row in report["dimensions"]["D4"])
    assert prepare_unlock(restored) is None
    sequence, previous, operation, _, page = tuples.unpack(receipt)
    altered = tuples.pack((sequence, previous, operation, "different-version", page))
    update_evidence(restored, {("applied", 13): altered, ("confirmed-event", 13): altered})
    report, _ = save_report(restored)
    assert any(row["code"] == "event_receipt_digest_mismatch" for row in report["dimensions"]["D4"])
    assert prepare_unlock(restored) is None
    update_evidence(restored, {("applied", 13): receipt, ("confirmed-event", 13): receipt})
    assert prepare_unlock(restored) is None
    assert prepare_report_approval(restored, END, READONLY, first_review) is None
    before_switch = review_current_report(restored)
    assert before_switch != first_review

    before_cut = prepare_unlock(restored)
    assert before_cut is not None
    old_report, _ = prepare_report(restored, END, READONLY)
    assert old_report is not None
    delayed_approval = prepare_report_approval(restored, END, READONLY, before_switch)
    assert delayed_approval is not None
    update_evidence(restored, {("audit-domain", "mirror"): b"rack-c"})
    expect_conflict(old_report)
    expect_conflict(delayed_approval)
    expect_conflict(before_cut)
    assert prepare_unlock(restored) is None  # Distinct, but different from the reviewed evidence.
    update_evidence(restored, {("audit-domain", "mirror"): b"rack-b"})
    assert restored_db[report_key(restored, "approval", before_switch)] is not None
    assert prepare_report_approval(restored, END, READONLY, before_switch) is None
    assert prepare_unlock(restored) is None
    refreshed_review = review_current_report(restored)
    assert refreshed_review != before_switch
    original_report = json.loads(restored_db[report_key(restored, "report", before_switch)])
    rechecked_report = json.loads(restored_db[report_key(restored, "report", refreshed_review)])
    assert original_report["evidence_sha256"] == rechecked_report["evidence_sha256"]
    assert original_report["evidence_revision"] != rechecked_report["evidence_revision"]
    print("AT-044 revision round trip: " + json.dumps({
        "evidence_sha256": original_report["evidence_sha256"],
        "before_revision": original_report["evidence_revision"],
        "restored_revision": rechecked_report["evidence_revision"],
        "previous_approval_denied": True,
    }, sort_keys=True), flush=True)
    before_cut = prepare_unlock(restored)
    update_evidence(restored, {("volume", "cold"): None})
    expect_conflict(before_cut)
    assert prepare_unlock(restored) is None
    update_evidence(restored, {("volume", "cold"): b"7"})
    assert prepare_unlock(restored) is None
    review_current_report(restored)
    before_cut = prepare_unlock(restored)
    update_evidence(restored, {("recovery-source-status",): SOURCE_LOST})
    expect_conflict(before_cut)
    assert restored_db[restored.key("unresolved-source-suffix")] is None
    assert prepare_unlock(restored) is None
    update_evidence(restored, {("recovery-source-status",): PREFIX_ONLY})
    assert prepare_unlock(restored) is None
    review_current_report(restored)
    stale = prepare_unlock(restored)
    update_evidence(restored, {("approval",): b"revoked"})
    expect_conflict(stale)
    assert prepare_unlock(restored) is None
    update_evidence(restored, {("approval",): b"verified"})
    assert prepare_unlock(restored) is None
    scope_key = ("business-write-scope",)
    for invalid in (None, tuples.pack((*WRITE_SCOPE[:2], True)), tuples.pack((*WRITE_SCOPE[:2], 0))):
        update_evidence(restored, {scope_key: invalid})
        report, invalid_review = save_report(restored)
        assert report["write_scope"] is None
        assert any(row["code"] == "invalid_business_write_scope" for row in report["dimensions"]["D4"])
        assert prepare_report_approval(restored, END, READONLY, invalid_review) is None
        assert prepare_unlock(restored) is None
    update_evidence(restored, {scope_key: tuples.pack(WRITE_SCOPE[:3])})
    report, final_review = save_report(restored)
    tenant, bucket, epoch, generation = WRITE_SCOPE
    assert report["write_scope"] == {"tenant": tenant, "bucket": bucket, "epoch": epoch,
                                    "volume_generation": generation.decode("ascii")}
    commit(prepare_report_approval(restored, END, READONLY, final_review))
    active_authority = report_key(restored, "write-permit")
    prior_permit = operation_permit(restored, "business-put", final_review, WRITE_SCOPE)
    duplicate_unlock = prepare_unlock(restored)
    commit(prepare_unlock(restored))
    expect_conflict(duplicate_unlock)
    assert restored_db[restored.key("mode")] == READY
    assert restored_db[active_authority] == prior_permit
    issued = restored.key("normal-operation", "business-put", tenant, bucket)
    for invalid in (None, ("another-tenant", bucket, epoch, generation),
                    (tenant, "another-bucket", epoch, generation), (tenant, bucket, epoch + 1, generation),
                    (tenant, bucket, float(epoch), generation), (tenant, bucket, epoch, b"8")):
        assert prepare_normal_operation(restored, "business-put", prior_permit, binding=invalid) is None
        assert restored_db[issued] is None
    assert prepare_normal_operation(restored, "business-put", binding=WRITE_SCOPE) is None
    assert prepare_normal_operation(restored, "destroy", prior_permit, binding=WRITE_SCOPE) is None
    destroy = operation_permit(restored, "destroy", final_review, WRITE_SCOPE)
    assert prepare_normal_operation(restored, "destroy", destroy, binding=WRITE_SCOPE) is None
    other_run = Probe(restored_db, "different-recovery-run")
    foreign = operation_permit(other_run, "business-put", final_review, WRITE_SCOPE)
    assert prepare_normal_operation(restored, "business-put", foreign, binding=WRITE_SCOPE) is None
    commit(prepare_normal_operation(restored, "business-put", prior_permit, binding=WRITE_SCOPE))
    assert restored_db[issued] == prior_permit
    stale_write = prepare_normal_operation(restored, "business-put", prior_permit, binding=WRITE_SCOPE)
    assert stale_write is not None

    renewed_scope = (tenant, bucket, epoch + 1, generation)
    update_evidence(restored, {scope_key: tuples.pack(renewed_scope[:3])})
    expect_conflict(stale_write)
    assert restored_db[restored.key("mode")] == READONLY
    assert restored_db[active_authority] is None
    old_scope = prepare_normal_operation(restored, "business-put", prior_permit, binding=WRITE_SCOPE)
    assert old_scope is None
    assert prepare_report_approval(restored, END, READONLY, final_review) is None
    assert prepare_unlock(restored) is None
    renewed_review = review_current_report(restored)
    current_permit = operation_permit(restored, "business-put", renewed_review, renewed_scope)
    assert current_permit != prior_permit
    commit(prepare_unlock(restored))
    assert prepare_normal_operation(restored, "business-put", prior_permit, binding=renewed_scope) is None
    assert prepare_normal_operation(restored, "business-put", current_permit, binding=WRITE_SCOPE) is None
    assert restored_db[issued] == prior_permit
    commit(prepare_normal_operation(restored, "business-put", current_permit, binding=renewed_scope))
    assert restored_db[issued] == current_permit
    assert prepare_normal_operation(restored, "destroy", destroy, binding=renewed_scope) is None
    print(json.dumps({"missing_or_invalid_scope_denied": True, "tenant_bucket_generation_mismatch_denied": True,
                      "initial_epoch": epoch, "renewed_epoch": epoch + 1, "stale_pending_write": "1020",
                      "old_permit_denied": True, "renewed_permit_used": True, "destroy_without_permit_denied": True}),
          flush=True)
    update_evidence(restored, {("audit-domain", "mirror"): b"rack-a"})
    update_evidence(restored, {("audit-domain", "mirror"): b"rack-b"})
    restored_db.clear(report_key(restored, "evidence-revision"))
    report, abandoned = save_report(restored)
    assert {row["code"] for row in report["dimensions"]["D4"]} == {"evidence_revision_missing"}
    assert prepare_report_approval(restored, END, READONLY, abandoned) is None
    restored_db[report_key(restored, "evidence-revision")] = tuples.pack(("not-a-native-revision",))
    report, malformed = save_report(restored)
    assert {row["code"] for row in report["dimensions"]["D4"]} == {"evidence_revision_invalid"}
    assert prepare_report_approval(restored, END, READONLY, malformed) is None
    print("AT-044 report approval: one domain blocked despite verified copies; distinct reviewed evidence enabled "
          "the synthetic write; evidence round trips could not revive approvals before or after unlock; "
          "stale reports, approvals and commands returned native 1020; automatic transition back to readonly; "
          "destruction stayed denied",
          flush=True)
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
    with (local_cluster(release) as source, local_cluster(release) as target,
          tempfile.TemporaryDirectory(prefix="cv-dr-report-media-") as directory):
        exercise(source, target, directory)


if __name__ == "__main__":
    main()
