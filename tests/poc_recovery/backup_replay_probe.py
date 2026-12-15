"""CR4-003: apply post-checkpoint events after a verified native FDB restore."""

import argparse
from dataclasses import dataclass
from hashlib import sha256
import os
from pathlib import Path
import tempfile
import time

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import Probe, commit, expect_conflict, local_cluster
from tests.poc_recovery.backup_restore_probe import (
    VERSION, agent, backup_tools, checkpoint_version, isolated_config, keyspace_digest, run_cli, snapshot,
)
from tests.poc_recovery.disaster_probe import (
    CHECKPOINT, END, PREFIX_ONLY, READONLY, SOURCE_LOST, ReplayRejected, apply_change, confirm_events,
    prepare_apply, prepare_unlock, replay_identity,
)
from tests.poc_recovery.format_permit_probe import exercise as exercise_format_permit
from tests.poc_recovery.reconciliation_report import receipt_fields, receipt_prefix_findings
from tests.poc_recovery.replay_probe import Batch, Event, batch_digest, confirmed_prefix, digest

RUN = "physical-replay"
OLD_BYTES = b"protected bytes for a subsequently retired version" * 100
SURVIVOR_BYTES = b"protected survivor contents moved after the checkpoint" * 100
STAGING_BYTES = b"accepted only on local source staging" * 100
UNAFFECTED_BYTES = b"bytes independently verified after source loss" * 100
OFFLINE_BYTES = b"known version on offline media" * 100
LOST_TAIL = 21
DELETE_OPERATION = b"permanent-delete-survivor"
RECEIPT_PROBE_LIMIT = 128
MEDIA_NAMES = {b"old/retire-1": "old.bundle", b"old/1": "survivor-before.bundle",
               b"cold/7": "survivor-after.bundle", b"safe/1": "unaffected.bundle",
               b"offline/2": "offline.bundle"}
INITIAL = {
    ("cursor",): tuples.pack((CHECKPOINT,)),
    ("mode",): b"SOURCE_RUNNING",
    ("version", "old"): b"LIVE",
    ("location", "old"): b"old/retire-1",
    ("content", "old"): tuples.pack((len(OLD_BYTES), sha256(OLD_BYTES).digest())),
    ("version", "survivor"): b"LIVE",
    ("location", "survivor"): b"old/1",
    ("content", "survivor"): tuples.pack((len(SURVIVOR_BYTES), sha256(SURVIVOR_BYTES).digest())),
    ("volume", "cold"): b"7",
    ("version", "unaffected"): b"LIVE",
    ("location", "unaffected"): b"safe/1",
    ("content", "unaffected"): tuples.pack((len(UNAFFECTED_BYTES), sha256(UNAFFECTED_BYTES).digest())),
    ("version", "offline"): b"LIVE",
    ("location", "offline"): b"offline/2",
    ("content", "offline"): tuples.pack((len(OFFLINE_BYTES), sha256(OFFLINE_BYTES).digest())),
}


@dataclass(frozen=True)
class TimeBracket:
    start_ns: int
    end_ns: int

    def age_of(self, event):
        assert event.start_ns <= event.end_ns <= self.start_ns <= self.end_ns
        return self.start_ns - event.end_ns, self.end_ns - event.start_ns

    def offsets(self, origin_ns):
        return self.start_ns - origin_ns, self.end_ns - origin_ns


@dataclass(frozen=True)
class SourceCommit:
    sequence: int
    version: int
    clock: TimeBracket


@dataclass(frozen=True)
class RecoveryPoints:
    logical: int
    readable_bytes: int


def persist(path, payload):
    with path.open("xb") as file:
        file.write(payload)
        file.flush()
        os.fsync(file.fileno())
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def verified_payloads(target, media, candidates, tr):
    available = {}
    for name in candidates:
        location = tr[target.key("location", name)].value
        manifest = tr[target.key("content", name)].value
        if location not in MEDIA_NAMES or manifest is None:
            continue
        try:
            content = (media / MEDIA_NAMES[location]).read_bytes()
        except FileNotFoundError:
            continue
        length, expected = tuples.unpack(manifest)
        actual = sha256(content).digest()
        if len(content) == length and actual == expected:
            available[name] = content
    return available


def verified_bytes(target, media, candidates):
    payloads = verified_payloads(target, media, candidates, target.transaction())
    return {name: (len(content), sha256(content).hexdigest()) for name, content in payloads.items()}


def recovered_byte_boundary(batches, visible, available):
    boundary = CHECKPOINT
    for batch in batches:
        if any(event.operation in ("archive", "migrate", "accept") and event.version in visible
               and event.version not in available for event in batch.events):
            break
        boundary = batch.end
    return boundary


def record_event(source, previous, sequence, operation, name, page, *, acknowledged=None):
    item = Event(sequence, operation, name, digest(page))
    started = time.monotonic_ns()
    tr = source.transaction()
    apply_change(source, tr, item, page)
    record = tuples.pack((previous, sequence, operation, name, item.page_digest, batch_digest((item,))))
    journal_key = tuples.pack_with_versionstamp(source.prefix + (
        "versioned-journal", tuples.Versionstamp.incomplete(), sequence,
    ))
    tr.set_versionstamped_key(journal_key, record)
    tr[source.key("page", item.page_digest)] = page
    if acknowledged is not None:
        tr[source.key("client-receipt", acknowledged)] = replay_identity(item, previous)
    commit(tr)
    committed = time.monotonic_ns()
    return SourceCommit(sequence, tr.get_committed_version(), TimeBracket(started, committed))


def export_post_checkpoint(source, checkpoint):
    tr = source.transaction()
    end_version = tr.get_read_version().wait()
    scope = tuples.range(source.prefix + ("versioned-journal",))
    versions, batches, pages = [], [], {}
    for row in tr.get_range(scope.start, scope.stop):
        stamp = tuples.unpack(row.key)[-2]
        version = int.from_bytes(stamp.tr_version[:8], "big")
        if version <= checkpoint:
            continue
        previous, sequence, operation, name, page_id, evidence = tuples.unpack(row.value)
        item = Event(sequence, operation, name, page_id)
        batches.append(Batch(previous, sequence, (item,), evidence))
        pages[page_id] = tr[source.key("page", page_id)].value
        versions.append(version)
    assert versions == sorted(set(versions)) and versions and checkpoint < versions[0] <= versions[-1] <= end_version
    return versions, batches, pages


def begin_recovery(target, checkpoint):
    tr = target.transaction()
    assert tr[target.key("cursor")].value == tuples.pack((CHECKPOINT,))
    assert tr[target.key("mode")].value == b"SOURCE_RUNNING"
    tr[target.key("mode")] = READONLY
    tr[target.key("checkpoint-read-version")] = tuples.pack((checkpoint,))
    tr[target.key("checkpoint-event")] = tuples.pack((CHECKPOINT,))
    tr[target.key("required-end")] = tuples.pack((END,))
    tr[target.key("recovery-source-status")] = PREFIX_ONLY
    commit(tr)


def live_versions(target, tr):
    space = tuples.range(target.prefix + ("version",))
    return {tuples.unpack(row.key)[-1] for row in tr.get_range(space.start, space.stop) if row.value == b"LIVE"}


def observe_recovery_points(target, batches, offsite, confirmed):
    tr = target.transaction()
    for key in ("cursor", "confirmed"):
        assert tr[target.key(key)].value == tuples.pack((confirmed,))
    live = live_versions(target, tr)
    verified = verified_payloads(target, offsite, live, tr)
    checkpoint_versions = {key[1] for key in INITIAL if key[0] == "version"}
    assert live & checkpoint_versions <= verified.keys()
    prefix = [batch for batch in batches if batch.end <= confirmed]
    return RecoveryPoints(confirmed, recovered_byte_boundary(prefix, live, verified))


def complete_receipt_prefix(target, tr, expected_end):
    checkpoint = tr[target.key("checkpoint-event")].value
    if checkpoint != tuples.pack((CHECKPOINT,)):
        return False
    receipts = []
    for category in ("confirmed-event", "applied"):
        span = tuples.range(target.prefix + (category,))
        rows = list(tr.get_range(span.start, span.stop, limit=RECEIPT_PROBE_LIMIT + 1))
        if len(rows) > RECEIPT_PROBE_LIMIT:
            return False
        receipts.append([(receipt_fields(row.key)[len(target.prefix) + 1:], row.value) for row in rows])
    fingerprint = tr[target.key("confirmed-receipt-digest")].value
    return not receipt_prefix_findings(checkpoint, expected_end, *receipts, fingerprint)


def recovery_visibility(target, tr):
    end = tr[target.key("required-end")].value
    boundary = receipt_fields(end)
    checkpoint = receipt_fields(tr[target.key("checkpoint-read-version")].value)
    if (len(boundary) != 1 or type(boundary[0]) is not int or boundary[0] < CHECKPOINT or
            len(checkpoint) != 1 or type(checkpoint[0]) is not int or checkpoint[0] <= 0 or
            tr[target.key("mode")].value != READONLY or
            tr[target.key("cursor")].value != end or tr[target.key("confirmed")].value != end or
            not complete_receipt_prefix(target, tr, boundary[0])):
        return set(), {}
    source_status = tr[target.key("recovery-source-status")].value
    source_loss = tr[target.key("unresolved-source-suffix")].value
    if source_status == PREFIX_ONLY and source_loss is None:
        return live_versions(target, tr), {}
    if source_status != SOURCE_LOST or source_loss is None:
        return set(), {}
    scope = tr[target.key("independent-scope")].value
    pin = tr[target.key("independent-scope-digest")].value
    if scope is None or pin != tuples.pack((source_loss, digest(scope))):
        return set(), {}
    binding = receipt_fields(source_loss)
    if (len(binding) != 4 or
            binding[:3] != (target.prefix[-1], checkpoint[0], boundary[0]) or
            type(binding[3]) is not int or binding[3] <= boundary[0]):
        return set(), {}
    proof = receipt_fields(scope)
    if len(proof) != 2 or proof[0] != binding or not isinstance(proof[1], tuple):
        return set(), {}
    dispositions = {}
    seen = set()
    for record in proof[1]:
        if not isinstance(record, tuple) or len(record) != 4:
            return set(), {}
        name, location, content, inventory = record
        if (not isinstance(name, str) or not name or name in seen or
                not isinstance(location, bytes) or not location or not isinstance(content, bytes) or
                inventory not in (b"ONLINE", b"OFFLINE")):
            return set(), {}
        seen.add(name)
        if (tr[target.key("version", name)].value == b"LIVE" and tr[target.key("location", name)].value == location and
                tr[target.key("content", name)].value == content):
            dispositions[name] = inventory
    return set(dispositions), dispositions


def logical_read_candidates(target):
    allowed, _ = recovery_visibility(target, target.transaction())
    return allowed


def refuses_apply(target, batch, pages):
    event, = batch.events
    try:
        prepare_apply(target, event, batch.predecessor, pages)
    except ReplayRejected:
        return
    raise AssertionError("unconfirmed or missing event unexpectedly prepared")


def replay_prefix(target, watermark, events, batches, pages):
    confirm_events(target, events, watermark)
    predecessor = {batch.end: batch.predecessor for batch in batches}
    for event in events:
        prepared = prepare_apply(target, event, predecessor[event.sequence], pages)
        if prepared is not None:
            commit(prepared)
        assert prepare_apply(target, event, predecessor[event.sequence], pages) is None


def replay(target, source_final, checkpoint, batches, pages, offsite):
    begin_recovery(target, checkpoint)
    # A restored historical LIVE row is not known to be safe while the
    # authoritative end is ahead of the confirmed and applied cursors.
    assert target.db[target.key("version", "old")] == b"LIVE"
    assert set(verified_bytes(target, offsite, {"old", "survivor"})) == {"old", "survivor"}
    assert not logical_read_candidates(target)
    assert not verified_bytes(target, offsite, logical_read_candidates(target))
    for delivery in (batches[1:], [batches[1], batches[0], *batches[2:]]):
        watermark, events = confirmed_prefix(CHECKPOINT, delivery, pages)
        assert (watermark, events) == (CHECKPOINT, [])
        replay_prefix(target, watermark, events, batches, pages)
        refuses_apply(target, batches[1], pages)
        assert target.db[target.key("cursor")] == tuples.pack((CHECKPOINT,))
        assert target.db[target.key("version", "old")] == b"LIVE"
        assert not logical_read_candidates(target)
        assert prepare_unlock(target) is None

    migration, = batches[2].events
    missing_page = {key: page for key, page in pages.items() if key != migration.page_digest}
    watermark, events = confirmed_prefix(CHECKPOINT, batches, missing_page)
    assert watermark == batches[1].end
    replay_prefix(target, watermark, events, batches, missing_page)
    refuses_apply(target, batches[2], missing_page)
    assert target.db[target.key("version", "old")] == b"RETIRED"
    assert target.db[target.key("location", "old")] is None
    assert target.db[target.key("location", "survivor")] == b"old/1"
    assert target.db[target.key("version", "staging-only")] is None
    gap_points = observe_recovery_points(target, batches, offsite, watermark)
    assert gap_points == RecoveryPoints(13, 13)
    assert not logical_read_candidates(target)
    assert prepare_unlock(target) is None
    print("CR4-003 physical recovery: reordered/missing predecessor suppressed logical reads; "
          f"missing migration page held both cursors at {watermark}, retirement stayed applied", flush=True)

    watermark, all_events = confirmed_prefix(CHECKPOINT, batches, pages)
    assert watermark == END
    replay_prefix(target, watermark, all_events, batches, pages)
    candidates = logical_read_candidates(target)
    assert candidates == {"survivor", "staging-only", "unaffected", "offline"}
    available = verified_bytes(target, offsite, candidates)
    assert available == {
        "survivor": (len(SURVIVOR_BYTES), sha256(SURVIVOR_BYTES).hexdigest()),
        "unaffected": (len(UNAFFECTED_BYTES), sha256(UNAFFECTED_BYTES).hexdigest()),
        "offline": (len(OFFLINE_BYTES), sha256(OFFLINE_BYTES).hexdigest()),
    }
    assert candidates - available.keys() == {"staging-only"}
    complete_points = observe_recovery_points(target, batches, offsite, watermark)
    assert complete_points == RecoveryPoints(END, batches[2].end)
    assert complete_points.readable_bytes < complete_points.logical
    survivor_path = offsite / MEDIA_NAMES[b"cold/7"]
    survivor_path.unlink()
    assert "survivor" not in verified_bytes(target, offsite, candidates)
    persist(survivor_path, b"x" * len(SURVIVOR_BYTES))
    assert "survivor" not in verified_bytes(target, offsite, candidates)
    survivor_path.unlink()
    persist(survivor_path, SURVIVOR_BYTES)
    assert verified_bytes(target, offsite, candidates) == available
    # The retired location's surviving offsite bytes never restore visibility.
    assert (offsite / MEDIA_NAMES[b"old/retire-1"]).read_bytes() == OLD_BYTES
    assert target.db[target.key("version", "old")] == b"RETIRED"
    assert target.db[target.key("location", "old")] is None
    assert target.db[target.key("location", "survivor")] == b"cold/7"
    for name in ("old", "survivor", "staging-only", "unaffected", "offline"):
        for category in ("version", "location"):
            key = target.key(category, name)
            assert target.db[key] == source_final.get(key)
    receipts = tuples.range(target.prefix + ("applied",))
    actual = [row.value for row in target.db.get_range(receipts.start, receipts.stop)]
    assert actual == [replay_identity(batch.events[0], batch.predecessor) for batch in batches]
    assert target.db[target.key("mode")] == READONLY
    assert prepare_unlock(target) is None
    verify_visibility_receipts(target, offsite, "known prefix")
    print(f"CR4-003 physical recovery: replayed {len(actual)} exact-once receipts through {watermark}; "
          "old version retired, survivor relocated, no auto-unlock", flush=True)
    print(f"CR4-003 byte evidence: logical_watermark={watermark} byte_watermark={complete_points.readable_bytes}; "
          f"survivor verified {available['survivor'][0]} B SHA-256 {available['survivor'][1]}; "
          "missing/corrupt media suppressed; staging-only source bytes unavailable offsite", flush=True)
    return gap_points, complete_points


def print_time_rpo(observed, cut, gap_points, complete_points):
    assert all(
        previous.clock.end_ns <= later.clock.start_ns
        for previous, later in zip(observed, observed[1:])
    )
    by_sequence = {event.sequence: event for event in observed}
    assert len(by_sequence) == len(observed)
    assert [event.version for event in observed] == sorted({event.version for event in observed})
    origin = observed[0].clock.start_ns
    brackets = {event.sequence: event.clock.offsets(origin) for event in observed}

    def milliseconds(bounds):
        low, high = bounds
        return f"[{low / 1_000_000:.3f}, {high / 1_000_000:.3f}]"

    def age(sequence):
        return milliseconds(cut.age_of(by_sequence[sequence].clock))

    last = observed[-1]
    print(f"AT-051 shared monotonic clock (ns relative to first source commit attempt): "
          f"source commit brackets={brackets}; source loss bracket={cut.offsets(origin)}; "
          f"latest source acknowledgement seq={last.sequence}, FDB version={last.version}, "
          f"age at loss in ms={age(last.sequence)}", flush=True)
    # Both scenario points are retained observations of authenticated replay and
    # verified fixture bytes. The same actual source process stop is the cut.
    for case, points in (("missing migration page", gap_points),
                         ("complete prefix and local-only Staging", complete_points)):
        gap = (0, 0)
        if points.logical != points.readable_bytes:
            gap = by_sequence[points.logical].clock.age_of(by_sequence[points.readable_bytes].clock)
        print(f"AT-051 {case}: logical seq={points.logical} RPO_ms={age(points.logical)}; "
              f"readable-byte seq={points.readable_bytes} RPO_ms={age(points.readable_bytes)}; "
              f"logical-to-byte gap_ms={milliseconds(gap)}",
              flush=True)


def record_lost_tail(source, work, checkpoint, last_confirmed_version):
    page = b"delete acknowledged on source, missing after site loss"
    event = Event(LOST_TAIL, "retire", "survivor", digest(page))
    deletion = record_event(
        source, END, LOST_TAIL, event.operation, event.version, page, acknowledged=DELETE_OPERATION)
    assert deletion.version > last_confirmed_version
    assert source.db[source.key("version", "survivor")] == b"RETIRED"
    assert source.db[source.key("location", "survivor")] is None
    assert source.db[source.key("client-receipt", DELETE_OPERATION)] == replay_identity(event, END)

    # Stand-in for a separately retained, authenticated reconciliation export.
    # It attests only the two listed objects, never the lost delete itself.
    tr = source.transaction()
    covered = []
    for name, expected_location, inventory in (("unaffected", b"safe/1", b"ONLINE"),
                                                 ("offline", b"offline/2", b"OFFLINE")):
        assert tr[source.key("version", name)].value == b"LIVE"
        location = tr[source.key("location", name)].value
        assert location == expected_location
        covered.append((name, location, tr[source.key("content", name)].value, inventory))
    evidence = work / "independent-scope"
    payload = tuples.pack(((RUN, checkpoint, END, LOST_TAIL), tuple(covered)))
    persist(evidence, payload)
    return evidence, digest(payload), deletion


def public_recovery_view(target, media):
    tr = target.transaction()
    allowed, dispositions = recovery_visibility(target, tr)
    offline = {name for name, inventory in dispositions.items() if inventory == b"OFFLINE"}
    return verified_payloads(target, media, allowed - offline, tr), offline


def verify_visibility_receipts(target, media, boundary_name):
    expected_view = public_recovery_view(target, media)
    assert expected_view[0]
    confirmed = target.key("confirmed-event", 11)
    receipt = target.key("applied", 11)
    missing = target.db[receipt]
    assert missing is not None and target.db[confirmed] == missing
    sequence, previous, operation, _, page_digest = tuples.unpack(missing)
    broken_link = tuples.pack((sequence, previous - 1, operation, "old", page_digest))
    changed_identity = tuples.pack((sequence, previous, operation, "different-version", page_digest))
    for changes in (
        {receipt: None},
        {receipt: None, confirmed: None},
        {receipt: b"invalid"},
        {receipt: b"invalid", confirmed: b"invalid"},
        {receipt: broken_link, confirmed: broken_link},
        {receipt: changed_identity, confirmed: changed_identity},
        {target.key("confirmed-receipt-digest"): None},
        {target.key("applied", END + 1): missing},
        {target.key("checkpoint-event"): None},
        {target.key("checkpoint-event"): tuples.pack((END,))},
    ):
        tr = target.transaction()
        for key, value in changes.items():
            if value is None:
                del tr[key]
            else:
                tr[key] = value
        assert recovery_visibility(target, tr) == (set(), {}), (
            boundary_name, "exposed recovery candidates despite incomplete applied evidence")
        tr.cancel()

    late = target.transaction()
    assert recovery_visibility(target, late)[0]
    late[target.key("visibility-test")] = b"prepared"
    tr = target.transaction()
    del tr[receipt]
    commit(tr)
    try:
        assert public_recovery_view(target, media) == ({}, set())
        expect_conflict(late)
        assert target.db[target.key("visibility-test")] is None
    finally:
        target.db[receipt] = missing
    assert public_recovery_view(target, media) == expected_view
    print(f"AT-045 {boundary_name}: ten incomplete or altered receipt and checkpoint variants blocked; "
          "native 1020 rejected a concurrent stale visibility decision; restoring the receipt restored eligible reads",
          flush=True)


def verify_source_offline(source):
    unavailable = source.transaction()
    unavailable.options.set_timeout(700)
    try:
        unavailable[source.key("client-receipt", DELETE_OPERATION)].wait()
    except fdb.FDBError as error:
        assert error.code == 1031, error
    else:
        raise AssertionError("isolated source should be unavailable")


def verify_lost_tail(target, checkpoint, media, evidence, evidence_digest, delete_version):
    loss = tuples.pack((RUN, checkpoint, END, LOST_TAIL))
    assert target.db[target.key("unresolved-source-suffix")] == loss
    assert public_recovery_view(target, media) == ({}, set())
    baseline = tuple(target.db[target.key(key)] for key in ("cursor", "confirmed", "mode"))
    assert baseline == (tuples.pack((END,)), tuples.pack((END,)), READONLY)
    for key in ("confirmed-event", "applied"):
        assert target.db[target.key(key, LOST_TAIL)] is None
    assert target.db[target.key("client-receipt", DELETE_OPERATION)] is None
    assert target.db[target.key("version", "survivor")] == b"LIVE"
    stale_media = verified_bytes(target, media, {"survivor", "unaffected"})
    assert stale_media["survivor"] == (len(SURVIVOR_BYTES), sha256(SURVIVOR_BYTES).hexdigest())
    assert stale_media["unaffected"] == (len(UNAFFECTED_BYTES), sha256(UNAFFECTED_BYTES).hexdigest())
    assert public_recovery_view(target, media) == ({}, set())

    authentic_scope = evidence.read_bytes()
    binding, covered = tuples.unpack(authentic_scope)
    target.db[target.key("independent-scope")] = authentic_scope
    assert public_recovery_view(target, media) == ({}, set())

    # The authorized digest models a separate retained evidence channel. Even
    # a digest matching the wrong checkpoint must not authorize these rows.
    stale_scope = tuples.pack(((RUN, checkpoint - 1, END, LOST_TAIL), covered))
    target.db[target.key("independent-scope")] = stale_scope
    target.db[target.key("independent-scope-digest")] = tuples.pack((loss, digest(stale_scope)))
    assert public_recovery_view(target, media) == ({}, set())
    conflicting = tuples.pack((binding, (*covered, covered[0])))
    target.db[target.key("independent-scope")] = conflicting
    target.db[target.key("independent-scope-digest")] = tuples.pack((loss, digest(conflicting)))
    assert public_recovery_view(target, media) == ({}, set())
    target.db[target.key("independent-scope-digest")] = tuples.pack((loss, evidence_digest))
    target.db[target.key("independent-scope")] = tuples.pack(
        (binding, tuple((name, location, content, b"ONLINE") for name, location, content, _ in covered)))
    assert public_recovery_view(target, media) == ({}, set())
    target.db[target.key("independent-scope")] = authentic_scope
    expected_view = ({"unaffected": UNAFFECTED_BYTES}, {"offline"})
    assert public_recovery_view(target, media) == expected_view
    verify_visibility_receipts(target, media, "source-loss scope")

    # A surviving or reappearing file cannot change the attested offline
    # classification, even when the stale bytes pass full SHA-256 validation.
    persist(media / MEDIA_NAMES[b"offline/2"], OFFLINE_BYTES)
    assert "offline" in verified_bytes(target, media, {"offline"})
    assert public_recovery_view(target, media) == expected_view

    for key in ("unresolved-source-suffix", "recovery-source-status"):
        tr = target.transaction()
        del tr[target.key(key)]
        assert recovery_visibility(target, tr) == (set(), {})
        tr.cancel()

    # A partial restored authority without either cursor or the required
    # boundary must not confuse matching absent values with a complete prefix.
    tr = target.transaction()
    for key in ("required-end", "cursor", "confirmed", "unresolved-source-suffix"):
        del tr[target.key(key)]
    tr[target.key("recovery-source-status")] = PREFIX_ONLY
    assert recovery_visibility(target, tr) == (set(), {})
    tr.cancel()
    assert target.db[target.key("version", "offline")] == b"LIVE"
    assert target.db[target.key("version", "survivor")] == b"LIVE"
    assert tuple(target.db[target.key(key)] for key in ("cursor", "confirmed", "mode")) == baseline

    # Administrative markers and a verified surviving replica cannot
    # clear the unresolved loss or promote local-only Staging.
    tr = target.transaction()
    for prerequisite in ("old-incarnation-fenced", "policy", "approval"):
        tr[target.key(prerequisite)] = b"verified"
    tr[target.key("external-media-proof", b"cold/7")] = b"verified"
    tr[target.key("verified-generation", b"cold/7")] = b"7"
    commit(tr)
    assert prepare_unlock(target) is None
    assert public_recovery_view(target, media) == ({"unaffected": UNAFFECTED_BYTES}, {"offline"})
    print(f"AT-045 native restore: scope unknown after source loss, "
          f"offsite confirmed/applied={END}, acknowledged delete={LOST_TAIL} "
          f"(source FDB commit version {delete_version}) absent; "
          "valid old bytes denied globally, then only reconciled unaffected bytes exposed; "
          "unpinned, changed, duplicate or stale scope denied; absent watermarks or missing loss markers denied; "
          "valid reappearing offline bytes denied and write unlock remained blocked", flush=True)


def prepare_source(source, work):
    tr = source.transaction()
    for key, value in INITIAL.items():
        tr[source.key(*key)] = value
    commit(tr)
    root, offsite, staging = (work / name for name in ("backup", "offsite-media", "source-staging"))
    for directory in (root, offsite, staging):
        directory.mkdir()
    for location, data in ((b"old/retire-1", OLD_BYTES), (b"old/1", SURVIVOR_BYTES),
                           (b"safe/1", UNAFFECTED_BYTES), (b"offline/2", OFFLINE_BYTES)):
        persist(offsite / MEDIA_NAMES[location], data)
    return root, offsite, staging


def capture_source_backup(source, backup_cli, source_config, root):
    start_version, initial = snapshot(source.db)
    run_cli(backup_cli, "start", "-C", str(source_config), "-d", root.as_uri(), "-w")
    entries = [path for path in root.iterdir() if path.is_dir() and not path.is_symlink()]
    backup, = entries
    checkpoint = checkpoint_version(backup_cli, backup.as_uri(), source_config)
    assert checkpoint >= start_version and snapshot(source.db)[1] == initial
    return backup, checkpoint, initial


def capture_post_backup_events(source, checkpoint, offsite, staging):
    observed = [
        record_event(source, CHECKPOINT, 11, "retire", "old", b"confirmed-delete"),
        record_event(source, 11, 13, "archive", "old", b"stale-post-backup-location"),
    ]
    persist(offsite / MEDIA_NAMES[b"cold/7"], SURVIVOR_BYTES)
    observed.append(record_event(
        source, 13, 16, "migrate", "survivor", tuples.pack((b"old/1", b"cold/7"))))
    persist(staging / "only-local", STAGING_BYTES)
    observed.append(record_event(source, 16, END, "accept", "staging-only", b"local-staging"))
    versions, batches, pages = export_post_checkpoint(source, checkpoint)
    assert len(batches) == len(pages) == 4
    assert list(zip(versions, (batch.end for batch in batches))) == [
        (event.version, event.sequence) for event in observed
    ]
    return versions, batches, pages, observed


def exercise(release, tools, work):
    backup_cli, restore_cli, agent_binary = tools
    with (local_cluster(release, with_process=True, storage_engine="ssd") as (source_db, source_server),
          local_cluster(release, with_process=True, storage_engine="ssd") as (target_db, target_server)):
        source_config = isolated_config(source_server)
        target_config = isolated_config(target_server)
        assert source_config != target_config and source_config.read_bytes() != target_config.read_bytes()
        assert not snapshot(source_db)[1] and not snapshot(target_db)[1]
        source, target = Probe(source_db, RUN), Probe(target_db, RUN)
        root, offsite, staging = prepare_source(source, work)
        with (agent(agent_binary, source_config, work / "source-agent.log"),
              agent(agent_binary, target_config, work / "target-agent.log")):
            backup, checkpoint, initial = capture_source_backup(source, backup_cli, source_config, root)
            versions, batches, pages, observed = capture_post_backup_events(source, checkpoint, offsite, staging)
            _, source_final = snapshot(source_db)

            run_cli(restore_cli, "start", "--dest-cluster-file", str(target_config),
                    "-r", backup.as_uri(), "-v", str(checkpoint), "--user-data", "-w")
            _, restored = snapshot(target_db)
            assert restored == initial and snapshot(source_db)[1] == source_final
            print(f"FDB {VERSION}: native restored {len(restored)} user keys at {checkpoint}; "
                  f"post-backup event commit versions={versions}; checkpoint SHA-256 {keyspace_digest(restored)}",
                  flush=True)
            gap_points, complete_points = replay(target, source_final, checkpoint, batches, pages, offsite)
            assert (staging / "only-local").read_bytes() == STAGING_BYTES
            assert snapshot(source_db)[1] == source_final
            route = target_db[target.key("location", "survivor")]
            verified = verified_bytes(target, offsite, {"survivor"})
            assert route == b"cold/7" and "survivor" in verified
            exercise_format_permit(source_db, checkpoint, gap_points, complete_points,
                                   route, verified["survivor"][1])
            for position in (b"old/1", route):
                assert (offsite / MEDIA_NAMES[position]).read_bytes() == SURVIVOR_BYTES
            evidence, evidence_digest, deletion = record_lost_tail(source, work, checkpoint, versions[-1])
            observed.append(deletion)
        # The disaster cutover publishes the quarantine before probing source
        # reachability or considering any restored bytes for public reads.
        quarantine = target.transaction()
        quarantine[target.key("recovery-source-status")] = SOURCE_LOST
        quarantine[target.key("unresolved-source-suffix")] = tuples.pack((RUN, checkpoint, END, LOST_TAIL))
        commit(quarantine)
        stop_requested = time.monotonic_ns()
        source_server.terminate()
        source_server.wait(timeout=10)
        cut = TimeBracket(stop_requested, time.monotonic_ns())
        verify_source_offline(source)
        print_time_rpo(observed, cut, gap_points, complete_points)
        unavailable_media = work / "offline.bundle"
        (offsite / MEDIA_NAMES[b"offline/2"]).rename(unavailable_media)
        verify_lost_tail(target, checkpoint, offsite, evidence, evidence_digest, deletion.version)
        assert unavailable_media.read_bytes() == OFFLINE_BYTES


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    parser.add_argument("client_root", type=Path, help="locally verified FDB client package root with usr/")
    args = parser.parse_args()
    if not __debug__:
        parser.error("the probe requires enabled assertions")
    release = args.release.resolve()
    tools = backup_tools(release, args.client_root.resolve())
    fdb.api_version(740)
    with tempfile.TemporaryDirectory(prefix="cryovault-physical-replay-") as run:
        exercise(release, tools, Path(run))


if __name__ == "__main__":
    main()
