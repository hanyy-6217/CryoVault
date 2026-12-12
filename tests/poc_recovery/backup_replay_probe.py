"""CR4-003: apply post-checkpoint events after a verified native FDB restore."""

import argparse
from hashlib import sha256
import os
from pathlib import Path
import tempfile

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import Probe, commit, local_cluster
from tests.poc_recovery.backup_restore_probe import (
    VERSION, agent, backup_tools, checkpoint_version, isolated_config, keyspace_digest, run_cli, snapshot,
)
from tests.poc_recovery.disaster_probe import (
    CHECKPOINT, END, READONLY, ReplayRejected, apply_change, confirm_events, prepare_apply, prepare_unlock,
    replay_identity,
)
from tests.poc_recovery.replay_probe import Batch, Event, batch_digest, confirmed_prefix, digest

RUN = "physical-replay"
OLD_BYTES = b"protected bytes for a subsequently retired version" * 100
SURVIVOR_BYTES = b"protected survivor contents moved after the checkpoint" * 100
STAGING_BYTES = b"accepted only on local source staging" * 100
MEDIA_NAMES = {b"old/retire-1": "old.bundle", b"old/1": "survivor-before.bundle",
               b"cold/7": "survivor-after.bundle"}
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
}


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


def verified_bytes(target, media, candidates):
    tr = target.transaction()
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
            available[name] = (length, actual.hex())
    return available


def recovered_byte_boundary(batches, visible, available):
    boundary = CHECKPOINT
    for batch in batches:
        if any(event.operation in ("archive", "migrate", "accept") and event.version in visible
               and event.version not in available for event in batch.events):
            break
        boundary = batch.end
    return boundary


def record_event(source, previous, sequence, operation, name, page):
    item = Event(sequence, operation, name, digest(page))
    tr = source.transaction()
    apply_change(source, tr, item, page)
    record = tuples.pack((previous, sequence, operation, name, item.page_digest, batch_digest((item,))))
    journal_key = tuples.pack_with_versionstamp(source.prefix + (
        "versioned-journal", tuples.Versionstamp.incomplete(), sequence,
    ))
    tr.set_versionstamped_key(journal_key, record)
    tr[source.key("page", item.page_digest)] = page
    commit(tr)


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
    tr[target.key("required-end")] = tuples.pack((END,))
    commit(tr)


def logical_read_candidates(target):
    tr = target.transaction()
    end = tr[target.key("required-end")].value
    if (tr[target.key("mode")].value != READONLY or
            tr[target.key("cursor")].value != end or tr[target.key("confirmed")].value != end):
        return set()
    space = tuples.range(target.prefix + ("version",))
    return {tuples.unpack(row.key)[-1] for row in tr.get_range(space.start, space.stop) if row.value == b"LIVE"}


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


def replay(target, source, checkpoint, batches, pages, offsite):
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
    assert not logical_read_candidates(target)
    assert prepare_unlock(target) is None
    print("CR4-003 physical recovery: reordered/missing predecessor suppressed logical reads; "
          f"missing migration page held both cursors at {watermark}, retirement stayed applied", flush=True)

    watermark, all_events = confirmed_prefix(CHECKPOINT, batches, pages)
    assert watermark == END
    replay_prefix(target, watermark, all_events, batches, pages)
    candidates = logical_read_candidates(target)
    assert candidates == {"survivor", "staging-only"}
    available = verified_bytes(target, offsite, candidates)
    assert available == {"survivor": (len(SURVIVOR_BYTES), sha256(SURVIVOR_BYTES).hexdigest())}
    assert candidates - available.keys() == {"staging-only"}
    byte_watermark = recovered_byte_boundary(batches, candidates, available)
    assert byte_watermark == batches[2].end and byte_watermark < watermark
    survivor_path = offsite / MEDIA_NAMES[b"cold/7"]
    survivor_path.unlink()
    assert not verified_bytes(target, offsite, candidates)
    persist(survivor_path, b"x" * len(SURVIVOR_BYTES))
    assert not verified_bytes(target, offsite, candidates)
    survivor_path.unlink()
    persist(survivor_path, SURVIVOR_BYTES)
    assert verified_bytes(target, offsite, candidates) == available
    # The retired location's surviving offsite bytes never restore visibility.
    assert (offsite / MEDIA_NAMES[b"old/retire-1"]).read_bytes() == OLD_BYTES
    assert target.db[target.key("version", "old")] == b"RETIRED"
    assert target.db[target.key("location", "old")] is None
    assert target.db[target.key("location", "survivor")] == b"cold/7"
    for name in ("old", "survivor", "staging-only"):
        for category in ("version", "location"):
            assert target.db[target.key(category, name)] == source.db[source.key(category, name)]
    receipts = tuples.range(target.prefix + ("applied",))
    actual = [row.value for row in target.db.get_range(receipts.start, receipts.stop)]
    assert actual == [replay_identity(batch.events[0], batch.predecessor) for batch in batches]
    assert target.db[target.key("mode")] == READONLY
    assert prepare_unlock(target) is None
    print(f"CR4-003 physical recovery: replayed {len(actual)} exact-once receipts through {watermark}; "
          "old version retired, survivor relocated, no auto-unlock", flush=True)
    print(f"CR4-003 byte evidence: logical_watermark={watermark} byte_watermark={byte_watermark}; "
          f"survivor verified {available['survivor'][0]} B SHA-256 {available['survivor'][1]}; "
          "missing/corrupt media suppressed; staging-only source bytes unavailable offsite", flush=True)


def exercise(release, tools, work):
    backup_cli, restore_cli, agent_binary = tools
    with (local_cluster(release, with_process=True, storage_engine="ssd") as (source_db, source_server),
          local_cluster(release, with_process=True, storage_engine="ssd") as (target_db, target_server)):
        source_config = isolated_config(source_server)
        target_config = isolated_config(target_server)
        assert source_config != target_config and source_config.read_bytes() != target_config.read_bytes()
        assert not snapshot(source_db)[1] and not snapshot(target_db)[1]
        source, target = Probe(source_db, RUN), Probe(target_db, RUN)
        tr = source.transaction()
        for key, value in INITIAL.items():
            tr[source.key(*key)] = value
        commit(tr)
        start_version, initial = snapshot(source_db)

        root = work / "backup"
        root.mkdir()
        offsite, staging = work / "offsite-media", work / "source-staging"
        offsite.mkdir()
        staging.mkdir()
        persist(offsite / MEDIA_NAMES[b"old/retire-1"], OLD_BYTES)
        persist(offsite / MEDIA_NAMES[b"old/1"], SURVIVOR_BYTES)
        with (agent(agent_binary, source_config, work / "source-agent.log"),
              agent(agent_binary, target_config, work / "target-agent.log")):
            run_cli(backup_cli, "start", "-C", str(source_config), "-d", root.as_uri(), "-w")
            entries = [path for path in root.iterdir() if path.is_dir() and not path.is_symlink()]
            backup, = entries
            checkpoint = checkpoint_version(backup_cli, backup.as_uri(), source_config)
            assert checkpoint >= start_version and snapshot(source_db)[1] == initial

            record_event(source, CHECKPOINT, 11, "retire", "old", b"confirmed-delete")
            record_event(source, 11, 13, "archive", "old", b"stale-post-backup-location")
            persist(offsite / MEDIA_NAMES[b"cold/7"], SURVIVOR_BYTES)
            record_event(source, 13, 16, "migrate", "survivor", tuples.pack((b"old/1", b"cold/7")))
            persist(staging / "only-local", STAGING_BYTES)
            record_event(source, 16, END, "accept", "staging-only", b"local-staging")
            versions, batches, pages = export_post_checkpoint(source, checkpoint)
            assert len(batches) == len(pages) == 4
            _, source_final = snapshot(source_db)

            run_cli(restore_cli, "start", "--dest-cluster-file", str(target_config),
                    "-r", backup.as_uri(), "-v", str(checkpoint), "--user-data", "-w")
            _, restored = snapshot(target_db)
            assert restored == initial and snapshot(source_db)[1] == source_final
            print(f"FDB {VERSION}: native restored {len(restored)} user keys at {checkpoint}; "
                  f"post-backup event commit versions={versions}; checkpoint SHA-256 {keyspace_digest(restored)}",
                  flush=True)
            replay(target, source, checkpoint, batches, pages, offsite)
            assert (staging / "only-local").read_bytes() == STAGING_BYTES
            assert snapshot(source_db)[1] == source_final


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
