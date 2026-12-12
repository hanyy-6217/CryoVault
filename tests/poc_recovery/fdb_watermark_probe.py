"""CR4-003 subset: acknowledgement and replay on isolated FDB databases."""

import argparse
from pathlib import Path

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import commit, expect_conflict, local_cluster
from tests.poc_recovery.remote_ack_probe import (
    CHECKPOINT, CONSUMERS, PREFIX_SCAN_LIMIT, assert_intact, deterministic,
    exercise_unknown, exported, reconnect_integrity,
)
from tests.poc_recovery.replay_probe import digest
from tests.poc_recovery.target_rebuild_probe import Source, Target, exercise_rebuild


def key(*suffix):
    return tuples.pack(("cryovault-dr-probe",) + suffix)


def transaction(db):
    tr = db.create_transaction()
    tr.options.set_timeout(4_000)
    return tr


def prepare_ack(db, sequence):
    tr = transaction(db)
    current = tuples.unpack(tr[key("watermark")].value)[0]
    record = tr[key("event", sequence)].value
    if not record:
        return None
    predecessor, page_id = tuples.unpack(record)
    if current != predecessor:
        return None
    page = tr[key("page", page_id)].value
    if page is None or digest(page) != page_id:
        return None
    tr[key("watermark")] = tuples.pack((sequence,))
    return tr


def replay_visible(db):
    tr = transaction(db)
    watermark = tuples.unpack(tr[key("watermark")].value)[0]
    # The fixture expects source coverage through 18 before serving the scope.
    if watermark != 18:
        return None
    visible = {"old", "unchanged"}
    for seq in (13, 18):
        record = tr[key("event", seq)].value
        if not record:
            return None
        _, page_id = tuples.unpack(record)
        page = tr[key("page", page_id)].value
        if page is None or digest(page) != page_id:
            return None
        action, separator, version = page.decode("ascii").partition(":")
        if not separator:
            return None
        if action == "retire":
            visible.discard(version)
        elif action != "archive":
            return None
    return visible


def exercise(primary, replica):
    events = [(10, 13, b"retire:old"), (13, 18, b"archive:old")]
    tr = transaction(primary)
    for prev, sequence, body in events:
        page_id = digest(body)
        tr[key("event", sequence)] = tuples.pack((prev, page_id))
        tr[key("page", page_id)] = body
    commit(tr)

    replica[key("watermark")] = tuples.pack((10,))
    first_id, second_id = [digest(record[2]) for record in events]
    replica[key("event", 18)] = primary[key("event", 18)]
    replica[key("page", second_id)] = primary[key("page", second_id)]
    assert prepare_ack(replica, 18) is None
    assert replay_visible(replica) is None

    replica[key("event", 13)] = primary[key("event", 13)]
    assert prepare_ack(replica, 13) is None
    assert replay_visible(replica) is None
    replica[key("page", first_id)] = b"corrupt"
    assert prepare_ack(replica, 13) is None

    replica[key("page", first_id)] = primary[key("page", first_id)]
    duplicate = prepare_ack(replica, 13)
    commit(prepare_ack(replica, 13))
    expect_conflict(duplicate)
    assert prepare_ack(replica, 13) is None
    assert replay_visible(replica) is None
    commit(prepare_ack(replica, 18))
    assert replay_visible(replica) == {"unchanged"}

    del replica[key("page", first_id)]
    assert replay_visible(replica) is None
    print("Independent FDB endpoints: predecessor, missing/corrupted page, duplicate acknowledgement and deleted version assertions passed")


def rolling_checkpoint(primary, replica):
    source, target = Source(primary, "live-checkpoint"), Target(replica, "live-checkpoint")
    incarnation = (1, "current")
    source.seed()
    target.start(incarnation)
    commit(source.activate(None, incarnation, CHECKPOINT))
    exports = []
    for predecessor in range(CHECKPOINT, CHECKPOINT + PREFIX_SCAN_LIMIT + 1):
        end = predecessor + 1
        export = exported(predecessor, (end, f"archive:version-{end}", str(end).encode()))
        exports.append(export)
        source.source_seed(export, retain_until=0)
        commit(target.store_content(export))
        if len(exports) > PREFIX_SCAN_LIMIT:
            break
        receipt = source.receipt(export)
        commit(target.prepare_target_confirmation(receipt))
        commit(source.accept(target.deliver(receipt)))

    through = exports[-2][1]
    next_export = exports[-1]
    next_receipt = source.receipt(next_export)
    assert target.prepare_target_confirmation(next_receipt) is None
    assert_intact(source, next_export)
    assert target.roll_checkpoint(source.observed_checkpoint()) is None

    # Model the durable applied checkpoint using the actual verified event rows.
    applied = target.transaction()
    for export in exports[:-1]:
        rows = target.verified_rows(applied, target.receipt(export))
        assert rows is not None
        for _, record in rows:
            action, _ = tuples.unpack(record)
            operation, version = action.split(":")
            assert operation == "archive"
            applied[target.key("version", version)] = b"LIVE"
    applied[target.key("checkpoint-applied")] = tuples.pack((through,))
    commit(applied)
    assert target.roll_checkpoint(source.observed_checkpoint()) is None
    for key in (source.key("supported-checkpoint"), *(source.key("consumer", name) for name in CONSUMERS)):
        primary[key] = tuples.pack((through,))
    for export in exports[:-1]:
        commit(source.prepare_trim(export[1], 1))
    proof = source.observed_checkpoint()
    assert proof == tuples.pack((source.identity, incarnation, through))
    assert target.roll_checkpoint(tuples.pack((source.identity, (2, "other"), through))) is None
    applied_key = target.key("checkpoint-applied")
    del replica[applied_key]
    assert target.roll_checkpoint(proof) is None
    replica[applied_key] = tuples.pack((through,))

    earlier_page = exports[0][3][0]
    sequence, page_id, body = earlier_page
    page_key = target.key("manifest", sequence, page_id)
    pending = target.roll_checkpoint(proof)
    assert pending is not None
    del replica[page_key]
    expect_conflict(pending)
    assert target.roll_checkpoint(proof) is None
    replica[page_key] = body
    commit(target.roll_checkpoint(proof))
    target = Target(replica, "live-checkpoint")
    assert target.roll_checkpoint(proof) is None
    assert target.deliver(target.receipt(exports[0])) is None
    del replica[target.key("receipt", exports[0][1])]
    commit(target.prepare_target_confirmation(next_receipt))
    commit(source.accept(target.deliver(next_receipt)))
    assert primary[source.cutoff] == tuples.pack((through,))
    assert all(item is None for export in exports[:-1]
               for group in source.snapshot_content(export) for item in group)
    assert_intact(source, next_export)
    assert replica[target.key("version", f"version-{through}")] == b"LIVE"
    print(f"P4-14: rolled the live target after {PREFIX_SCAN_LIMIT} confirmed ranges, "
          f"stale roll conflicted (1020), resumed at {through} and confirmed {next_export[1]}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release_dir", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("the probe requires enabled assertions")
    fdb.api_version(740)
    release = args.release_dir.resolve()
    with local_cluster(release, with_process=True) as (primary, source_process):
        with local_cluster(release, with_process=True) as (replica, target_process):
            exercise(primary, replica)
            deterministic(primary, replica)
            rolling_checkpoint(primary, replica)
            reconnect_integrity(primary, replica, target_process)
            with local_cluster(release) as rebuilt:
                exercise_rebuild(primary, replica, rebuilt)
            exercise_unknown(primary, source_process, replica, target_process)


if __name__ == "__main__":
    main()
