"""CR4-003 subset: acknowledgement and replay on isolated FDB databases."""

import argparse
from pathlib import Path

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import commit, expect_conflict, local_cluster
from tests.poc_recovery.remote_ack_probe import deterministic, exercise_unknown, reconnect_integrity
from tests.poc_recovery.replay_probe import digest
from tests.poc_recovery.target_rebuild_probe import exercise_rebuild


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
            reconnect_integrity(primary, replica, target_process)
            with local_cluster(release) as rebuilt:
                exercise_rebuild(primary, replica, rebuilt)
            exercise_unknown(primary, source_process, replica, target_process)


if __name__ == "__main__":
    main()
