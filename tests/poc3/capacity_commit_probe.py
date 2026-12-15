"""Exercise the capacity batch receipt against a disposable native FDB."""

import argparse
import json
from pathlib import Path
import time

import fdb
import fdb.tuple as tuples

from tests.poc3.capacity_calibration import (
    READ_PAGE_ATTEMPTS, commit_batch, expected_rows, fetch_metadata_page, verify_full,
)
from tests.poc4.fdb_probe import commit, local_cluster


def exercise(db):
    marker = tuples.pack(("capacity-commit-test", "receipt"))
    count = tuples.pack(("capacity-commit-test", "mutations"))
    deadline = time.monotonic() + 15

    def mutate(tr):
        prior = tr[count].value
        value = 0 if prior is None else tuples.unpack(prior)[0]
        tr[count] = tuples.pack((value + 1,))

    def lost_reply(tr):
        commit(tr)
        raise fdb.FDBError(1021)

    committed_version, latency, errors = commit_batch(db, marker, (0, 1), 0, mutate, deadline, send=lost_reply)
    assert latency is None and errors == {1021: 1}
    begin, end, stamp = tuples.unpack(db[marker])
    assert (begin, end) == (0, 1) and committed_version == int.from_bytes(stamp.tr_version[:8], "big")
    assert tuples.unpack(db[count]) == (1,)

    original = []
    submitted = []

    def late_commit(tr):
        if not original:
            original.append(tr)
            raise fdb.FDBError(1031)
        commit(original[0])
        submitted.append(original[0].get_committed_version())
        commit(tr)

    committed_version, latency, errors = commit_batch(db, marker, (1, 2), 0, mutate, deadline, send=late_commit)
    assert latency is None and errors == {1031: 1, 1020: 1} and submitted == [committed_version]
    assert tuples.unpack(db[count]) == (2,)

    rejected = []

    def timeout_before_send(tr):
        if not rejected:
            tr.cancel()
            rejected.append(True)
            raise fdb.FDBError(1031)
        commit(tr)

    _, latency, errors = commit_batch(db, marker, (2, 3), 0, mutate, deadline, send=timeout_before_send)
    assert latency is not None and errors == {1031: 1}
    assert tuples.unpack(db[count]) == (3,)

    def timeout_after_send(tr):
        commit(tr)
        raise fdb.FDBError(1031)

    _, latency, errors = commit_batch(db, marker, (3, 4), 0, mutate, deadline, send=timeout_after_send)
    assert latency is None and errors == {1031: 1}
    try:
        commit_batch(db, marker, (5, 6), 0, mutate, deadline)
    except RuntimeError as error:
        assert "disagrees with the write cursor" in str(error)
    else:
        raise AssertionError("noncontiguous calibration batch was admitted")
    assert tuples.unpack(db[count]) == (4,)
    print(json.dumps({"committed_mutations": 4, "post_commit_unknown_reconciled": True,
                      "post_commit_timeout_reconciled": True,
                      "late_original_won": True, "late_conflict_code": 1020,
                      "pre_commit_timeout_retried": True, "noncontiguous_batch_rejected": True}, sort_keys=True))


def exercise_readback(db):
    count, versions, chunks = 45, 3, 4
    tr = db.create_transaction()
    expected_count = 0
    for key, value in expected_rows(count, versions, chunks):
        tr[key] = value
        expected_count += 1
    commit(tr)
    clean = verify_full(db, count, versions, chunks, 20)
    assert clean["keys"] == expected_count and not clean["retried_errors"]

    calls = []

    def interrupt_pages(tr, cursor, stop):
        calls.append(tr)
        if len(calls) == 1:
            tr.options.set_timeout(1)
            time.sleep(0.05)
            try:
                fetch_metadata_page(tr, cursor, stop)
            except fdb.FDBError as error:
                assert error.code == 1031
                raise
            raise AssertionError("expected native FDB read timeout")
        page = fetch_metadata_page(tr, cursor, stop)
        if len(calls) == 3:
            assert page, "expected rows on the second page"
            raise fdb.FDBError(1007)
        if len(calls) == 6:
            assert not page, "expected terminal empty page"
            raise fdb.FDBError(1009)
        return page

    recovered = verify_full(db, count, versions, chunks, 20, fetch=interrupt_pages)
    assert recovered["retried_errors"] == {1007: 1, 1009: 1, 1031: 1}
    for field in ("keys", "encoded_bytes", "content_sha256"):
        assert recovered[field] == clean[field]

    failures = []

    def never_return(tr, cursor, stop):
        failures.append(tr)
        raise fdb.FDBError(1031)

    try:
        verify_full(db, count, versions, chunks, 20, fetch=never_return)
    except fdb.FDBError as error:
        assert error.code == 1031 and len(failures) == READ_PAGE_ATTEMPTS
    else:
        raise AssertionError("expired page retry budget produced a result")

    first, _ = next(expected_rows(count, versions, chunks))
    db[first] = b"unexpected-content"
    try:
        verify_full(db, count, versions, chunks, 20)
    except AssertionError as error:
        assert "metadata mismatch at ordered row 0" in str(error)
    else:
        raise AssertionError("mismatched bytes were accepted")
    print(json.dumps({"verified_rows": recovered["keys"], "content_sha256": recovered["content_sha256"],
                      "native_read_timeout": 1031, "injected_read_errors": [1007, 1009],
                      "retried_errors": recovered["retried_errors"],
                      "attempt_limit": len(failures), "corruption_rejected": True}, sort_keys=True))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release_dir", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    fdb.api_version(740)
    with local_cluster(args.release_dir.resolve(), storage_engine="ssd") as db:
        exercise(db)
        exercise_readback(db)


if __name__ == "__main__":
    main()
