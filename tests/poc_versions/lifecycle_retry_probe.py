"""CR4-002: lifecycle decision races and native unknown retirement commits."""

import argparse
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile

import fdb
import fdb.tuple as tuples

from tests.poc4.fault_probe import UNKNOWN
from tests.poc4.fdb_probe import commit, expect_conflict, local_cluster
from tests.poc_s3.s3_flow import S3Error
from tests.poc_versions.retention_claim_probe import exercise as exercise_retention_claim
from tests.poc_versions.retention_claim_probe import exercise_shared_dependency
from tests.poc_versions.s3_version_probe import DATA, MARKER, RETIRED, SOURCES, VersionFlow
from tests.poc_versions.stage_claim_probe import exercise as exercise_stage_claim

NATIVE_TRIALS = 160
MAX_NATIVE_BATCHES = 4
BODY = b"shared bytes protected by the other object as well"
BLOB = sha256(BODY).hexdigest()
NAME = "history"
HOLDER = "independent"
POLICY = b"policy-1"
OPERATION = "native-expiry"
V1 = "1"
V2 = "2"


def fixture(db, root, case):
    return VersionFlow(db, root, case, "mock-tape")


def seed(flow, *, holder=False):
    flow.database[flow.key("policy")] = POLICY
    assert flow.add(NAME, BODY) == V1
    assert flow.add(NAME, b"different current content") == V2
    if holder:
        assert flow.add(HOLDER, BODY) == V1


def reject(code, thunk):
    try:
        thunk()
    except S3Error as error:
        assert error.code == code, error
    else:
        raise AssertionError(f"expected {code}")


def version_events(flow):
    tr = flow.transaction()
    scope = tuples.range(flow.prefix + ("version-event",))
    return [tuples.unpack(row.value) for row in tr.get_range(scope.start, scope.stop)]


def no_collect(flow):
    assert all(flow.prepare_claim(source, BLOB, b"reclaim") is None for source in SOURCES)


def marker_cases(db, root):
    for trial in range(20):
        flow = fixture(db, root, f"lifecycle-marker-{trial}")
        seed(flow)
        stale_marker, _ = flow.prepare_expire_current(NAME, V2, "stale-head")
        assert flow.add(NAME, BODY) == "3"
        expect_conflict(stale_marker)
        reject("OperationAborted", lambda: flow.prepare_expire_current(NAME, V2, "stale-head"))
        # Expiring the current version only inserts a marker. Hold/retention
        # still protect the now historical data version and both source refs.
        db[flow.key("hold", NAME, "3")] = b"legal"
        db[flow.key("retention", NAME, "3")] = tuples.pack((50,))
        mark, marker = flow.prepare_expire_current(NAME, "3", "marker")
        duplicate, duplicate_id = flow.prepare_expire_current(NAME, "3", "marker")
        assert marker == duplicate_id
        commit(mark)
        expect_conflict(duplicate)
        assert flow.prepare_expire_current(NAME, "3", "marker") == (None, marker)
        reject("OperationAborted", lambda: flow.prepare_expire_current(NAME, "3", "marker", b"changed-policy"))
        reject("OperationAborted", lambda: flow.prepare_retire(NAME, "3", "marker", 60, lifecycle=True))
        assert flow.read(NAME)[:2] == (MARKER, marker)
        assert flow.read(NAME, "3") == (DATA, "3", BODY)
        reject("AccessDenied", lambda: flow.prepare_retire(NAME, "3", "hold-active", 60, lifecycle=True))
        no_collect(flow)
        assert version_events(flow) == [(NAME, "3", POLICY, b"current-expiry", marker)]
    print("AT-050: 20 current-version expiry races, one marker/event/receipt, historical data and hold intact")


def ref_and_lock_cases(db, root):
    for trial in range(20):
        locked = fixture(db, root, f"lifecycle-lock-{trial}")
        seed(locked)
        stale = locked.prepare_retire(NAME, V1, "noncurrent", 20, lifecycle=True)
        db[locked.key("hold", NAME, V1)] = b"legal"
        expect_conflict(stale)
        reject("AccessDenied", lambda: locked.prepare_retire(NAME, V1, "noncurrent", 20, lifecycle=True))
        del db[locked.key("hold", NAME, V1)]
        rev = locked.prepare_retire(NAME, V1, "noncurrent", 20, lifecycle=True)
        db[locked.key("policy")] = b"policy-2"
        expect_conflict(rev)
        reject("OperationAborted", lambda: locked.prepare_retire(NAME, V1, "noncurrent", 20, lifecycle=True))
        assert locked.read(NAME, V1)[2] == BODY and not version_events(locked)
        no_collect(locked)

        fallback = fixture(db, root, f"lifecycle-fallback-{trial}")
        seed(fallback)
        stale = fallback.prepare_retire(NAME, V1, "older-expiration", 20, lifecycle=True)
        fallback.retire(NAME, V2, "remove-head", 20)
        expect_conflict(stale)
        reject("OperationAborted", lambda: fallback.prepare_retire(NAME, V1, "older-expiration", 20, lifecycle=True))
        assert fallback.read(NAME) == (DATA, V1, BODY)
        no_collect(fallback)

        fenced = fixture(db, root, f"lifecycle-late-ref-{trial}")
        seed(fenced)
        late = fenced.prepare_publish_reference("tape", NAME, V1)
        for source in SOURCES:
            commit(fenced.prepare_pin(source, BLOB))
        fenced.retire(NAME, V1, "retired", 20, lifecycle=True)
        expect_conflict(late)
        reject("OperationAborted", lambda: fenced.prepare_publish_reference("tape", NAME, V1))
        tombstone = fenced.key("version", NAME, V1)
        retired = db[tombstone]
        del db[tombstone]
        reject("OperationAborted", lambda: fenced.prepare_retire(NAME, V1, "retired", 20, lifecycle=True))
        db[tombstone] = retired
        no_collect(fenced)
        for source in SOURCES:
            del db[fenced.key("pin", source, BLOB, "reader")]
            commit(fenced.prepare_claim(source, BLOB, b"retired-source"))
            assert fenced.prepare_claim(source, BLOB, b"retired-source") == "replayed"
    print("AT-023/050: 20 each: hold/policy or head change rejected stale expiry; "
          "late tape reference conflicted; both collectors blocked while existing read pins held")


def publish_claim_races(db, root):
    for publish_first in (False, True):
        for trial in range(20):
            flow = fixture(db, root, f"lifecycle-publish-claim-{publish_first}-{trial}")
            seed(flow)
            # This live version has its Staging reference. Model a candidate
            # tape location not yet associated with the logical version.
            key = flow.key("ref", "tape", BLOB, NAME, V1)
            del db[key]
            publication = flow.prepare_publish_reference("tape", NAME, V1)
            reclamation = flow.prepare_claim("tape", BLOB, b"collect-candidate")
            assert reclamation is not None
            if publish_first:
                commit(publication)
                expect_conflict(reclamation)
                assert flow.prepare_claim("tape", BLOB, b"collect-candidate") is None
                assert db[key] == b"LIVE"
            else:
                commit(reclamation)
                expect_conflict(publication)
                reject("OperationAborted", lambda: flow.prepare_publish_reference("tape", NAME, V1))
                assert db[key] is None
                guard = flow.key("source", "tape", BLOB)
                db[guard] = b"ACTIVE"  # Inconsistent authority fixture, not another legitimate GC epoch.
                reject("OperationAborted", lambda: flow.prepare_claim("tape", BLOB, b"collect-candidate"))
            assert flow.prepare_claim("staging", BLOB, b"collect-live") is None
            assert flow.read(NAME, V1) == (DATA, V1, BODY)
    print("AT-023/050: 20 per publish/claim ordering; losing transaction conflicted and the live "
          "Staging reference was always readable")


def receipt_and_refs(flow):
    tr = flow.transaction()
    event = tr[flow.key("version-event", OPERATION)].value
    row = tuples.unpack(tr[flow.key("version", NAME, V1)].value)
    shared = [tr[flow.key("ref", source, BLOB, HOLDER, V1)].value for source in SOURCES]
    old = [tr[flow.key("ref", source, BLOB, NAME, V1)].value for source in SOURCES]
    head = tr[flow.key("head", NAME)].value
    return event, row[0], shared, old, head


def reconcile_native(flow):
    event, state, shared, old, head = receipt_and_refs(flow)
    expected = tuples.pack((NAME, V1, POLICY, b"noncurrent-expiry", b"retired"))
    assert head == V2.encode() and shared == [b"LIVE", b"LIVE"]
    if event is None:
        assert state == DATA and old == [b"LIVE", b"LIVE"]
        followup = flow.prepare_retire(NAME, V1, OPERATION, 60, lifecycle=True)
        if followup is not None:
            try:
                commit(followup)
            except fdb.FDBError as error:
                assert error.code == 1020 and receipt_and_refs(flow)[0] == expected
        observed = "uncommitted"
    else:
        assert event == expected and state == RETIRED and old == [None, None]
        assert flow.prepare_retire(NAME, V1, OPERATION, 60, lifecycle=True) is None
        observed = "committed"
    assert receipt_and_refs(flow) == (expected, RETIRED, [b"LIVE", b"LIVE"], [None, None], V2.encode())
    assert flow.prepare_retire(NAME, V1, OPERATION, 60, lifecycle=True) is None
    reject("OperationAborted", lambda: flow.prepare_retire(NAME, V1, OPERATION, 60))
    reject("OperationAborted", lambda: flow.prepare_retire(NAME, V1, OPERATION, 60, b"changed-policy", lifecycle=True))
    assert len(version_events(flow)) == 1
    assert flow.read(HOLDER, V1) == (DATA, V1, BODY)
    no_collect(flow)
    flow.retire(HOLDER, V1, "drop-shared-holder", 60)
    for source in SOURCES:
        commit(flow.prepare_claim(source, BLOB, b"collect"))
        assert flow.prepare_claim(source, BLOB, b"collect") == "replayed"
        assert flow.prepare_claim(source, BLOB, b"another-collector") is None
    # Claims describe metadata eligibility; the fixture never destroys bytes.
    assert flow.database[flow.key("body", BLOB)] == BODY
    return observed


def native_client(cluster_file, root, first):
    if not re.fullmatch(r"cryovault:poc4@127\.0\.0\.1:\d+\n", Path(cluster_file).read_text()):
        raise ValueError("expected a disposable loopback cluster")
    fdb.api_version(740)
    fdb.options.set_client_buggify_section_activated_probability(100)
    fdb.options.set_client_buggify_section_fired_probability(25)
    fdb.options.set_client_buggify_enable()
    db = fdb.open(cluster_file)
    results = {}
    for index in range(first, first + NATIVE_TRIALS):
        flow = fixture(db, root, f"lifecycle-unknown-{index}")
        try:
            prepared = flow.prepare_retire(NAME, V1, OPERATION, 60, lifecycle=True)
        except fdb.FDBError:
            continue
        try:
            commit(prepared)
        except fdb.FDBError as error:
            results[index] = error.code
    print(json.dumps(results))


def native_test(db, root, server):
    cluster_file = server.args[server.args.index("-C") + 1]
    outcomes = {"committed": 0, "uncommitted": 0}
    for batch in range(MAX_NATIVE_BATCHES):
        first = batch * NATIVE_TRIALS
        for index in range(first, first + NATIVE_TRIALS):
            seed(fixture(db, root, f"lifecycle-unknown-{index}"), holder=True)
        # The native client fault distribution can be one-sided for an entire
        # process. Increase coverage using fresh clients and operation IDs.
        replies = subprocess.check_output(
            [sys.executable, "-m", "tests.poc_versions.lifecycle_retry_probe", "--native-root", str(root),
             "--native-first", str(first), cluster_file], text=True, timeout=90,
        )
        for index, code in json.loads(replies).items():
            if code == UNKNOWN:
                outcomes[reconcile_native(fixture(db, root, f"lifecycle-unknown-{index}"))] += 1
        if all(outcomes.values()):
            break
    assert all(outcomes.values()), f"native fault coverage incomplete after {batch + 1} batches: {outcomes}"
    print(f"CR4-002 native {UNKNOWN} retirement outcomes: {outcomes} over {batch + 1} batches; "
          "one matching retirement event, shared holder blocked both collectors, claims idempotent")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release_dir", type=Path)
    parser.add_argument("--native-root", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--native-first", type=int, choices=range(0, MAX_NATIVE_BATCHES * NATIVE_TRIALS, NATIVE_TRIALS),
                        default=0, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    if args.native_root:
        native_client(str(args.release_dir), args.native_root, args.native_first)
        return
    fdb.api_version(740)
    with tempfile.TemporaryDirectory(prefix="cryovault-version-retry-") as root:
        with local_cluster(args.release_dir.resolve(), with_process=True) as (db, server):
            path = Path(root)
            marker_cases(db, path)
            ref_and_lock_cases(db, path)
            publish_claim_races(db, path)
            exercise_retention_claim(db, path)
            exercise_shared_dependency(db, path)
            native_test(db, path, server)
            exercise_stage_claim(db, path, server)


if __name__ == "__main__":
    main()
