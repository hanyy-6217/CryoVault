"""Upgrade recoverable pre-queue intents in the isolated recall namespace."""

import argparse
from collections import Counter
from contextlib import closing
import json
import os
from pathlib import Path
import secrets
import tempfile
import time
from unittest.mock import patch

import fdb

from tests.poc4.fdb_probe import local_cluster
from tests.poc_s3.acceptance import expect_error, sdk
from tests.poc_s3.restore_pressure import RecallFlow, charges
from tests.poc_s3.restore_process_recovery import FIXTURE_TIME
from tests.poc_s3.s3_flow import BUCKET, RESTORE_RECOVERY_PAGE, encoded, gateway
from tests.poc_s3.staging_pressure import RECALL, RECOVERY, bridge

DATA = b"old recall"


def seed_legacy(flow, name, *, reserve=False, staged=False, override=None):
    flow.put(name, DATA)
    flow.archive(name, flow.restore_volume, lambda: None)
    obj, archive, _ = flow.state(name)
    (flow.work / "staging" / obj["id"]).unlink()
    job = {"state": "RUNNING", "id": secrets.token_hex(16), "source": archive, "days": 3}
    if override:
        job.update(override)
    if reserve:
        flow.budget.require("reserve", job["id"], kind=RECALL, size=len(DATA))
    if staged:
        flow.budget.require("stage", job["id"], data=DATA)
    flow.database[flow.key("restore", obj["id"])] = encoded(job)
    return obj, archive, job


def scan(flow):
    cursor, totals, pages = None, Counter(), 0
    while True:
        cursor, outcomes = flow.migrate_legacy_restore_page(cursor)
        totals.update(outcomes)
        pages += 1
        assert sum(outcomes.values()) <= RESTORE_RECOVERY_PAGE
        if cursor is None:
            return totals, pages


def verify_result(flow, client, name, obj, job):
    request = {"Bucket": BUCKET, "Key": name}
    with closing(client.get_object(**request)["Body"]) as stream:
        assert stream.read() == DATA
    ready = {"state": "READY", "id": job["id"], "expires": FIXTURE_TIME + 3 * 86400}
    assert flow.state(name)[2] == ready and flow.database[flow.key("restore_pending", obj["id"])] is None


def wait_ready(flow, names):
    until = time.monotonic() + 10
    while time.monotonic() < until:
        if all(flow.state(name)[2]["state"] == "READY" for name in names):
            return
        time.sleep(0.05)
    raise AssertionError("migrated tasks did not reach READY")


def exercise(flow):
    for index in range(RESTORE_RECOVERY_PAGE + 1):
        flow.put(f"!unrelated/{index:02d}", b"x")
    seed = {
        "verified": seed_legacy(flow, "verified", reserve=True, staged=True),
        "busy": seed_legacy(flow, "busy", reserve=True, staged=True),
        "unknown": seed_legacy(flow, "unknown", reserve=True, staged=True),
        "raced": seed_legacy(flow, "raced"),
        "invalid": seed_legacy(flow, "invalid", override={"days": None}),
        "missing-source": seed_legacy(flow, "missing-source", override={"source": None}),
        "indexed": seed_legacy(flow, "indexed"),
        "complete": seed_legacy(flow, "complete", override={"state": "READY", "expires": FIXTURE_TIME + 1}),
    }
    flow.budget.require("reserve", "keep-recovery", kind=RECOVERY, size=20)
    head = flow.key("object", "verified")
    original_head = flow.database[head]
    claim = flow.try_restore_lock

    def claim_after_head_disappears(job_id):
        lock = claim(job_id)
        del flow.database[head]
        return lock

    with patch.object(flow, "try_restore_lock", side_effect=claim_after_head_disappears):
        assert flow.enqueue_legacy_restore("verified") == "changed"
    assert flow.database[flow.key("restore", seed["verified"][0]["id"])] == encoded(seed["verified"][2])
    flow.database[head] = original_head

    obj, archive, _ = seed["raced"]
    reference = flow.key("volume_ref", flow.volume, archive["attempt"])
    pending = flow.key("restore_pending", obj["id"])
    commit = flow.commit_restore_admission

    def close_reference(tr):
        flow.database[reference] = b"RELEASED"
        commit(tr)

    with patch.object(flow, "commit_restore_admission", side_effect=close_reference):
        assert flow.enqueue_legacy_restore("raced") == "changed"
    assert flow.database[pending] is None and flow.state("raced")[2] == seed["raced"][2]

    def lose_reply(tr, *, committed):
        if committed:
            commit(tr)
        raise fdb.FDBError(1021)

    obj, _, original = seed["unknown"]
    pending = flow.key("restore_pending", obj["id"])
    with patch.object(flow, "commit_restore_admission", side_effect=lambda tr: lose_reply(tr, committed=False)):
        try:
            flow.enqueue_legacy_restore("unknown")
        except fdb.FDBError as error:
            assert error.code == 1021
        else:
            raise AssertionError("unconfirmed migration was reported as committed")
    assert flow.database[pending] is None and flow.state("unknown")[2] == original
    with patch.object(flow, "commit_restore_admission", side_effect=lambda tr: lose_reply(tr, committed=True)):
        assert flow.enqueue_legacy_restore("unknown") == "enqueued"
    assert json.loads(flow.database[pending]) == {**original, "name": "unknown", "volume": flow.volume}

    obj, _, _ = seed["indexed"]
    indexed = flow.key("restore_pending", obj["id"])
    flow.database[indexed] = b"unknown queue record"
    lock = flow.try_restore_lock(seed["busy"][2]["id"])
    assert lock is not None
    try:
        totals, pages = scan(flow)
        assert pages == 2 and totals == {"ignored": 18, "unverified": 3, "indexed": 2, "busy": 1, "enqueued": 1}
        assert flow.state("busy")[2] == seed["busy"][2]
        assert flow.database[flow.key("restore_pending", seed["busy"][0]["id"])] is None
    finally:
        os.close(lock)
    assert flow.enqueue_legacy_restore("busy") == "enqueued"
    assert scan(flow)[0] == {"ignored": 18, "unverified": 3, "indexed": 4}
    for name in ("invalid", "missing-source", "raced", "indexed", "complete"):
        assert flow.state(name)[2] == seed[name][2]
    assert flow.database[indexed] == b"unknown queue record"
    assert charges(flow) == (3 * len(DATA), 20)

    pending = flow.key("restore_pending", seed["verified"][0]["id"])
    row, = flow.database.get_range(pending, pending + b"\x00", limit=1)
    with patch.object(flow, "try_restore_lock", side_effect=claim_after_head_disappears):
        assert flow.resume_pending_restore(row) is None
    assert flow.database[pending] == row.value and flow.restore_thread is None
    flow.database[head] = original_head
    guard = flow.key("guard", flow.volume)
    flow.database[guard] = b"DRAINING"
    assert flow.resume_pending_restore(row) is None and flow.restore_thread is None
    assert flow.database[pending] == row.value
    flow.database[guard] = b"ACTIVE"
    for name in ("verified", "busy", "unknown"):
        (flow.restore_volume / seed[name][1]["name"]).unlink()
    flow.restore_gate.set()
    auth = ("legacy-restore", secrets.token_hex(32))
    with gateway(flow, auth, recover_pending=True) as endpoint, closing(sdk(endpoint, auth)) as client:
        wait_ready(flow, ("verified", "busy", "unknown"))
        for name in ("verified", "busy", "unknown"):
            verify_result(flow, client, name, seed[name][0], seed[name][2])
        expect_error("InvalidObjectState", lambda: client.get_object(Bucket=BUCKET, Key="raced"))
    assert not flow.media_reads and charges(flow) == (3 * len(DATA), 20)
    return {"pages": pages, "scan": dict(totals), "resumed_jobs": 3, "media_reads": 0, "native_write_conflict": 1020,
            "draining_volume_dispatched": False, "lost_head_dispatched": False,
            "injected_unknown_commit_outcomes": ["not_confirmed", "committed"], "retained_recall_bytes": 3 * len(DATA)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    parser.add_argument("budget_bridge", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    fdb.api_version(740)
    with (tempfile.TemporaryDirectory(prefix="cryovault-legacy-restore-") as root,
          local_cluster(args.release.resolve()) as db):
        work = Path(root)
        with bridge(args.budget_bridge.resolve(), work / "budget") as budget:
            flow = RecallFlow(db, work, budget, "legacy-restore")
            flow.clock = lambda: FIXTURE_TIME
            flow.restore_volume = work / "simulated-media"
            flow.restore_volume.mkdir()
            print(json.dumps(exercise(flow), sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
