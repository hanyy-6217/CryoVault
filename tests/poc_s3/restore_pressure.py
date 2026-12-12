"""AT-054 signed RestoreObject admission with a local durable recall budget."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import json
from pathlib import Path
import secrets
import tempfile
from threading import Barrier, BrokenBarrierError
from unittest.mock import patch

from botocore.exceptions import ClientError
import fdb

from tests.poc4.fdb_probe import local_cluster
from tests.poc_s3.acceptance import expect_error, sdk
from tests.poc_s3.s3_flow import BUCKET, Flow, S3Error, gateway
from tests.poc_s3.staging_pressure import RECALL, RECOVERY, bridge


class RecallFlow(Flow):
    def __init__(self, database, work, budget, label):
        super().__init__(database, work, label, "SIM-VOLUME")
        self.budget = budget
        self.race = None
        self.conflicts = []
        self.media_reads = []

    @contextmanager
    def admit_restore(self, obj, job):
        self.budget.require("reserve", job["id"], kind=RECALL, size=obj["size"])
        try:
            if self.race is not None:
                self.race.wait(timeout=3)
        except BrokenBarrierError:
            self.budget.require("cancel", job["id"])
            raise
        try:
            yield
        except fdb.FDBError as error:
            if error.code == 1020:
                # This specific outcome is known not to have committed. An
                # ambiguous commit keeps the original reservation for review.
                self.budget.require("cancel", job["id"])
                self.conflicts.append(error.code)
            raise

    def materialize_restore(self, obj, archive, job):
        self.media_reads.append(job["id"])
        try:
            raw = self.checked_candidate(self.restore_volume, obj, archive)
        except (OSError, RuntimeError, S3Error):
            # Reading failed before any staging payload operation started.
            self.budget.require("cancel", job["id"])
            raise
        self.budget.require("stage", job["id"], data=raw)
        assert self.checked_bytes(self.work / "budget" / obj["sha256"], obj) == raw

    def ensure_restore_payload(self, obj, archive, job):
        # The digest path can be shared. Only the durable receipt owned by
        # this reservation permits reuse without reading the source again.
        expected = {"SHA256": obj["sha256"], "Size": obj["size"]}
        outcome = self.budget.call("verify", job["id"], expected=expected)["Code"]
        if outcome == "not_staged":
            self.materialize_restore(obj, archive, job)
        elif outcome != "ok":
            raise S3Error(503, "ServiceUnavailable")

    def readable_path(self, obj, archive, restore):
        if archive["state"] == "COMMITTED" and restore["state"] == "READY":
            return self.work / "budget" / obj["sha256"]
        return super().readable_path(obj, archive, restore)


def prepare(flow, data):
    key = "cold-object"
    flow.restore_volume = flow.work / "simulated-media"
    flow.restore_volume.mkdir()
    flow.put(key, data)
    flow.archive(key, flow.restore_volume, lambda: None)
    obj, archive, state = flow.state(key)
    assert archive["state"] == "COMMITTED" and state["state"] == "NONE"
    (flow.work / "staging" / obj["id"]).unlink()
    return {"Bucket": BUCKET, "Key": key}, obj, archive


def restored(client, request):
    return client.restore_object(**request, RestoreRequest={"Days": 1})["ResponseMetadata"]["HTTPStatusCode"]


def restore_result(endpoint, auth, request):
    with closing(sdk(endpoint, auth)) as client:
        try:
            return restored(client, request), None
        except ClientError as error:
            return error.response["ResponseMetadata"]["HTTPStatusCode"], error.response["Error"]["Code"]


def charges(flow):
    report = flow.budget.require("observe")
    return tuple(report["classes"][kind]["charged_bytes"] for kind in (RECALL, RECOVERY))


def await_restore(flow):
    assert flow.restore_thread is not None
    flow.restore_thread.join(timeout=8)
    assert not flow.restore_thread.is_alive()


def run_pressure(flow, data):
    request, obj, _ = prepare(flow, data)
    auth = ("restore-pressure", secrets.token_hex(32))
    flow.budget.require("reserve", "recall-hold", kind=RECALL, size=60)
    flow.budget.require("reserve", "recovery-hold", kind=RECOVERY, size=20)
    with gateway(flow, auth) as endpoint, closing(sdk(endpoint, auth)) as client:
        expect_error("InvalidObjectState", lambda: client.get_object(**request))
        assert restore_result(endpoint, auth, request) == (503, "SlowDown")
        assert flow.state(request["Key"])[2]["state"] == "NONE"
        assert "Restore" not in client.head_object(**request)
        assert not flow.restore_started.is_set() and not flow.media_reads
        assert charges(flow) == (60, 20)

        flow.budget.require("cancel", "recall-hold")
        flow.race = Barrier(2)
        with ThreadPoolExecutor(max_workers=2) as pool:
            calls = [pool.submit(restore_result, endpoint, auth, request) for _ in range(2)]
            assert sorted(call.result(timeout=10) for call in calls) == [(202, None), (503, "ServiceUnavailable")]
        flow.race = None
        assert flow.conflicts == [1020]
        assert flow.restore_started.wait(timeout=5) and not flow.media_reads
        job = flow.state(request["Key"])[2]
        assert job["state"] == "RUNNING" and charges(flow) == (len(data), 20)
        assert client.head_object(**request)["Restore"] == 'ongoing-request="true"'
        expect_error("RestoreAlreadyInProgress", lambda: restored(client, request))
        expect_error("InvalidObjectState", lambda: client.get_object(**request))

        flow.restore_gate.set()
        await_restore(flow)
        assert flow.state(request["Key"])[2]["state"] == "READY"
        assert client.head_object(**request)["Restore"].startswith('ongoing-request="false"')
        assert restored(client, request) == 200
        with client.get_object(**request)["Body"] as stream:
            assert stream.read() == data
        assert (flow.work / "budget" / obj["sha256"]).read_bytes() == data
        assert charges(flow) == (len(data), 20) and flow.media_reads == [job["id"]]
    return {"before_worker_status": 503, "native_race": 1020, "published_recalls": 1,
            "media_reads": 1, "verified_bytes": len(data), "recovery_charge": 20}


def run_corruption(flow, data):
    request, obj, archive = prepare(flow, data)
    auth = ("restore-corruption", secrets.token_hex(32))
    flow.budget.require("reserve", "recovery-hold", kind=RECOVERY, size=20)
    manifest = flow.restore_volume / (archive["name"] + ".manifest")
    original = manifest.read_bytes()
    manifest.write_bytes(b"damaged manifest")
    flow.restore_gate.set()
    with gateway(flow, auth) as endpoint, closing(sdk(endpoint, auth)) as client:
        assert restored(client, request) == 202
        await_restore(flow)
        assert flow.state(request["Key"])[2]["state"] == "FAILED"
        expect_error("InvalidObjectState", lambda: client.get_object(**request))
        assert charges(flow) == (0, 20) and len(flow.media_reads) == 1
        assert not (flow.work / "budget" / obj["sha256"]).exists()

        manifest.write_bytes(original)
        assert restored(client, request) == 202
        await_restore(flow)
        assert flow.state(request["Key"])[2]["state"] == "READY"
        assert len(set(flow.media_reads)) == 2 and charges(flow) == (len(data), 20)
        with client.get_object(**request)["Body"] as stream:
            assert stream.read() == data
    return {"corrupt_manifest_visible": False, "failed_recall_charge": 0,
            "retried_bytes": len(data), "recovery_charge": 20}


def run_unknown_admission(flow, data, outcome):
    request, obj, _ = prepare(flow, data)
    auth = (f"restore-unknown-{outcome}", secrets.token_hex(32))
    flow.budget.require("reserve", "recovery-hold", kind=RECOVERY, size=20)
    key = flow.key("restore", obj["id"])
    transactions = []
    start_transaction = flow.transaction
    native_commit = flow.commit_restore_admission

    def lose_first_reply(tr):
        transactions.append((tr, tr[key].value))
        if outcome == "unresolved":
            raise fdb.FDBError(1021)
        if len(transactions) != 1:
            return native_commit(tr)
        if outcome != "pending":
            native_commit(tr)
        raise fdb.FDBError(1031 if outcome == "timed-out" else 1021)

    def authority_read():
        if outcome == "unavailable" and transactions:
            raise fdb.FDBError(1031)
        return start_transaction()

    with gateway(flow, auth) as endpoint, closing(sdk(endpoint, auth)) as client:
        with (patch.object(flow, "commit_restore_admission", side_effect=lose_first_reply),
              patch.object(flow, "transaction", side_effect=authority_read)):
            status = restore_result(endpoint, auth, request)
        blocked = outcome in ("unavailable", "unresolved")
        assert status == ((503, "ServiceUnavailable") if blocked else (202, None)), status
        expected_attempts = {"pending": 2, "unresolved": 4}.get(outcome, 1)
        assert len(transactions) == expected_attempts
        assert all(identity == transactions[0][1] for _, identity in transactions)
        job = json.loads(transactions[0][1])
        assert flow.state(request["Key"])[2] == ({"state": "NONE"} if outcome == "unresolved" else job)
        assert charges(flow) == (len(data), 20)
        assert not flow.media_reads
        if outcome == "pending":
            try:
                native_commit(transactions[0][0])
            except fdb.FDBError as error:
                assert error.code == 1020
            else:
                raise AssertionError("the delayed original admission also committed")
        if blocked:
            assert not flow.restore_started.is_set() and flow.restore_thread is None
            expect_error("InvalidObjectState", lambda: client.get_object(**request))
            assert flow.database[flow.key("restore_pending", obj["id"])] == (
                transactions[0][1] if outcome == "unavailable" else None)
            if outcome == "unavailable":
                # Once authority reads recover, a signed retry takes the
                # existing task and budget instead of charging a second one.
                assert restored(client, request) == 202
                assert flow.state(request["Key"])[2] == job
                assert charges(flow) == (len(data), 20)
                flow.restore_gate.set()
                await_restore(flow)
                assert flow.media_reads == [job["id"]]
                assert charges(flow) == (len(data), 20)
        else:
            assert flow.restore_started.wait(5)
            flow.restore_gate.set()
            await_restore(flow)
            assert flow.media_reads == [job["id"]]
            with client.get_object(**request)["Body"] as stream:
                assert stream.read() == data
    return {"unknown_admission": outcome, "http_status": status[0],
            "intent_commit_attempts": len(transactions), "media_reads": len(flow.media_reads),
            "retained_recall_bytes": charges(flow)[0]}


def run_unknown_result(flow, data, outcome):
    request, obj, _ = prepare(flow, data)
    auth = (f"restore-result-{outcome}", secrets.token_hex(32))
    key = flow.key("restore", obj["id"])
    transactions = []
    native_commit = flow.commit_restore_result
    successor = {"id": "successor", "state": "RUNNING"}

    def lose_result_reply(tr):
        transactions.append((tr, tr[key].value))
        if len(transactions) != 1 or outcome == "committed":
            native_commit(tr)
        if len(transactions) == 1:
            if outcome == "superseded":
                flow.database[key] = json.dumps(successor).encode()
            raise fdb.FDBError(1021)

    with gateway(flow, auth) as endpoint, closing(sdk(endpoint, auth)) as client:
        assert restored(client, request) == 202
        job = flow.state(request["Key"])[2]
        with patch.object(flow, "commit_restore_result", side_effect=lose_result_reply):
            flow.restore_gate.set()
            await_restore(flow)

        assert len(transactions) == (2 if outcome == "pending" else 1)
        assert all(result == transactions[0][1] for _, result in transactions)
        assert flow.media_reads == [job["id"]] and charges(flow)[0] == len(data)
        if outcome == "pending":
            try:
                native_commit(transactions[0][0])
            except fdb.FDBError as error:
                assert error.code == 1020
            else:
                raise AssertionError("the delayed original result also committed")
        final = flow.state(request["Key"])[2]
        pending_key = flow.key("restore_pending", obj["id"])
        if outcome == "superseded":
            assert final == successor
            assert json.loads(flow.database[pending_key]) == job
            expect_error("InvalidObjectState", lambda: client.get_object(**request))
        else:
            assert final == json.loads(transactions[0][1]) and final["state"] == "READY"
            assert flow.database[pending_key] is None
            with client.get_object(**request)["Body"] as stream:
                assert stream.read() == data
    return {"unknown_result": outcome, "result_commit_attempts": len(transactions),
            "media_reads": len(flow.media_reads), "final_state": final["state"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release_dir", type=Path)
    parser.add_argument("budget_bridge", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("the probe requires enabled assertions")
    fdb.api_version(740)
    data = bytes(range(26))
    with tempfile.TemporaryDirectory(prefix="cryo-restore-pressure-") as root:
        with local_cluster(args.release_dir.resolve()) as db:
            exercises = [("pressure", run_pressure, ()), ("corruption", run_corruption, ())]
            exercises.extend((outcome, run_unknown_admission, (outcome,))
                             for outcome in ("committed", "pending", "timed-out", "unavailable", "unresolved"))
            exercises.extend((f"result-{outcome}", run_unknown_result, (outcome,))
                             for outcome in ("committed", "pending", "superseded"))
            for name, exercise, parameters in exercises:
                work = Path(root) / name
                work.mkdir()
                with bridge(args.budget_bridge.resolve(), work / "budget") as budget:
                    flow = RecallFlow(db, work, budget, f"restore-{name}")
                    print(json.dumps(exercise(flow, data, *parameters), sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
