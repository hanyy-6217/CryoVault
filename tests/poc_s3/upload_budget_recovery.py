"""AT-032: recover signed PUT after the gateway and Go budget owner exit."""

import argparse
from contextlib import closing, contextmanager
import json
import os
from pathlib import Path
import re
import secrets
import signal
import subprocess
import sys
import tempfile

import fdb

from tests.poc4.fdb_probe import commit, local_cluster
from tests.poc_s3.acceptance import expect_error, sdk
from tests.poc_s3.s3_flow import BUCKET, S3Error, encoded, gateway
from tests.poc_s3.staging_pressure import RECOVERY, UPLOAD, bridge
from tests.poc_s3.upload_recovery import UNKNOWN, Uploads

PAYLOAD = b"durable staged upload"
KEY = "persisted-put"
PHASES = {"staged": 71, "committed": 72}
NATIVE_SAMPLES = 64


class BudgetUploads(Uploads):
    def __init__(self, db, work, budget=None):
        super().__init__(db, work, label=f"upload-budget-{work.name}")
        self.budget = budget

    def payload_path(self, obj):
        return self.work / "budget" / obj["sha256"]

    def reserve_and_flush(self, name, payload):
        obj = self.fixture_object(name, payload)
        self.reserve_intent(name, obj)
        operation = obj["id"]
        self.budget.require("reserve", operation, size=obj["size"])
        verified = self.budget.call("verify", operation, expected=receipt(obj))["Code"]
        if verified == "not_staged":
            self.budget.require("stage", operation, data=payload)
        elif verified != "ok":
            raise S3Error(503, "ServiceUnavailable")
        if self.checked_bytes(self.payload_path(obj), obj) != payload:
            raise S3Error(503, "ServiceUnavailable")
        return obj

    def readable_path(self, obj, archive, restore):
        if archive["state"] == "PENDING":
            return self.payload_path(obj)
        return super().readable_path(obj, archive, restore)


class CrashingUploads(BudgetUploads):
    phase = ""

    def put(self, name, data):
        obj = self.reserve_and_flush(name, data)
        if self.phase == "committed":
            commit(self.prepare_accept(name, obj))
        self.budget.process.kill()
        assert self.budget.process.wait(timeout=5) == -signal.SIGKILL
        os._exit(PHASES[self.phase])


def receipt(obj):
    return {"SHA256": obj["sha256"], "Size": obj["size"]}


def expected_records(obj):
    return encoded(obj), encoded(obj), encoded({"state": "PENDING"}), obj["id"].encode()


def charges(budget):
    report = budget.require("observe")["classes"]
    return report[UPLOAD]["charged_bytes"], report[RECOVERY]["charged_bytes"]


@contextmanager
def reopened_gateway(db, executable, work):
    auth = ("upload-restart-fixture", secrets.token_hex(32))
    with bridge(executable, work / "budget", reopen=True) as budget:
        flow = BudgetUploads(db, work, budget)
        with gateway(flow, auth) as endpoint, closing(sdk(endpoint, auth)) as client:
            yield flow, client


def fixture_cluster(cluster):
    if not re.fullmatch(r"cryovault:poc4@127\.0\.0\.1:\d+\n", cluster.read_text()):
        raise ValueError("expected a disposable loopback FoundationDB cluster")
    return fdb.open(str(cluster))


def crash_child(cluster, executable, work, phase):
    db = fixture_cluster(cluster)
    auth = ("upload-crash-fixture", secrets.token_hex(32))
    with bridge(executable, work / "budget", reopen=True) as budget:
        flow = CrashingUploads(db, work, budget)
        flow.phase = phase
        with gateway(flow, auth) as endpoint, closing(sdk(endpoint, auth, read_timeout=8)) as client:
            client.put_object(Bucket=BUCKET, Key=KEY, Body=PAYLOAD)
    raise AssertionError("signed PUT did not reach the crash boundary")


def sample(index):
    return f"native-{index:02d}", bytes((index,))


def native_child(cluster, work):
    fdb.options.set_client_buggify_section_activated_probability(100)
    fdb.options.set_client_buggify_section_fired_probability(25)
    fdb.options.set_client_buggify_enable()
    flow = BudgetUploads(fixture_cluster(cluster), work)
    results = []
    for index in range(NATIVE_SAMPLES):
        name, data = sample(index)
        obj = flow.fixture_object(name, data)
        assert flow.checked_bytes(flow.payload_path(obj), obj) == data
        try:
            commit(flow.prepare_accept(name, obj))
        except fdb.FDBError as error:
            if error.code == UNKNOWN:
                results.append(index)
    print(json.dumps(results))


def retry_verified(flow, client, name, payload, obj):
    request = {"Bucket": BUCKET, "Key": name}
    path = flow.payload_path(obj)
    stat = path.stat()
    before = charges(flow.budget)
    for _ in range(2):
        assert client.put_object(**request, Body=payload)["ETag"] == '"' + obj["etag"] + '"'
    expect_error("OperationAborted", lambda: client.put_object(**request, Body=b"different payload"))
    assert flow.prepare_sweep(name) is None
    assert flow.observed(name, obj) == expected_records(obj)
    assert charges(flow.budget) == before
    assert path.stat().st_ino == stat.st_ino and path.stat().st_mtime_ns == stat.st_mtime_ns
    with closing(client.get_object(**request)["Body"]) as body:
        assert body.read() == payload


def crash_case(db, cluster, executable, work, phase, *, damage=False):
    work.mkdir()
    with bridge(executable, work / "budget") as owner:
        owner.require("reserve", "recovery-hold", kind=RECOVERY, size=20)
    child = [sys.executable, "-m", __spec__.name, str(cluster), str(executable), "--child", str(work), phase]
    result = subprocess.run(child, check=False, timeout=20)
    assert result.returncode == PHASES[phase], result.returncode
    with reopened_gateway(db, executable, work) as (flow, client):
        budget = flow.budget
        obj = flow.fixture_object(KEY, PAYLOAD)
        path = flow.payload_path(obj)
        assert budget.call("verify", obj["id"], expected=receipt(obj))["Code"] == "ok"
        assert charges(budget) == (len(PAYLOAD), 20)
        assert path.read_bytes() == PAYLOAD
        assert flow.prepare_sweep(KEY) is None
        initial = expected_records(obj) if phase == "committed" else (None,) * 4
        assert flow.observed(KEY, obj) == initial
        request = {"Bucket": BUCKET, "Key": KEY}
        if phase == "staged":
            expect_error("NoSuchKey", lambda: client.get_object(**request))
        if damage:
            path.write_bytes(b"x" * len(PAYLOAD))
            expect_error("ServiceUnavailable", lambda: client.put_object(**request, Body=PAYLOAD))
            assert flow.observed(KEY, obj) == initial and flow.prepare_sweep(KEY) is None
            assert charges(budget) == (len(PAYLOAD), 20)
            assert path.read_bytes() == b"x" * len(PAYLOAD)
        else:
            stage_ref = flow.key("stage-ref", KEY)
            if phase == "staged":
                db[stage_ref] = obj["id"].encode()
                expect_error("OperationAborted", lambda: client.put_object(**request, Body=PAYLOAD))
                assert flow.observed(KEY, obj) == (None, None, None, obj["id"].encode())
                del db[stage_ref]
            retry_verified(flow, client, KEY, PAYLOAD, obj)
            if phase == "committed":
                del db[stage_ref]
                expect_error("OperationAborted", lambda: client.put_object(**request, Body=PAYLOAD))
                assert db[stage_ref] is None and charges(budget) == (len(PAYLOAD), 20)
                db[stage_ref] = initial[3]
                retry_verified(flow, client, KEY, PAYLOAD, obj)
    print(json.dumps({"phase": phase, "damaged": damage, "owner_exit": "SIGKILL",
                      "charge": len(PAYLOAD), "recovery_charge": 20,
                      "initial_records": "committed" if phase == "committed" else "absent"}), flush=True)


def native_case(db, cluster, executable, root):
    seen = set()
    counts = {"committed": 0, "missing": 0}
    for batch in range(4):
        work = root / f"native-{batch}"
        work.mkdir()
        with bridge(executable, work / "budget") as budget:
            flow = BudgetUploads(db, work, budget)
            budget.require("reserve", "recovery-hold", kind=RECOVERY, size=20)
            for index in range(NATIVE_SAMPLES):
                flow.reserve_and_flush(*sample(index))
            assert charges(budget) == (NATIVE_SAMPLES, 20)

        command = [sys.executable, "-m", __spec__.name, str(cluster), str(executable), "--native", str(work)]
        indices = json.loads(subprocess.check_output(command, text=True, timeout=60))
        with reopened_gateway(db, executable, work) as (flow, client):
            selected = {}
            for index in indices:
                name, payload = sample(index)
                obj = flow.fixture_object(name, payload)
                records = flow.observed(name, obj)
                assert records in ((None,) * 4, expected_records(obj)), records
                outcome = "missing" if records == (None,) * 4 else "committed"
                counts[outcome] += 1
                if outcome not in seen:
                    selected.setdefault(outcome, (name, payload, obj))
                assert flow.payload_path(obj).read_bytes() == payload
                assert flow.prepare_sweep(name) is None
            for outcome, args in selected.items():
                retry_verified(flow, client, *args)
                seen.add(outcome)
            assert charges(flow.budget) == (NATIVE_SAMPLES, 20)
        if len(seen) == 2:
            break
    assert len(seen) == 2, counts
    print(json.dumps({"native_error": UNKNOWN, "attempts": (batch + 1) * NATIVE_SAMPLES,
                      "outcomes": counts, "replayed": sorted(seen)}), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    parser.add_argument("budget_bridge", type=Path)
    parser.add_argument("--child", nargs=2, metavar=("WORK", "PHASE"), help=argparse.SUPPRESS)
    parser.add_argument("--native", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    fdb.api_version(740)
    executable = args.budget_bridge.resolve()
    if args.child:
        crash_child(args.release, executable, Path(args.child[0]), args.child[1])
        return
    if args.native:
        native_child(args.release, args.native)
        return
    with (tempfile.TemporaryDirectory(prefix="cryo-upload-budget-") as directory,
          local_cluster(args.release.resolve(), with_process=True, storage_engine="ssd") as (db, server)):
        root = Path(directory)
        cluster = Path(server.args[server.args.index("-C") + 1])
        for phase in PHASES:
            crash_case(db, cluster, executable, root / phase, phase)
        crash_case(db, cluster, executable, root / "damaged", "staged", damage=True)
        native_case(db, cluster, executable, root)


if __name__ == "__main__":
    main()
