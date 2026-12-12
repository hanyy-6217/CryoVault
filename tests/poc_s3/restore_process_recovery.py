"""AT-014/021: resume a committed recall after abrupt local process exit."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
import os
from pathlib import Path
import re
import secrets
import selectors
import subprocess
import sys
import tempfile

import fdb

from tests.poc4.fdb_probe import local_cluster
from tests.poc_s3.acceptance import expect_error, sdk
from tests.poc_s3.restore_pressure import await_restore, prepare, restore_result
from tests.poc_s3.s3_flow import Flow, encoded, gateway

FIXTURE_TIME = 1_800_000_000
DATA = b"recovered from the original recall" * 1024


class RecoveryFlow(Flow):
    def __init__(self, db, work, exit_at=None):
        super().__init__(db, work, f"restore-process-{work.name}", "SIM-VOLUME", clock=lambda: FIXTURE_TIME)
        self.exit_at = exit_at
        self.restore_volume = work / "simulated-media"
        self.media_reads = 0

    def start_restore(self, *args):
        if self.exit_at == "admitted":
            os._exit(71)
        return super().start_restore(*args)

    def materialize_restore(self, obj, archive, job):
        self.media_reads += 1
        if self.exit_at == "materialized":
            print("dispatch lock held", flush=True)
            if sys.stdin.readline() != "continue\n":
                os._exit(73)
        super().materialize_restore(obj, archive, job)

    def commit_restore_result(self, tr):
        if self.exit_at == "materialized":
            os._exit(72)
        super().commit_restore_result(tr)


def child(cluster, work, exit_at):
    if not re.fullmatch(r"cryovault:poc4@127\.0\.0\.1:\d+\n", cluster.read_text()):
        raise ValueError("expected a disposable loopback FoundationDB cluster")
    flow = RecoveryFlow(fdb.open(str(cluster)), work, exit_at)
    flow.restore_gate.set()
    flow.request_restore("cold-object", 3)
    await_restore(flow)


def wait_for_lock(process):
    with selectors.DefaultSelector() as selector:
        selector.register(process.stdout, selectors.EVENT_READ)
        assert selector.select(timeout=10), "recall worker did not take dispatch lock"
    assert process.stdout.readline().strip() == "dispatch lock held"


def exercise(db, cluster, work, exit_at, *, damage=False, moved=False):
    flow = RecoveryFlow(db, work)
    # Distinct test directories each use a distinct database prefix.
    request, obj, archive = prepare(flow, DATA)
    auth = ("restore-process", secrets.token_hex(32))
    command = [sys.executable, "-m", __spec__.name, str(cluster), "--child", str(work), exit_at]
    with gateway(flow, auth) as endpoint, closing(sdk(endpoint, auth)) as client:
        with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as process:
            try:
                if exit_at == "materialized":
                    wait_for_lock(process)
                    assert restore_result(endpoint, auth, request) == (409, "RestoreAlreadyInProgress")
                    assert flow.restore_thread is None
                    expect_error("InvalidObjectState", lambda: client.get_object(**request))
                    process.stdin.write("continue\n")
                    process.stdin.flush()
                assert process.wait(timeout=20) == (71 if exit_at == "admitted" else 72)
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)

        job = flow.state(request["Key"])[2]
        assert job["state"] == "RUNNING" and job["days"] == 3 and job["source"] == archive
        path = work / "restore" / job["id"]
        if exit_at == "materialized":
            assert path.read_bytes() == DATA
            # Recovery must avoid a second media read after successful sync.
            (flow.restore_volume / archive["name"]).unlink()
            if damage:
                path.write_bytes(b"x" * len(DATA))
        else:
            assert not path.exists()
        expect_error("InvalidObjectState", lambda: client.get_object(**request))

        if moved:
            replacement = {**archive, "attempt": "replacement", "name": "replacement.bin"}
            tr = flow.transaction()
            tr[flow.key("archive", obj["id"])] = encoded(replacement)
            tr[flow.key("bnd", replacement["attempt"])] = b"COMMITTED"
            tr.commit().wait()
            assert restore_result(endpoint, auth, request) == (409, "RestoreAlreadyInProgress")
            assert flow.restore_thread is None and flow.media_reads == 0
            assert flow.state(request["Key"])[2] == job and not path.exists()
            expect_error("InvalidObjectState", lambda: client.get_object(**request))
            return {"exit_point": exit_at, "source_replaced": True, "media_reads_on_restart": 0,
                    "result": "RUNNING", "original_intent_retained": True}

        with ThreadPoolExecutor(max_workers=2) as pool:
            replies = list(pool.map(lambda _: restore_result(endpoint, auth, request), range(2)))
        assert sorted(replies) == [(202, None), (409, "RestoreAlreadyInProgress")], replies
        flow.restore_gate.set()
        await_restore(flow)
        state = flow.state(request["Key"])[2]
        assert flow.media_reads == (1 if exit_at == "admitted" else 0)
        if damage:
            assert state == {"state": "FAILED"}
            expect_error("InvalidObjectState", lambda: client.get_object(**request))
        else:
            assert state == {"state": "READY", "id": job["id"], "expires": FIXTURE_TIME + 3 * 86400}
            with closing(client.get_object(**request)["Body"]) as data:
                assert data.read() == DATA
            assert restore_result(endpoint, auth, request) == (200, None)
        assert len(flow.archive_events()) == 1
        assert obj["size"] == len(DATA)
    return {"exit_point": exit_at, "payload_damaged": damage, "media_reads_on_restart": flow.media_reads,
            "result": state["state"], "same_job_verified": not damage}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    parser.add_argument("--child", nargs=2, metavar=("WORK", "EXIT_AT"))
    args = parser.parse_args()
    if not __debug__:
        parser.error("the probe requires enabled assertions")
    fdb.api_version(740)
    if args.child:
        child(args.release, Path(args.child[0]), args.child[1])
        return
    with (tempfile.TemporaryDirectory(prefix="cryovault-recall-restart-") as root,
          local_cluster(args.release.resolve(), with_process=True) as (db, server)):
        cluster = Path(server.args[server.args.index("-C") + 1])
        cases = [("admitted", {}), ("materialized", {}), ("materialized", {"damage": True}),
                 ("admitted", {"moved": True})]
        for index, (exit_at, options) in enumerate(cases):
            work = Path(root) / str(index)
            work.mkdir()
            print(json.dumps(exercise(db, cluster, work, exit_at, **options), sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
