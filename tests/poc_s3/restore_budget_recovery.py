"""Restore after both the gateway and its durable budget owner exit."""

import argparse
from contextlib import ExitStack, closing
import json
import os
from pathlib import Path
import re
import secrets
import signal
import subprocess
import sys
import tempfile
from threading import Event

import fdb

from tests.poc4.fdb_probe import local_cluster
from tests.poc_s3.acceptance import expect_error, sdk
from tests.poc_s3.restore_pressure import RecallFlow, await_restore, charges, prepare, restore_result
from tests.poc_s3.restore_process_recovery import FIXTURE_TIME
from tests.poc_s3.s3_flow import RESTORE_RECOVERY_PAGE, gateway
from tests.poc_s3.staging_pressure import RECALL, RECOVERY, bridge

DATA = b"durable charged recall"


class BudgetRecoveryFlow(RecallFlow):
    def __init__(self, db, work, budget, exit_at=None):
        super().__init__(db, work, budget, f"restore-budget-recovery-{work.name}")
        self.clock = lambda: FIXTURE_TIME
        self.exit_at = exit_at
        self.restore_volume = work / "simulated-media"
        self.watch_key = None
        self.scanned = Event()

    def exit_with_budget(self, code):
        self.budget.process.kill()
        assert self.budget.process.wait(timeout=5) == -signal.SIGKILL
        os._exit(code)

    def start_restore(self, *args, **kwargs):
        if self.exit_at == "admitted":
            self.exit_with_budget(71)
        return super().start_restore(*args, **kwargs)

    def commit_restore_result(self, tr):
        if self.exit_at == "staged":
            self.exit_with_budget(72)
        super().commit_restore_result(tr)

    def resume_pending_restore(self, row):
        worker = super().resume_pending_restore(row)
        if row.key == self.watch_key:
            self.scanned.set()
        return worker


def child(cluster, executable, work, exit_at):
    if not re.fullmatch(r"cryovault:poc4@127\.0\.0\.1:\d+\n", cluster.read_text()):
        raise ValueError("expected a disposable loopback FoundationDB cluster")
    with bridge(executable, work / "budget", reopen=True) as budget:
        flow = BudgetRecoveryFlow(fdb.open(str(cluster)), work, budget, exit_at)
        flow.restore_gate.set()
        assert flow.request_restore("cold-object", 3) == 202
        await_restore(flow)
    raise AssertionError("process did not reach its crash point")


def exercise(db, cluster, executable, work, exit_at, *, damage=False, foreign=False, background=False):
    with bridge(executable, work / "budget") as budget:
        flow = BudgetRecoveryFlow(db, work, budget)
        request, obj, archive = prepare(flow, DATA)
        budget.require("reserve", "recovery-hold", kind=RECOVERY, size=20)
        if foreign:
            budget.require("reserve", "other-recall", kind=RECALL, size=len(DATA))
            budget.require("stage", "other-recall", data=DATA)

    command = [sys.executable, "-m", __spec__.name, str(cluster), str(executable), "--child", str(work), exit_at]
    crashed = subprocess.run(command, check=False, timeout=20)
    assert crashed.returncode == (71 if exit_at == "admitted" else 72), crashed.returncode
    auth = ("restore-budget-recovery", secrets.token_hex(32))
    with bridge(executable, work / "budget", reopen=True) as budget:
        flow = BudgetRecoveryFlow(db, work, budget)
        slot = flow.state(request["Key"])[2]
        assert slot["state"] == "RUNNING" and slot["days"] == 3 and slot["source"] == archive
        job = slot["id"]
        pending_key = flow.key("restore_pending", obj["id"])
        pending = db[pending_key]
        assert pending and json.loads(pending) == slot
        expected = {"SHA256": obj["sha256"], "Size": obj["size"]}
        expected_charge = (len(DATA) * (2 if foreign else 1), 20)
        assert charges(flow) == expected_charge
        assert budget.call("verify", job, expected=expected)["Code"] == (
            "ok" if exit_at == "staged" else "not_staged")
        payload = work / "budget" / obj["sha256"]
        if exit_at == "staged" or foreign:
            assert payload.read_bytes() == DATA
            inode = payload.stat().st_ino
        else:
            assert not payload.exists()
        if exit_at == "staged":
            (flow.restore_volume / archive["name"]).unlink()
            if damage:
                payload.write_bytes(b"x" * len(DATA))

        if background:
            # Invalid keys are deliberately ahead of the real job. Recovery must
            # advance to the next page and must leave these rows intact.
            decoys = [flow.key("restore_pending", f"!{index:02d}") for index in range(RESTORE_RECOVERY_PAGE + 1)]
            tr = flow.transaction()
            for index, key in enumerate(decoys):
                tr[key] = pending if index % 2 else b"{"
            tr.commit().wait()
            contender = BudgetRecoveryFlow(db, work, budget)
            for candidate in (flow, contender):
                candidate.watch_key = pending_key
            wrong_volume = BudgetRecoveryFlow(db, work, budget)
            wrong_volume.volume = "OTHER-VOLUME"
            wrong_volume.watch_key = pending_key
            with gateway(wrong_volume, auth, recover_pending=True):
                assert wrong_volume.scanned.wait(timeout=8)
                assert wrong_volume.restore_thread is None and not wrong_volume.media_reads
            assert db[pending_key] == pending

        with ExitStack() as stack:
            endpoint = stack.enter_context(gateway(flow, auth, recover_pending=background))
            if background:
                stack.enter_context(gateway(contender, auth, recover_pending=True))
            client = stack.enter_context(closing(sdk(endpoint, auth)))
            expect_error("InvalidObjectState", lambda: client.get_object(**request))
            if background:
                for candidate in (flow, contender):
                    assert candidate.scanned.wait(timeout=8), "pending row was not inspected"
                owners = [candidate for candidate in (flow, contender) if candidate.restore_thread is not None]
                assert len(owners) == 1 and flow.state(request["Key"])[2] == slot
                owner, = owners
            else:
                assert restore_result(endpoint, auth, request) == (202, None)
                assert flow.state(request["Key"])[2] == slot
                assert restore_result(endpoint, auth, request) == (409, "RestoreAlreadyInProgress")
                owner = flow
            owner.restore_gate.set()
            await_restore(owner)
            result = flow.state(request["Key"])[2]
            assert owner.media_reads == ([job] if exit_at == "admitted" else [])
            assert db[pending_key] is None
            if background:
                assert all(db[key] == (pending if index % 2 else b"{") for index, key in enumerate(decoys))
            assert charges(flow) == expected_charge and len(flow.archive_events()) == 1
            if exit_at == "staged" or foreign:
                assert payload.stat().st_ino == inode
            if damage:
                assert result == {"state": "FAILED"}
                assert payload.read_bytes() == b"x" * len(DATA)
                assert budget.call("verify", job, expected=expected)["Code"] == "ledger_error"
                expect_error("InvalidObjectState", lambda: client.get_object(**request))
            else:
                assert result == {"state": "READY", "id": job, "expires": FIXTURE_TIME + 3 * 86400}
                assert budget.call("verify", job, expected=expected)["Code"] == "ok"
                with closing(client.get_object(**request)["Body"]) as data:
                    assert data.read() == DATA
    return {"exit_at": exit_at, "child_exit_code": crashed.returncode, "budget_owner_signal": "SIGKILL",
            "damaged": damage, "foreign_receipt": foreign, "result": result["state"],
            "recall_charge": expected_charge[0], "recovery_charge": expected_charge[1],
            "media_reads_on_restart": len(owner.media_reads), "background": background}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    parser.add_argument("budget_bridge", type=Path)
    parser.add_argument("--child", nargs=2, metavar=("WORK", "EXIT_AT"))
    parser.add_argument("--background", action="store_true")
    args = parser.parse_args()
    if not __debug__:
        parser.error("the probe requires enabled assertions")
    fdb.api_version(740)
    executable = args.budget_bridge.resolve()
    if args.child:
        child(args.release, executable, Path(args.child[0]), args.child[1])
        return
    with (tempfile.TemporaryDirectory(prefix="cryovault-recall-budget-restart-") as root,
          local_cluster(args.release.resolve(), with_process=True) as (db, server)):
        cluster = Path(server.args[server.args.index("-C") + 1])
        cases = [("admitted", {}), ("staged", {}), ("staged", {"damage": True}),
                 ("admitted", {"foreign": True})]
        for index, (exit_at, options) in enumerate(cases):
            work = Path(root) / str(index)
            work.mkdir()
            result = exercise(db, cluster, executable, work, exit_at, background=args.background, **options)
            print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
