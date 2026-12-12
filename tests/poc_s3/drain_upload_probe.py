"""AT-040 signed upload admission using disposable etcd, FDB and durable Staging."""

import argparse
from base64 import b64decode
from contextlib import closing, contextmanager
import json
from pathlib import Path
import secrets
import signal
import tempfile
from unittest.mock import patch
from urllib.error import URLError

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import local_cluster
from tests.poc_control.fixtures import b64, etcd
from tests.poc_s3.acceptance import expect_error, sdk
from tests.poc_s3.s3_flow import BUCKET, S3Error, encoded, gateway
from tests.poc_s3.staging_pressure import (
    RECOVERY, UPLOAD, ChargedFlow, PressureHandler, bridge, signed_request,
)
from tests.poc_safety.drain_cli_probe import invoke
from tests.poc_safety.stop_mirror_probe import cas, read

STATE = b"/cryovault/safety/drain-upload/state"
POLICY = b"/cryovault/safety/drain-upload/upload-policy"
MIRROR = tuples.pack(("safety_admission", "drain-upload"))
MODE = "DRAIN_SCHEDULING"


def authority(service):
    reply = service.request("/v3/kv/txn", {
        "success": [{"requestRange": {"key": b64(key)}} for key in (STATE, POLICY)],
    })
    state_response, policy_response = reply["responses"]
    entries = []
    for key, response in zip((STATE, POLICY), (state_response, policy_response)):
        entry, = response["response_range"]["kvs"]
        if b64decode(entry["key"]) != key or int(entry.get("lease", "0")):
            raise ValueError("invalid authority record")
        value = b64decode(entry["value"], validate=True)
        revision = int(entry["mod_revision"])
        if revision <= 0:
            raise ValueError("invalid authority revision")
        entries.append((json.loads(value), revision))
    return entries


class DrainHandler(PressureHandler):
    @contextmanager
    def request_content(self, length):
        if self.command == "POST":
            raise S3Error(503, "ServiceUnavailable")
        with super().request_content(length) as content:
            yield content

    def gate(self, tr):
        try:
            mirrored = tr[MIRROR].value
            policy_mirror = tr[self.flow.key("upload-policy-revision")].value
            (state, state_revision), (policy, policy_revision) = authority(self.server.authority)
            fence = state["Fence"]
            epoch, incarnation = fence["Epoch"], fence["Incarnation"]
            if (type(epoch) is not int or not 0 <= epoch < 2**64
                    or not isinstance(incarnation, str) or not incarnation
                    or state["Mode"] != MODE or policy != {"Fence": fence, "AllowUpload": True}
                    or policy["AllowUpload"] is not True
                    or mirrored != tuples.pack((incarnation, epoch, MODE))
                    or policy_mirror != tuples.pack((policy_revision,))):
                raise ValueError("drain upload admission denied")
        except (OSError, URLError, TypeError, ValueError, KeyError) as error:
            raise S3Error(503, "ServiceUnavailable") from error
        return state_revision, policy_revision

    def recheck(self, tr):
        if self.gate(tr) != self.admitted_revision:
            raise S3Error(503, "ServiceUnavailable")

    def pre_body_transaction(self):
        tr = self.flow.transaction()
        tr.options.set_timeout(1000)
        return tr

    def before_reserve(self):
        self.admitted_revision = self.gate(self.pre_body_transaction())

    def before_upload_body(self):
        self.recheck(self.pre_body_transaction())

    def publish_reserved(self, name, body):
        self.recheck(self.flow.transaction())
        self.stage_started = True
        obj = self.flow.stage_put(self.reservation, body)
        self.server.after_stage()
        tr = self.flow.transaction()
        self.recheck(tr)
        return self.flow.publish_put(name, obj, tr=tr)


def exercise(db, fdb_process, root, executable, service, etcd_process, cli=None):
    with bridge(executable, root / "budget") as budget:
        flow = ChargedFlow(db, root, "drain-upload", budget)
        credentials = ("drain-upload", secrets.token_hex(32))

        def configure(server):
            server.authority = service
            server.after_stage = lambda: None

        def write_authority(key, value):
            _, prior = read(service, key)
            assert cas(service, [(key, prior)], [(key, encoded(value))])
            return read(service, key)[1]

        def write_state(mode, epoch, *, mirror=True):
            fence = {"Incarnation": "fixture", "Epoch": epoch}
            write_authority(STATE, {"Fence": fence, "Mode": mode})
            if mirror:
                db[MIRROR] = tuples.pack(("fixture", epoch, mode))

        def set_policy(enabled, *, mirror=True):
            revision = write_authority(POLICY, {
                "Fence": {"Incarnation": "fixture", "Epoch": 8}, "AllowUpload": enabled,
            })
            if mirror:
                db[flow.key("upload-policy-revision")] = tuples.pack((revision,))

        def with_revocation(server):
            configure(server)
            server.after_stage = lambda: write_state("HALT_IMMEDIATE", 9, mirror=False)

        body = b"safe upload during drain"
        budget.require("reserve", "rescue", tenant="rescue", kind=RECOVERY, size=20)
        baseline = budget.require("observe")
        with gateway(flow, credentials, DrainHandler, configure=configure) as url, closing(sdk(url, credentials)) as client:
            if cli is None:
                write_state(MODE, 8)
            else:
                write_state("RUNNING", 7)
                response = invoke(cli, service, "safety", "drain", "--id", "probe-drain",
                                  "--actor", "probe", "--reason", "verify staging during drain",
                                  "--incarnation", "fixture", "--epoch", "7", cluster="drain-upload")
                assert response.returncode == 0, response.stderr
                state = json.loads(response.stdout)["State"]
                assert state == {"Fence": {"Incarnation": "fixture", "Epoch": 8}, "Mode": MODE}
                db[MIRROR] = tuples.pack(("fixture", 8, MODE))
                print("AT-040 signed PUT: scheduling drain created through cryovaultctl at epoch 8", flush=True)
            set_policy(False)
            rejected = signed_request(url, credentials, "disabled", body)
            assert rejected[0] == 503 and b"ServiceUnavailable" in rejected[1]
            assert budget.require("observe") == baseline

            set_policy(True, mirror=False)
            assert signed_request(url, credentials, "lagging", body)[0] == 503
            assert budget.require("observe") == baseline

            set_policy(True)
            for label, process in (("etcd-outage", etcd_process), ("fdb-outage", fdb_process)):
                process.send_signal(signal.SIGSTOP)
                try:
                    status, response = signed_request(url, credentials, label, body)
                    assert status == 503 and b"ServiceUnavailable" in response
                    assert budget.require("observe") == baseline
                finally:
                    process.send_signal(signal.SIGCONT)
            # An explicit policy cannot borrow reserved recovery capacity.
            budget.require("reserve", "pressure", kind=UPLOAD, size=60)
            pressured = signed_request(url, credentials, "pressure", body)
            assert pressured[0] == 503 and b"SlowDown" in pressured[1]
            budget.require("cancel", "pressure")
            assert budget.require("observe") == baseline

            require = budget.require

            def revoke_during_reserve(operation, reservation="", **kwargs):
                result = require(operation, reservation, **kwargs)
                if operation == "reserve":
                    set_policy(False, mirror=False)
                return result

            with patch.object(budget, "require", side_effect=revoke_during_reserve):
                assert signed_request(url, credentials, "before-body", body)[0] == 503
            assert budget.require("observe") == baseline
            set_policy(True)

            client.put_object(Bucket=BUCKET, Key="accepted", Body=body)
            with client.get_object(Bucket=BUCKET, Key="accepted")["Body"] as content:
                assert content.read() == body
            obj, _ = flow.read_version(flow.transaction(), "accepted")
            expect_error("ServiceUnavailable", lambda: client.restore_object(
                Bucket=BUCKET, Key="accepted", RestoreRequest={"Days": 1}))
            assert db[flow.key("restore", obj["id"])] is None
            assert flow.state("accepted")[1]["state"] == "PENDING"
            assert budget.require("observe")["classes"][RECOVERY]["charged_bytes"] == 20
            assert obj["size"] == len(body)

        publish = flow.publish_put

        def race_mirror(name, obj, *, tr):
            # The transaction already read the policy mirror. A revocation
            # must fence the delayed publication even after the live check.
            set_policy(False)
            return publish(name, obj, tr=tr)

        with (patch.object(flow, "publish_put", side_effect=race_mirror),
              gateway(flow, credentials, DrainHandler, configure=configure) as url,
              closing(sdk(url, credentials)) as client):
            expect_error("ServiceUnavailable", lambda: client.put_object(
                Bucket=BUCKET, Key="mirror-conflict", Body=b"race"))
            assert db[flow.key("object", "mirror-conflict")] is None
            assert budget.require("observe")["classes"][UPLOAD]["charged_bytes"] == len(body) + 4

        set_policy(True)
        with gateway(flow, credentials, DrainHandler, configure=with_revocation) as url, closing(sdk(url, credentials)) as client:
            expect_error("ServiceUnavailable", lambda: client.put_object(Bucket=BUCKET, Key="revoked", Body=body + b"!"))
            assert db[flow.key("object", "revoked")] is None
            assert budget.require("observe")["classes"][UPLOAD]["charged_bytes"] == len(body) * 2 + 5
            assert budget.require("observe")["classes"][RECOVERY]["charged_bytes"] == 20
            assert signed_request(url, credentials, "after-halt", body)[0] == 503
    with bridge(executable, root / "budget", reopen=True) as reopened:
        usage = reopened.require("observe")["classes"]
        assert usage[UPLOAD]["charged_bytes"] == len(body) * 2 + 5
        assert usage[RECOVERY]["charged_bytes"] == 20
    print("AT-040 signed PUT: default deny, stale mirror, etcd and FDB outages, pressure "
          "and post-reservation revocation rejected before body; "
          "authorized bytes persisted, restore blocked, concurrent halt and FDB mirror conflict "
          "withheld publication and retained charges after ledger reopen", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    parser.add_argument("budget_bridge", type=Path)
    parser.add_argument("etcd", type=Path)
    parser.add_argument("--cli", type=Path, help="initiate the scheduling drain with the operator CLI")
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    fdb.api_version(740)
    with (tempfile.TemporaryDirectory(prefix="cv-drain-upload-") as work,
          local_cluster(args.release.resolve(), with_process=True) as (db, fdb_process),
          etcd(args.etcd.resolve(), with_process=True) as (service, etcd_process)):
        exercise(db, fdb_process, Path(work), args.budget_bridge.resolve(), service, etcd_process,
                 args.cli.resolve() if args.cli else None)


if __name__ == "__main__":
    main()
