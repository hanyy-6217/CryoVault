"""AT-054 signed PUT backpressure against the real local Staging budget."""

import argparse
import base64
from contextlib import closing, contextmanager
from hashlib import md5
import http.client
import json
from pathlib import Path
import re
import secrets
import subprocess
import tempfile
from threading import Lock
from urllib.parse import urlsplit

from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
from botocore.exceptions import ClientError
import fdb

from tests.poc4.fdb_probe import local_cluster
from tests.poc_s3.acceptance import expect_error, sdk
from tests.poc_s3.s3_flow import (
    BUCKET, REGION, Flow, Handler, S3Error, authenticate_headers, gateway, sha256, verify_payload,
)

UPLOAD, RECALL, REPLICA, RECOVERY = range(4)


class BudgetBridge:
    def __init__(self, process):
        self.process = process
        self.lock = Lock()

    def call(self, operation, reservation="", *, tenant="fixture", kind=UPLOAD, size=0, data=b"", expected=None):
        request = {"Op": operation, "Request": {"ID": reservation, "Tenant": tenant, "Class": kind, "Bytes": size}}
        if operation == "stage":
            request["Payload"] = base64.b64encode(data).decode()
        if expected is not None:
            request["Expected"] = expected
        with self.lock:
            self.process.stdin.write(json.dumps(request) + "\n")
            self.process.stdin.flush()
            line = self.process.stdout.readline()
        if not line:
            raise OSError("isolated staging budget process exited")
        return json.loads(line)

    def require(self, operation, reservation="", **kwargs):
        result = self.call(operation, reservation, **kwargs)
        if result["Code"] == "pressure":
            raise S3Error(503, "SlowDown")
        if result["Code"] != "ok":
            raise S3Error(503, "ServiceUnavailable")
        return result.get("Report")


@contextmanager
def bridge(executable, directory, *, reopen=False):
    command = [str(executable)]
    if reopen:
        command.append("--reopen")
    else:
        directory.mkdir(mode=0o700)
    command.append(str(directory))
    with subprocess.Popen(command, stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, text=True) as process:
        try:
            yield BudgetBridge(process)
        finally:
            process.stdin.close()
            try:
                status = process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
                raise
            if status != 0:
                raise RuntimeError(f"staging bridge exited with {status}")


class ChargedFlow(Flow):
    def __init__(self, database, work, label, budget):
        super().__init__(database, work, label, "NO-MEDIA")
        self.budget = budget

    def stage_put(self, reserved, data):
        self.budget.require("stage", reserved, data=data)
        etag = md5(data, usedforsecurity=False).hexdigest()
        obj = self.object_metadata(reserved, data, etag)
        path = self.work / "budget" / obj["sha256"]
        assert self.checked_bytes(path, obj) == data
        return obj

    def commit_staged_put(self, reserved, name, data):
        return self.publish_put(name, self.stage_put(reserved, data))

    def readable_path(self, obj, archive, restore):
        if archive["state"] == "PENDING":
            return self.work / "budget" / obj["sha256"]
        return super().readable_path(obj, archive, restore)


class PressureHandler(Handler):
    @contextmanager
    def request_content(self, length):
        if self.command != "PUT":
            with super().request_content(length) as content:
                yield content
            return
        if len(self.headers.get_all("Content-Length", [])) != 1:
            raise S3Error(400, "InvalidRequest")
        if not re.fullmatch(r"[a-f0-9]{64}", self.headers.get("x-amz-content-sha256", "")):
            raise S3Error(400, "BadDigest")
        signer = authenticate_headers(self)
        self.flow, name, query = self.request_target(signer)
        if name is None or query:
            raise S3Error(400, "InvalidRequest")

        self.before_reserve()
        self.reservation = secrets.token_hex(16)
        self.stage_started = False
        self.flow.budget.require("reserve", self.reservation, tenant=signer, size=length)
        try:
            self.before_upload_body()
            body = self.read_body(length)
            verify_payload(self, body)
            yield signer, body
        finally:
            if not self.stage_started:
                self.flow.budget.require("cancel", self.reservation)

    def before_reserve(self):
        pass

    def before_upload_body(self):
        pass

    def dispatch(self, name, query, body):
        if self.command != "PUT":
            return super().dispatch(name, query, body)
        obj = self.publish_reserved(name, body)
        self.reply(200, headers={"ETag": '"' + obj["etag"] + '"'})


    def publish_reserved(self, name, body):
        self.stage_started = True
        return self.flow.commit_staged_put(self.reservation, name, body)


def signed_request(endpoint, auth, key, signed_data, transmitted=b""):
    target = urlsplit(endpoint)
    path = f"/{BUCKET}/{key}"
    request = AWSRequest(method="PUT", url=endpoint + path, data=signed_data, headers={
        "Host": target.netloc, "Content-Length": str(len(signed_data)),
    })
    S3SigV4Auth(Credentials(*auth), "s3", REGION).add_auth(request)
    with closing(http.client.HTTPConnection(target.hostname, target.port, timeout=4)) as connection:
        connection.request("PUT", path, body=transmitted, headers=dict(request.headers.items()))
        response = connection.getresponse()
        return response.status, response.read()


def run_case(db, directory, executable, label, active, expected_bytes):
    directory.mkdir()
    with bridge(executable, directory / "budget") as budget:
        flow = ChargedFlow(db, directory, label, budget)
        auth = (f"pressure-{label}", secrets.token_hex(32))
        for kind, size in active:
            budget.require("reserve", f"hold-{kind}", kind=kind, size=size)
        budget.require("reserve", "rescue", tenant="rescue", kind=RECOVERY, size=20)
        before = budget.require("observe")
        by_class = before["classes"]
        assert by_class[RECOVERY]["charged_bytes"] == 20
        pressured = active[0][0]
        assert by_class[pressured]["borrowed_bytes"] == expected_bytes
        assert budget.call("reserve", "extra", kind=pressured, size=1)["Code"] == "pressure"
        media_before = sorted(entry.name for entry in (directory / "budget").iterdir())
        request = {"Bucket": BUCKET, "Key": "candidate"}
        data = bytes(range(31))
        with gateway(flow, auth, PressureHandler) as endpoint, closing(sdk(endpoint, auth)) as client:
            # A peer that has sent only headers must get a final decision. The
            # server's body-read timeout is longer than this peer's timeout.
            status, response = signed_request(endpoint, auth, request["Key"], data)
            assert status == 503 and b"<Code>SlowDown</Code>" in response, (status, response)
            try:
                client.put_object(**request, Body=data)
            except ClientError as exc:
                assert exc.response["ResponseMetadata"]["HTTPStatusCode"] == 503
                assert exc.response["Error"]["Code"] == "SlowDown"
            else:
                raise AssertionError("signed SDK PUT bypassed staging budget")
            unauthorized = (auth[0], "incorrect")
            assert signed_request(endpoint, unauthorized, request["Key"], data)[0] == 403
            expect_error("NoSuchKey", lambda: client.get_object(**request))
            assert budget.require("observe") == before
            assert sorted(entry.name for entry in (directory / "budget").iterdir()) == media_before

            budget.require("cancel", f"hold-{pressured}")
            available = budget.require("observe")
            wrong_data = b"x" * len(data)
            status, response = signed_request(endpoint, auth, request["Key"], data, wrong_data)
            assert status == 400 and b"<Code>BadDigest</Code>" in response
            assert budget.require("observe") == available
            expect_error("NoSuchKey", lambda: client.get_object(**request))
            expect_error("BadDigest", lambda: client.put_object(**request, Body=data, ChecksumCRC32="AAAAAA=="))
            assert budget.require("observe") == available
            assert sorted(entry.name for entry in (directory / "budget").iterdir()) == media_before
            expect_error("NoSuchKey", lambda: client.get_object(**request))
            assert client.put_object(**request, Body=data, ChecksumAlgorithm="CRC32")[
                "ResponseMetadata"]["HTTPStatusCode"] == 200
            assert client.head_object(**request)["ContentLength"] == len(data)
            with client.get_object(**request)["Body"] as stream:
                assert stream.read() == data
            settled = budget.require("observe")
            assert settled["classes"][UPLOAD]["charged_bytes"] == len(data)
            assert settled["classes"][RECOVERY]["charged_bytes"] == 20
            assert (directory / "budget" / sha256(data)).read_bytes() == data
        return {"class": by_class[pressured]["class"], "borrowed_bytes": expected_bytes,
                "header_only_status": 503, "sdk_pressure_status": 503, "digest_error_status": 400,
                "declared_checksum_error_status": 400,
                "retried_bytes": len(data), "charged_recovery_bytes": 20}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release_dir", type=Path)
    parser.add_argument("budget_bridge", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("the probe requires enabled assertions")
    fdb.api_version(740)
    with tempfile.TemporaryDirectory(prefix="cryo-staging-pressure-") as work:
        with local_cluster(args.release_dir.resolve()) as db:
            for label, holds, limit in (
                    ("upload", ((UPLOAD, 70), (RECALL, 20), (REPLICA, 10)), 40),
                    ("recall", ((RECALL, 60),), 40), ("replica", ((REPLICA, 50),), 40)):
                summary = run_case(db, Path(work) / label, args.budget_bridge.resolve(), label, holds, limit)
                print(json.dumps(summary, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
