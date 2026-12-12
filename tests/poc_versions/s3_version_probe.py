"""AWS SDK version protocol and mock GC/Reclaim against a disposable FDB namespace."""

import argparse
from contextlib import closing
from hashlib import md5, sha256
from pathlib import Path
import secrets
import tempfile
from unittest.mock import patch
from urllib.parse import parse_qs

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import CONFLICT, commit, expect_conflict, local_cluster
from tests.poc_s3.acceptance import expect_error, sdk
from tests.poc_s3.s3_flow import BUCKET, Flow, Handler, S3Error, gateway, matches_etag

DATA = b"DATA"
MARKER = b"MARKER"
RETIRED = b"RETIRED"
SOURCES = ("staging", "tape")


def content_etag(body):
    return '"' + md5(body, usedforsecurity=False).hexdigest() + '"'


class VersionFlow(Flow):
    def add(self, name, body=None):
        tr = self.transaction()
        version = self.add_entry(tr, name, body)
        commit(tr)
        return version

    def check_put_conditions(self, tr, name, if_match, create_only):
        head = tr[self.key("head", name)].value
        current = False
        if head is not None:
            version = head.decode()
            raw = tr[self.key("version", name, version)].value
            if raw is None:
                raise S3Error(503, "ServiceUnavailable")
            state, _, blob = tuples.unpack(raw)
            if state not in (DATA, MARKER):
                raise S3Error(503, "ServiceUnavailable")
            current = state == DATA
        if if_match:
            if not current:
                raise S3Error(404, "NoSuchKey")
            stored = tr[self.key("etag", name, version)].value
            if stored is None:
                # Older versions of the isolated fixture only stored payload metadata.
                body = tr[self.key("body", blob)].value
                if body is None or sha256(body).hexdigest() != blob:
                    raise S3Error(503, "ServiceUnavailable")
                tag = content_etag(body)
            else:
                tag = stored.decode()
            if not matches_etag(if_match, tag):
                raise S3Error(412, "PreconditionFailed")
        if create_only and current:
            raise S3Error(412, "PreconditionFailed")

    def prepare_conditional_put(self, name, body, if_match, create_only):
        tr = self.transaction()
        self.check_put_conditions(tr, name, if_match, create_only)
        return tr, self.add_entry(tr, name, body)

    def conditional_put(self, name, body, if_match, create_only):
        tr, version = self.prepare_conditional_put(name, body, if_match, create_only)
        try:
            commit(tr)
        except fdb.FDBError as error:
            if error.code != CONFLICT:
                raise
            # Report the new current-head precondition, if it changed. A
            # still-valid condition allows a fresh request, not an implicit retry.
            self.check_put_conditions(self.transaction(), name, if_match, create_only)
            raise S3Error(409, "ConditionalRequestConflict") from error
        return version

    def add_entry(self, tr, name, body=None):
        seq_key = self.key("seq", name)
        seq = 1 + tuples.unpack(tr[seq_key].value or tuples.pack((0,)))[0]
        version = str(seq)
        tr[seq_key] = tuples.pack((seq,))
        tr[self.key("order", name, seq)] = version.encode()
        tr[self.key("head", name)] = version.encode()
        blob = sha256(body).hexdigest() if body is not None else ""
        tr[self.key("version", name, version)] = tuples.pack((DATA if blob else MARKER, seq, blob))
        if blob:
            tr[self.key("etag", name, version)] = content_etag(body).encode()
            tr[self.key("body", blob)] = body
            for source in SOURCES:
                guard = self.key("source", source, blob)
                if tr[guard].value not in (None, b"ACTIVE"):
                    raise S3Error(409, "OperationAborted")
                tr[guard] = b"ACTIVE"
                tr[self.key("ref", source, blob, name, version)] = b"LIVE"
        return version

    def read(self, name, version=None):
        return self.read_at(self.transaction(), name, version)

    def read_at(self, tr, name, version=None):
        if version is None:
            head = tr[self.key("head", name)].value
            if head is None:
                raise S3Error(404, "NoSuchKey")
            version = head.decode()
        raw = tr[self.key("version", name, version)].value
        if raw is None or tuples.unpack(raw)[0] == RETIRED:
            raise S3Error(404, "NoSuchVersion")
        state, _, blob = tuples.unpack(raw)
        return state, version, self.read_payload(tr, name, version, blob) if state == DATA else b""

    def read_payload(self, tr, name, version, blob):
        return tr[self.key("body", blob)].value

    @staticmethod
    def replay_result(tr, receipt, identity):
        raw = tr[receipt].value
        if raw is None:
            return None
        *recorded, result = tuples.unpack(raw)
        if tuple(recorded) != identity:
            raise S3Error(409, "OperationAborted")
        return result

    def prepare_expire_current(self, name, version, operation, policy=b"policy-1"):
        tr = self.transaction()
        receipt = self.key("version-event", operation)
        identity = (name, version, policy, b"current-expiry")
        previous = self.replay_result(tr, receipt, identity)
        if previous is not None:
            return None, previous
        raw = tr[self.key("version", name, version)].value
        if (tr[self.key("policy")].value != policy or tr[self.key("head", name)].value != version.encode()
                or raw is None or tuples.unpack(raw)[0] != DATA):
            raise S3Error(409, "OperationAborted")
        marker = self.add_entry(tr, name)
        tr[receipt] = tuples.pack(identity + (marker,))
        return tr, marker

    def prepare_retire(self, name, version, operation, now, policy=b"policy-1", *, lifecycle=False):
        tr = self.transaction()
        receipt = self.key("version-event", operation)
        identity = (name, version, policy, b"noncurrent-expiry" if lifecycle else b"delete-version")
        previous = self.replay_result(tr, receipt, identity)
        raw = tr[self.key("version", name, version)].value
        if previous is not None:
            if previous != b"retired" or raw is None or tuples.unpack(raw)[0] != RETIRED:
                raise S3Error(409, "OperationAborted")
            return None
        if raw is None or tuples.unpack(raw)[0] == RETIRED:
            raise S3Error(404, "NoSuchVersion")
        state, seq, blob = tuples.unpack(raw)
        head = self.key("head", name)
        current = tr[head].value == version.encode()
        if lifecycle and (current or state != DATA):
            raise S3Error(409, "OperationAborted")
        retention = tr[self.key("retention", name, version)].value
        if tr[self.key("policy")].value != policy:
            raise S3Error(409, "OperationAborted")
        if state == DATA and (tr[self.key("hold", name, version)].value is not None
                              or (retention and now < tuples.unpack(retention)[0])):
            raise S3Error(403, "AccessDenied")
        tr[self.key("version", name, version)] = tuples.pack((RETIRED, seq, blob))
        del tr[self.key("order", name, seq)]
        if current:
            span = tuples.range(self.prefix + ("order", name))
            previous = list(tr.get_range(span.start, span.stop, limit=1, reverse=True))
            if previous:
                tr[head] = previous[0].value
            else:
                del tr[head]
        if state == DATA:
            for source in SOURCES:
                del tr[self.key("ref", source, blob, name, version)]
        tr[receipt] = tuples.pack(identity + (b"retired",))
        return tr

    def retire(self, *args, **kwargs):
        tr = self.prepare_retire(*args, **kwargs)
        if tr is not None:
            commit(tr)

    def prepare_claim(self, source, blob, operation):
        tr = self.transaction()
        guard = self.key("source", source, blob)
        receipt = self.key("collection", source, blob)
        if tr[receipt].value == operation:
            if tr[guard].value != b"CLAIMED":
                raise S3Error(409, "OperationAborted")
            return "replayed"
        if tr[guard].value != b"ACTIVE":
            return None
        for prefix in ("ref", "pin", "dependency"):
            span = tuples.range(self.prefix + (prefix, source, blob))
            if list(tr.get_range(span.start, span.stop, limit=1)):
                return None
        tr[guard] = b"CLAIMED"
        tr[receipt] = operation
        return tr

    def prepare_pin(self, source, blob):
        tr = self.transaction()
        if tr[self.key("source", source, blob)].value != b"ACTIVE":
            return None
        tr[self.key("pin", source, blob, "reader")] = b"HELD"
        return tr

    def prepare_publish_reference(self, source, name, version):
        tr = self.transaction()
        raw = tr[self.key("version", name, version)].value
        if raw is None:
            raise S3Error(409, "OperationAborted")
        state, _, blob = tuples.unpack(raw)
        if state != DATA or tr[self.key("source", source, blob)].value != b"ACTIVE":
            raise S3Error(409, "OperationAborted")
        tr[self.key("ref", source, blob, name, version)] = b"LIVE"
        return tr


class VersionHandler(Handler):
    do_DELETE = Handler.serve

    def dispatch(self, name, query, body):
        flow = self.server.flow
        params = parse_qs(query, strict_parsing=True)
        if params and (set(params) != {"versionId"} or len(params["versionId"]) != 1):
            raise S3Error(400, "InvalidArgument")
        version = params.get("versionId", [None])[0]
        if self.command == "PUT" and version is None:
            if_match = self.headers.get_all("If-Match", [])
            if_none_match = [value.strip() for value in self.headers.get_all("If-None-Match", [])]
            if if_none_match and if_none_match != ["*"]:
                raise S3Error(400, "InvalidArgument")
            if if_match or if_none_match:
                created = flow.conditional_put(name, body, if_match, bool(if_none_match))
            else:
                created = flow.add(name, body)
            self.reply(200, headers={"x-amz-version-id": created, "ETag": content_etag(body)})
        elif self.command == "DELETE":
            if version is None:
                marker = flow.add(name)
                self.reply(204, headers={"x-amz-version-id": marker, "x-amz-delete-marker": "true"})
            else:
                state, _, _ = flow.read(name, version)
                flow.retire(name, version, secrets.token_hex(16), 0)
                headers = {"x-amz-version-id": version}
                if state == MARKER:
                    headers["x-amz-delete-marker"] = "true"
                self.reply(204, headers=headers)
        elif self.command in ("GET", "HEAD"):
            state, resolved, payload = flow.read(name, version)
            headers = {"x-amz-version-id": resolved}
            if state == MARKER:
                headers["x-amz-delete-marker"] = "true"
                if version:
                    headers["Last-Modified"] = "Sat, 12 Dec 2026 00:00:00 GMT"
                code = b"MethodNotAllowed" if version else b"NoSuchKey"
                self.reply(405 if version else 404, b"<Error><Code>" + code + b"</Code></Error>", headers)
            else:
                headers["ETag"] = content_etag(payload)
                if self.command == "HEAD":
                    headers["Content-Length"] = str(len(payload))
                self.reply(200, payload, headers)
        else:
            raise S3Error(405, "MethodNotAllowed")


def exercise_conditional_writes(flow, client):
    name = "conditional version acceptance"
    key = {"Bucket": BUCKET, "Key": name}
    rejected = b"rejected conditional payload"
    expect_error("NoSuchKey", lambda: client.put_object(**key, Body=rejected, IfMatch='"stale"'))
    first = client.put_object(**key, Body=b"initial", IfNoneMatch="*")
    expect_error("PreconditionFailed", lambda: client.put_object(**key, Body=rejected, IfNoneMatch="*"))
    expect_error("PreconditionFailed", lambda: client.put_object(**key, Body=rejected, IfMatch='"stale"'))
    assert client.head_object(**key)["VersionId"] == first["VersionId"]
    assert flow.database[flow.key("body", sha256(rejected).hexdigest())] is None
    # Current tags are carried by metadata, including for earlier fixtures
    # whose tags must be derived from the original immutable payload.
    del flow.database[flow.key("etag", name, first["VersionId"])]
    second = client.put_object(**key, Body=b"conditional overwrite", IfMatch=first["ETag"])
    assert second["VersionId"] == "2"

    pending, _ = flow.prepare_conditional_put(name, rejected, [second["ETag"]], False)
    marker = client.delete_object(**key)
    expect_conflict(pending)
    expect_error("NoSuchKey", lambda: client.put_object(**key, Body=rejected, IfMatch=second["ETag"]))
    assert client.head_object(**key, VersionId=second["VersionId"])["ETag"] == second["ETag"]
    for source in SOURCES:
        old_blob = sha256(b"conditional overwrite").hexdigest()
        assert flow.database[flow.key("ref", source, old_blob, name, second["VersionId"])] == b"LIVE"
    winner = client.put_object(**key, Body=b"new after marker", IfNoneMatch="*")
    assert (marker["VersionId"], winner["VersionId"]) == ("3", "4")
    assert client.head_object(**key)["VersionId"] == winner["VersionId"]

    race_key = {"Bucket": BUCKET, "Key": "conditional create race"}
    contender, _ = flow.prepare_conditional_put(race_key["Key"], rejected, [], True)
    won = client.put_object(**race_key, Body=b"first winner", IfNoneMatch="*")
    expect_conflict(contender)
    expect_error("PreconditionFailed", lambda: client.put_object(**race_key, Body=rejected, IfNoneMatch="*"))
    assert won["VersionId"] == "1"
    assert flow.database[flow.key("body", sha256(rejected).hexdigest())] is None

    # A new data version wins the same conflict with an in-flight If-Match.
    pending, _ = flow.prepare_conditional_put(name, rejected, [winner["ETag"]], False)
    replacement = client.put_object(**key, Body=b"latest", IfMatch=winner["ETag"])
    expect_conflict(pending)
    expect_error("PreconditionFailed", lambda: client.put_object(**key, Body=rejected, IfMatch=winner["ETag"]))
    assert replacement["VersionId"] == "5" and client.head_object(**key)["VersionId"] == "5"

    prepare = flow.prepare_conditional_put

    def replace_with_same_etag(*args):
        contender = prepare(*args)
        flow.add(name, b"latest")
        return contender

    with patch.object(flow, "prepare_conditional_put", side_effect=replace_with_same_etag):
        expect_error("ConditionalRequestConflict",
                     lambda: client.put_object(**key, Body=rejected, IfMatch=replacement["ETag"]))
    assert client.head_object(**key)["VersionId"] == "6"
    assert flow.database[flow.key("body", sha256(rejected).hexdigest())] is None
    print("CV-014 signed conditional PUT: absent, stale, and current ETags; create after marker; "
          "four native conflicts including signed 409; previous version references preserved", flush=True)


def exercise(db, root):
    flow = VersionFlow(db, root, "versions", "mock-tape")
    db[flow.key("policy")] = b"policy-1"
    credentials = ("version-poc", secrets.token_hex(32))
    key = {"Bucket": BUCKET, "Key": "version acceptance"}
    name = key["Key"]
    data = b"shared retained data"
    blob = sha256(data).hexdigest()
    with gateway(flow, credentials, VersionHandler) as url, closing(sdk(url, credentials)) as client:
        v1 = client.put_object(**key, Body=data)["VersionId"]
        v2 = client.put_object(**key, Body=data)["VersionId"]
        marker = client.delete_object(**key)
        assert marker["DeleteMarker"] and marker["VersionId"] not in (v1, v2)
        expect_error("NoSuchKey", lambda: client.get_object(**key))
        expect_error("MethodNotAllowed", lambda: client.get_object(**key, VersionId=marker["VersionId"]))
        for v in (v1, v2):
            assert client.head_object(**key, VersionId=v)["VersionId"] == v
            with client.get_object(**key, VersionId=v)["Body"] as body:
                assert body.read() == data
        assert client.delete_object(**key, VersionId=marker["VersionId"])["DeleteMarker"]
        assert client.head_object(**key)["VersionId"] == v2
        db[flow.key("hold", name, v1)] = b"legal"
        expect_error("AccessDenied", lambda: client.delete_object(**key, VersionId=v1))
        del db[flow.key("hold", name, v1)]
        db[flow.key("retention", name, v1)] = tuples.pack((10,))
        expect_error("AccessDenied", lambda: client.delete_object(**key, VersionId=v1))
        flow.retire(name, v1, "lifecycle-v1", 10, lifecycle=True)
        flow.retire(name, v1, "lifecycle-v1", 10, lifecycle=True)
        expect_error("NoSuchVersion", lambda: client.get_object(**key, VersionId=v1))
        for source in SOURCES:
            assert flow.prepare_claim(source, blob, b"collect") is None

        stale_delete = flow.prepare_retire(name, v2, "racing-delete", 10)
        replacement = client.put_object(**key, Body=b"new head")["VersionId"]
        expect_conflict(stale_delete)
        assert client.delete_object(**key, VersionId=v2)["VersionId"] == v2
        assert client.head_object(**key)["VersionId"] == replacement
        exercise_conditional_writes(flow, client)

    for source in SOURCES:
        dependency = flow.key("dependency", source, blob, "checkpoint")
        db[dependency] = b"HELD"
        assert flow.prepare_claim(source, blob, b"collect") is None
        del db[dependency]
        pin = flow.prepare_pin(source, blob)
        interrupted = flow.prepare_claim(source, blob, b"collect")
        interrupted.cancel()
        assert db[flow.key("collection", source, blob)] is None
        if source == "staging":
            claim = flow.prepare_claim(source, blob, b"collect")
            commit(pin)
            expect_conflict(claim)
            assert flow.prepare_claim(source, blob, b"collect") is None
            del db[flow.key("pin", source, blob, "reader")]
            commit(flow.prepare_claim(source, blob, b"collect"))
        else:
            commit(flow.prepare_claim(source, blob, b"collect"))
            expect_conflict(pin)
        assert flow.prepare_claim(source, blob, b"collect") == "replayed"
        assert flow.prepare_claim(source, blob, b"other") is None
        assert flow.prepare_pin(source, blob) is None
    print("CR4-002 signed S3: cover/delete marker/history/marker removal/retention; "
          "old-head delete conflicted with overwrite; both mock collectors guarded and idempotent")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release_dir", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("the probe requires enabled assertions")
    fdb.api_version(740)
    with tempfile.TemporaryDirectory(prefix="cryovault-versions-") as root:
        with local_cluster(args.release_dir.resolve()) as db:
            exercise(db, Path(root))


if __name__ == "__main__":
    main()
