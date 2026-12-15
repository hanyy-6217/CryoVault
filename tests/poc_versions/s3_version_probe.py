"""AWS SDK version protocol and mock GC/Reclaim against a disposable FDB namespace."""

import argparse
from contextlib import closing
from datetime import UTC, datetime
from hashlib import md5, sha256
import json
from pathlib import Path
import re
import secrets
import tempfile
import time
from unittest.mock import patch
from urllib.parse import parse_qs, quote
from xml.etree import ElementTree as ET

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import CONFLICT, commit, expect_conflict, local_cluster
from tests.poc_s3.acceptance import expect_error, sdk
from tests.poc_s3.s3_flow import BUCKET, Flow, Handler, S3Error, gateway, listing_group, matches_etag

DATA = b"DATA"
MARKER = b"MARKER"
RETIRED = b"RETIRED"
SOURCES = ("staging", "tape")
COMMIT_UNKNOWN = 1021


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

    def prepare_conditional_put(self, name, body, if_match, create_only, request_id=None, actor="fixture"):
        request_id = request_id or secrets.token_hex(16)
        tr = self.transaction()
        identity = self.upload_identity(name, body, if_match, create_only, actor)
        previous = self.check_upload_receipt(tr, request_id, identity)
        if previous is not None:
            return None, previous
        self.check_put_conditions(tr, name, if_match, create_only)
        version = self.add_entry(tr, name, body)
        tr[self.key("upload-archive-event", request_id)] = tuples.pack((name, version, identity[2]))
        tr[self.key("upload_commit", request_id)] = tuples.pack(identity + (version,))
        return tr, version

    @staticmethod
    def upload_identity(name, body, if_match, create_only, actor):
        return (name, actor, sha256(body).hexdigest(), len(body), tuple(if_match), create_only)

    def check_upload_receipt(self, tr, request_id, identity):
        previous = self.replay_result(tr, self.key("upload_commit", request_id), identity)
        event = tr[self.key("upload-archive-event", request_id)].value
        if previous is None:
            if event is not None:
                raise S3Error(503, "ServiceUnavailable")
            return None
        name, _, digest, *_ = identity
        raw = tr[self.key("version", name, previous)].value
        if raw is not None and event == tuples.pack((name, previous, digest)):
            state, sequence, blob = tuples.unpack(raw)
            if state in (DATA, RETIRED) and str(sequence) == previous and blob == digest:
                return previous
        raise S3Error(503, "ServiceUnavailable")

    def put_version(self, name, body, if_match, create_only, *, request_id, actor):
        tr, version = self.prepare_conditional_put(name, body, if_match, create_only, request_id, actor)
        if tr is None:
            return version
        try:
            self.commit_version_put(tr)
        except fdb.FDBError as error:
            if error.code not in (COMMIT_UNKNOWN, CONFLICT):
                raise
            identity = self.upload_identity(name, body, if_match, create_only, actor)
            previous = self.check_upload_receipt(self.transaction(), request_id, identity)
            if previous is not None:
                return previous
            if error.code == COMMIT_UNKNOWN:
                raise S3Error(503, "ServiceUnavailable") from error
            if not (if_match or create_only):
                raise
            # Report the new current-head precondition, if it changed. A
            # still-valid condition allows a fresh request, not an implicit retry.
            self.check_put_conditions(self.transaction(), name, if_match, create_only)
            raise S3Error(409, "ConditionalRequestConflict") from error
        return version

    @staticmethod
    def commit_version_put(tr):
        commit(tr)

    def add_entry(self, tr, name, body=None):
        seq_key = self.key("seq", name)
        seq = 1 + tuples.unpack(tr[seq_key].value or tuples.pack((0,)))[0]
        version = str(seq)
        tr[seq_key] = tuples.pack((seq,))
        tr[self.key("order", name, seq)] = version.encode()
        tr[self.key("head", name)] = version.encode()
        blob = sha256(body).hexdigest() if body is not None else ""
        tag = content_etag(body) if blob else ""
        tr[self.key("version", name, version)] = tuples.pack((DATA if blob else MARKER, seq, blob))
        tr[self.key("version-listing", name, version)] = tuples.pack(
            (int(self.clock()), len(body) if blob else 0, tag))
        if blob:
            tr[self.key("etag", name, version)] = tag.encode()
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

    def listing_entries(self, tr, name, head, records):
        pending = []
        for record in records:
            version = record.value.decode()
            sequence = tuples.unpack(record.key)[-1]
            # Fetch the two records without waiting between reads. Both
            # futures use the same transaction as the head and order scan.
            state = tr[self.key("version", name, version)]
            metadata = tr[self.key("version-listing", name, version)]
            pending.append((version, sequence, state, metadata))
        return [self.listing_entry(tr, name, head, version, sequence, state.value, metadata.value)
                for version, sequence, state, metadata in pending]

    def listing_entry(self, tr, name, head, version, sequence, raw, metadata):
        if raw is None:
            raise S3Error(503, "ServiceUnavailable")
        state, stored_sequence, blob = tuples.unpack(raw)
        if state not in (DATA, MARKER) or stored_sequence != sequence or version != str(sequence):
            raise S3Error(503, "ServiceUnavailable")
        if metadata is not None:
            modified, size, etag = tuples.unpack(metadata)
        elif state == DATA:
            # Legacy fixtures have no listing metadata or commit timestamp.
            body = tr[self.key("body", blob)].value
            if body is None or sha256(body).hexdigest() != blob:
                raise S3Error(503, "ServiceUnavailable")
            modified, size, etag = None, len(body), content_etag(body)
        else:
            modified, size, etag = None, 0, ""
        entry = {"Key": name, "VersionId": version, "IsLatest": "true" if head == version.encode() else "false"}
        if modified is not None:
            entry["LastModified"] = datetime.fromtimestamp(modified, UTC).isoformat().replace("+00:00", "Z")
        if state == DATA:
            entry.update(Size=str(size), ETag=etag, StorageClass="STANDARD")
        return "Version" if state == DATA else "DeleteMarker", entry

    def list_versions(self, prefix, delimiter, maximum, key_marker, version_marker):
        if maximum == 0:
            return [], False
        tr = self.transaction()
        begin, end = self.key_prefix_bounds("head", prefix)
        if key_marker:
            marker_key = self.key("head", key_marker)
            begin = max(begin, marker_key if version_marker else marker_key + b"\x00")
        entries = []
        while begin < end and len(entries) <= maximum:
            heads = list(tr.get_range(begin, end, limit=min(32, maximum + 1 - len(entries))))
            if not heads:
                break
            for head in heads:
                if head.key < begin:
                    continue
                name = tuples.unpack(head.key)[-1]
                group = listing_group(name, prefix, delimiter)
                if group is not None:
                    begin = self.key_prefix_bounds("head", group)[1]
                    if group > key_marker:
                        entries.append(("CommonPrefixes", {"Prefix": group}))
                else:
                    begin = head.key + b"\x00"
                    span = tuples.range(self.prefix + ("order", name))
                    stop = span.stop
                    if version_marker and name == key_marker:
                        stop = self.key("order", name, int(version_marker))
                    records = tr.get_range(span.start, stop, limit=maximum + 1 - len(entries), reverse=True)
                    entries.extend(self.listing_entries(tr, name, head.value, records))
                if len(entries) > maximum:
                    return entries[:maximum], True
        return entries, False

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

    def prepare_recovery_dependency(self, blob, dependency_id, generation):
        tr = self.transaction()
        dependency = self.key("shared-dependency", blob, dependency_id)
        if tr[dependency].value is not None:
            return None
        for source in SOURCES:
            if tr[self.key("source", source, blob)].value != b"ACTIVE":
                return None
        tr[dependency] = tuples.pack((generation,))
        return tr

    def prepare_recovery_release(self, blob, dependency_id, generation):
        tr = self.transaction()
        dependency = self.key("shared-dependency", blob, dependency_id)
        if tr[dependency].value != tuples.pack((generation,)):
            return None
        del tr[dependency]
        return tr

    def has_reference_prefix(self, tr, prefix):
        span = tuples.range(self.prefix + prefix)
        return bool(list(tr.get_range(span.start, span.stop, limit=1)))

    def has_collection_dependency(self, tr, source, blob):
        return any(self.has_reference_prefix(tr, prefix) for prefix in (
            ("pin", source, blob), ("dependency", source, blob), ("shared-dependency", blob),
        ))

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
        if self.has_reference_prefix(tr, ("ref", source, blob)) or self.has_collection_dependency(tr, source, blob):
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
    def dispatch_signed(self, signer, body):
        self.version_actor = signer
        super().dispatch_signed(signer, body)

    do_DELETE = Handler.serve

    def dispatch_bucket(self, query, body):
        parameters = parse_qs(query, keep_blank_values=True, errors="strict")
        if (self.command != "GET" or parameters.get("versions") != [""] or
                any(len(values) != 1 for values in parameters.values()) or
                set(parameters) - {"versions", "prefix", "delimiter", "max-keys", "key-marker",
                                   "version-id-marker", "encoding-type"}):
            raise S3Error(400, "InvalidArgument")
        params = {name: values[0] for name, values in parameters.items()}
        encoding = params.get("encoding-type")
        prefix, delimiter = params.get("prefix", ""), params.get("delimiter", "")
        key_marker, version_marker = params.get("key-marker", ""), params.get("version-id-marker", "")
        maximum = params.get("max-keys", "1000")
        if (encoding not in (None, "url") or not re.fullmatch(r"[0-9]{1,4}", maximum)
                or int(maximum) > 1000 or any(len(key.encode()) > 1024 for key in (prefix, delimiter, key_marker))
                or ("version-id-marker" in params and
                    (not key_marker or not re.fullmatch(r"[1-9][0-9]{0,19}", version_marker)))):
            raise S3Error(400, "InvalidArgument")
        entries, truncated = self.flow.list_versions(prefix, delimiter, int(maximum), key_marker, version_marker)

        def key_output(value):
            return quote(value, safe="") if encoding else value

        root = ET.Element("ListVersionsResult")
        fields = {"Name": self.bucket_name, "Prefix": key_output(prefix), "KeyMarker": key_output(key_marker),
                  "VersionIdMarker": version_marker, "MaxKeys": maximum,
                  "IsTruncated": "true" if truncated else "false"}
        if delimiter:
            fields["Delimiter"] = key_output(delimiter)
        if encoding:
            fields["EncodingType"] = encoding
        if truncated:
            kind, entry = entries[-1]
            fields["NextKeyMarker"] = key_output(entry["Prefix"] if kind == "CommonPrefixes" else entry["Key"])
            if kind != "CommonPrefixes":
                fields["NextVersionIdMarker"] = entry["VersionId"]
        for field, value in fields.items():
            ET.SubElement(root, field).text = value
        for kind, entry in entries:
            node = ET.SubElement(root, kind)
            for field, value in entry.items():
                ET.SubElement(node, field).text = key_output(value) if field in ("Key", "Prefix") else value
        self.reply(200, ET.tostring(root), {"Content-Type": "application/xml"})

    def dispatch(self, name, query, body):
        flow = self.flow
        params = parse_qs(query, strict_parsing=True)
        if params and (set(params) != {"versionId"} or len(params["versionId"]) != 1):
            raise S3Error(400, "InvalidArgument")
        version = params.get("versionId", [None])[0]
        if self.command == "PUT" and version is None:
            if_match = self.headers.get_all("If-Match", [])
            if_none_match = [value.strip() for value in self.headers.get_all("If-None-Match", [])]
            if if_none_match and if_none_match != ["*"]:
                raise S3Error(400, "InvalidArgument")
            created = flow.put_version(name, body, if_match, bool(if_none_match),
                                       request_id=secrets.token_hex(16), actor=self.version_actor)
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


def exercise_upload_receipts(flow, client):
    name = "upload receipt history"
    key = {"Bucket": BUCKET, "Key": name}
    body = b"one immutable body"
    first = client.put_object(**key, Body=body)
    second = client.put_object(**key, Body=body)
    assert first["ETag"] == second["ETag"]
    assert (first["VersionId"], second["VersionId"]) == ("1", "2")

    def lose_after_commit(tr):
        commit(tr)
        later = flow.prepare_conditional_put(name, b"newer writer", (), False, "known-later")
        commit(later[0])
        raise fdb.FDBError(COMMIT_UNKNOWN)

    with patch.object(flow, "commit_version_put", side_effect=lose_after_commit):
        response = client.put_object(**key, Body=body, IfMatch=second["ETag"])
    assert response["VersionId"] == "3"
    assert client.head_object(**key)["VersionId"] == "4"
    for version in ("1", "2", "3"):
        with closing(client.get_object(**key, VersionId=version)["Body"]) as reader:
            assert reader.read() == body

    unresolved = {"Bucket": BUCKET, "Key": "unconfirmed upload"}
    pending = []

    def lose_before_resolution(tr):
        pending.append(tr)
        raise fdb.FDBError(COMMIT_UNKNOWN)

    with patch.object(flow, "commit_version_put", side_effect=lose_before_resolution):
        expect_error("ServiceUnavailable", lambda: client.put_object(**unresolved, Body=body))
    assert len(pending) == 1
    expect_error("NoSuchKey", lambda: client.get_object(**unresolved))
    commit(pending[0])
    assert client.put_object(**unresolved, Body=body)["VersionId"] == "2"

    pending.clear()
    race = {"Bucket": BUCKET, "Key": "replacement before late commit"}
    with patch.object(flow, "commit_version_put", side_effect=lose_before_resolution):
        expect_error("ServiceUnavailable", lambda: client.put_object(**race, Body=body))
    assert len(pending) == 1
    assert client.put_object(**race, Body=b"winner")["VersionId"] == "1"
    expect_conflict(pending[0])
    assert client.head_object(**race)["ETag"] == content_etag(b"winner")

    name, operation = "same internal upload", "one-internal-id"
    first, version = flow.prepare_conditional_put(name, body, (), True, operation)
    overlap, _ = flow.prepare_conditional_put(name, body, (), True, operation)
    commit(first)
    expect_conflict(overlap)
    assert flow.put_version(name, body, (), True, request_id=operation, actor="fixture") == version
    assert flow.database[flow.key("seq", name)] == tuples.pack((1,))
    for changed in ((name, b"other", (), True, "fixture"),
                    ("another key", body, (), True, "fixture"),
                    (name, body, (), False, "fixture"),
                    (name, body, (), True, "another actor")):
        changed_name, changed_body, conditions, create_only, actor = changed
        try:
            flow.put_version(changed_name, changed_body, conditions, create_only, request_id=operation, actor=actor)
        except S3Error as error:
            assert (error.status, error.code) == (409, "OperationAborted")
        else:
            raise AssertionError("changed request reused the upload receipt")
    for record in ("upload-archive-event", "upload_commit"):
        path = flow.key(record, operation)
        value = bytes(flow.database[path])
        del flow.database[path]
        try:
            flow.put_version(name, body, (), True, request_id=operation, actor="fixture")
        except S3Error as error:
            assert (error.status, error.code) == (503, "ServiceUnavailable")
        else:
            raise AssertionError("partial authority yielded a successful receipt")
        assert flow.database[path] is None and flow.database[flow.key("seq", name)] == tuples.pack((1,))
        flow.database[path] = value
    internal_key = {"Bucket": BUCKET, "Key": name, "VersionId": version}
    client.delete_object(**internal_key)
    assert flow.put_version(name, body, (), True, request_id=operation, actor="fixture") == version
    expect_error("NoSuchVersion", lambda: client.get_object(**internal_key))
    assert flow.database[flow.key("head", name)] is None
    print("CV-014 signed versioned PUT: new S3 requests created distinct versions; an unknown commit "
          "returned its original receipt only when verified, without moving the current head", flush=True)


def exercise_version_listing(flow, client):
    key = {"Bucket": BUCKET, "Key": "listing/a"}
    name = key["Key"]
    ordinary = [client.put_object(**key, Body=bytes([i])) for i in range(1, 11)]
    marker = client.delete_object(**key)["VersionId"]
    assert marker == "11"
    client.put_object(Bucket=BUCKET, Key="listing/b/nested", Body=b"group")
    tail = "listing/目 %"
    cold = b"list from authoritative metadata without payload"
    tail_version = client.put_object(Bucket=BUCKET, Key=tail, Body=cold)["VersionId"]
    del flow.database[flow.key("body", sha256(cold).hexdigest())]
    last = "listing/龜 next"
    client.put_object(Bucket=BUCKET, Key=last, Body=b"last")

    query = {"Bucket": BUCKET, "Prefix": "listing/", "Delimiter": "/"}
    first = client.list_object_versions(**query, MaxKeys=2)
    assert first["IsTruncated"] and first["NextKeyMarker"] == name and first["NextVersionIdMarker"] == "10"
    assert [(m["VersionId"], m["IsLatest"]) for m in first["DeleteMarkers"]] == [(marker, True)]
    assert [(v["VersionId"], v["IsLatest"], v["Size"], v["ETag"]) for v in first["Versions"]] == [
        ("10", False, 1, ordinary[-1]["ETag"])]
    assert first["DeleteMarkers"][0]["LastModified"].tzinfo is not None
    client.delete_object(**key, VersionId="10")
    assert client.put_object(**key, Body=b"new current")["VersionId"] == "12"
    second = client.list_object_versions(**query, KeyMarker=name, VersionIdMarker="10", MaxKeys=10)
    assert [v["VersionId"] for v in second["Versions"]] == ["9", "8", "7", "6", "5", "4", "3", "2", "1"]
    assert not any(v["IsLatest"] for v in second["Versions"])
    assert second["CommonPrefixes"] == [{"Prefix": "listing/b/"}]
    assert second["NextKeyMarker"] == "listing/b/" and "NextVersionIdMarker" not in second
    third = client.list_object_versions(**query, KeyMarker=second["NextKeyMarker"], MaxKeys=1)
    assert third["IsTruncated"] and third["NextKeyMarker"] == tail
    assert [(v["Key"], v["VersionId"], v["Size"], v["IsLatest"]) for v in third["Versions"]] == [
        (tail, tail_version, len(cold), True)]
    final = client.list_object_versions(**query, KeyMarker=third["NextKeyMarker"],
                                        VersionIdMarker=third["NextVersionIdMarker"], MaxKeys=1)
    assert not final["IsTruncated"] and final["Versions"][0]["Key"] == last

    # An old fixture record can still list verified payload metadata.
    del flow.database[flow.key("version-listing", name, "1")]
    legacy = client.list_object_versions(**query, KeyMarker=name, VersionIdMarker="2", MaxKeys=1)
    assert legacy["Versions"][0]["VersionId"] == "1" and legacy["Versions"][0]["ETag"] == ordinary[0]["ETag"]
    assert "LastModified" not in legacy["Versions"][0]
    pages = list(client.get_paginator("list_object_versions").paginate(**query, PaginationConfig={"PageSize": 2}))
    assert [v["VersionId"] for page in pages for v in page.get("Versions", []) if v["Key"] == name] == [
        "12", "9", "8", "7", "6", "5", "4", "3", "2", "1"]
    assert sum(len(page.get("DeleteMarkers", [])) for page in pages) == 1
    assert [v["Key"] for page in pages for v in page.get("Versions", []) if v["Key"] != name] == [tail, last]

    group_inside = client.list_object_versions(**query, KeyMarker="listing/b/n", MaxKeys=1)
    assert group_inside["Versions"][0]["Key"] == tail and "CommonPrefixes" not in group_inside
    empty = client.list_object_versions(**query, MaxKeys=0)
    assert not empty["IsTruncated"] and "Versions" not in empty and "DeleteMarkers" not in empty
    expect_error("InvalidArgument", lambda: client.list_object_versions(**query, VersionIdMarker=marker))
    expect_error("InvalidArgument", lambda: client.list_object_versions(**query, KeyMarker=name, VersionIdMarker="01"))
    print("ListObjectVersions: signed pagination, retired and advanced markers, grouped UTF-8 keys, "
          "stable numeric order, legacy metadata and payload-independent listing passed", flush=True)


def exercise_full_list_page(flow, client):
    prefix = "listing-scale/"
    expected = []
    for key_index in range(36):
        name = f"{prefix}key-{key_index:02}"
        tr = flow.transaction()
        for sequence in range(1, 30):
            marker = sequence % 9 == 0
            version = flow.add_entry(tr, name, None if marker else f"{sequence}".encode())
            assert version == str(sequence)
            expected.append((name, sequence, marker))
        commit(tr)
    flow.add(prefix + "directory/child", b"grouped")
    expected.sort(key=lambda row: (row[0], -row[1]))

    query = {"Bucket": BUCKET, "Prefix": prefix, "Delimiter": "/"}
    started = time.perf_counter()
    first = client.list_object_versions(**query)
    next_started = time.perf_counter()
    assert first["MaxKeys"] == 1000 and first["IsTruncated"]
    boundary = expected[998]
    assert (first["NextKeyMarker"], first["NextVersionIdMarker"]) == (boundary[0], str(boundary[1]))
    second = client.list_object_versions(**query, KeyMarker=first["NextKeyMarker"],
                                         VersionIdMarker=first["NextVersionIdMarker"])
    finished = time.perf_counter()
    assert not second["IsTruncated"] and "CommonPrefixes" not in second
    assert first["CommonPrefixes"] == [{"Prefix": prefix + "directory/"}]
    for page, expected_rows in ((first, expected[:999]), (second, expected[999:])):
        observed = [(entry["Key"], int(entry["VersionId"]), kind == "DeleteMarkers")
                    for kind in ("Versions", "DeleteMarkers") for entry in page.get(kind, ())]
        assert sorted(observed, key=lambda row: (row[0], -row[1])) == expected_rows
    print(json.dumps({
        "case": "list-object-versions-full-page", "populated_keys": 36, "version_rows": len(expected),
        "delete_markers": sum(row[2] for row in expected), "groups": 1, "page_entries": [1000, 45],
        "first_page_ms": round((next_started - started) * 1000, 2),
        "second_page_ms": round((finished - next_started) * 1000, 2),
    }, sort_keys=True), flush=True)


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
        exercise_upload_receipts(flow, client)
        exercise_version_listing(flow, client)
        exercise_full_list_page(flow, client)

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
