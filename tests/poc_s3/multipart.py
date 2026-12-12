"""Signed ListObjectsV2 and bounded multipart PUT on an isolated FDB test bucket."""

import argparse
import base64
from contextlib import closing
from hashlib import md5
import hashlib
import json
import os
from pathlib import Path
import secrets
import sys
import tempfile
import time
from unittest.mock import patch
from urllib.parse import parse_qs, quote
from xml.etree import ElementTree as ET

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import CONFLICT, local_cluster
from tests.poc_s3.acceptance import expect_error, sdk
from tests.poc_s3.s3_flow import (BUCKET, MAX_DATA, Flow, Handler, S3Error, encoded, gateway, matches_etag,
                                  save_exclusive, sha256, sync_directory, verified_stream)

MIN_PART = 5 * 1024 * 1024
MAX_PARTS = 16
PART_DB_ATTEMPTS = 4
RETRYABLE_PART_ERRORS = {1007, 1020, 1021, 1031}
COMPLETE_RECEIPT_V2 = 2


def etag(data):
    return md5(data, usedforsecurity=False).hexdigest()


class Multipart(Flow):
    def __init__(self, db, work, *, object_limit=MAX_DATA, part_limit=MAX_PARTS):
        super().__init__(db, work, "s3-multipart", "mock")
        self.object_limit = object_limit
        self.part_limit = part_limit
        self.parts = work / "parts"
        self.parts.mkdir(exist_ok=True)

    def create(self, name):
        upload = secrets.token_hex(16)
        self.database[self.key("upload", name, upload)] = b"OPEN"
        return upload

    def open_upload(self, tr, name, upload):
        key = self.key("upload", name, upload)
        if tr[key].value != b"OPEN":
            raise S3Error(404, "NoSuchUpload")
        return key

    def store_part(self, name, upload, number, data):
        if not 1 <= number <= self.part_limit:
            raise S3Error(400, "InvalidArgument")
        digest, strong = etag(data), sha256(data)
        size = len(data)
        part = self.key("part", upload, number)
        total_key = self.key("part-bytes", upload)
        previous = self.read_part_snapshot(name, upload, part, total_key, size)
        candidate = None
        if previous:
            prior_id, prior_size, prior_etag, prior_digest = tuples.unpack(previous)
            if (prior_size, prior_etag, prior_digest) == (size, digest, strong):
                self.checked_bytes(self.parts / prior_id, {"size": prior_size, "sha256": prior_digest})
                candidate = previous
        if candidate is None:
            file_id = secrets.token_hex(16)
            save_exclusive(self.parts / file_id, data, durable=True)
            candidate = tuples.pack((file_id, size, digest, strong))

        # Recheck the original upload and part after the file I/O on every attempt.
        for attempt in range(PART_DB_ATTEMPTS):
            try:
                self.commit_part(name, upload, part, total_key, previous, candidate, size)
                return digest
            except fdb.FDBError as error:
                if error.code not in RETRYABLE_PART_ERRORS or attempt == PART_DB_ATTEMPTS - 1:
                    raise
                print(f"Retrying multipart part commit after FDB {error.code}", file=sys.stderr)

    def read_part_snapshot(self, name, upload, part, total_key, size):
        for attempt in range(PART_DB_ATTEMPTS):
            try:
                tr = self.transaction()
                self.open_upload(tr, name, upload)
                previous = tr[part].value
                self.updated_part_total(tr, total_key, previous, size)
                return previous
            except fdb.FDBError as error:
                if error.code not in RETRYABLE_PART_ERRORS or attempt == PART_DB_ATTEMPTS - 1:
                    raise
                print(f"Retrying multipart part snapshot after FDB {error.code}", file=sys.stderr)

    def commit_part(self, name, upload, part, total_key, previous, candidate, size):
        tr = self.transaction()
        self.open_upload(tr, name, upload)
        current = tr[part].value
        if current == candidate:
            # A previous commit had an unknown outcome. Its exact file is
            # already recorded and accounted for in the same transaction.
            return
        if current != previous:
            raise S3Error(409, "OperationAborted")
        total = self.updated_part_total(tr, total_key, previous, size)
        tr[part] = candidate
        tr[total_key] = tuples.pack((total,))
        tr.commit().wait()

    def updated_part_total(self, tr, total_key, previous, size):
        total, = tuples.unpack(tr[total_key].value or tuples.pack((0,)))
        if previous:
            total -= tuples.unpack(previous)[1]
        total += size
        if total > self.object_limit:
            raise S3Error(400, "EntityTooLarge")
        return total

    def complete_target(self, tr, name, if_match, create_only):
        current = tr[self.key("object", name)].value
        if if_match:
            if current is None:
                raise S3Error(404, "NoSuchKey")
            if not matches_etag(if_match, '"' + json.loads(current)["etag"] + '"'):
                raise S3Error(412, "PreconditionFailed")
        if create_only and current is not None:
            raise S3Error(412, "PreconditionFailed")
        if not (if_match or create_only) and current is not None:
            raise S3Error(409, "OperationAborted")
        return current

    def complete(self, name, upload, selected, before_commit=lambda: None, after_commit=lambda: None,
                 *, if_match=(), create_only=False):
        if not selected or len(selected) > self.part_limit:
            raise S3Error(400, "InvalidPart")
        order = [number for number, _ in selected]
        if any(left >= right for left, right in zip(order, order[1:])):
            raise S3Error(400, "InvalidPartOrder")
        conditional = bool(if_match or create_only)
        identity = (selected, if_match, create_only) if conditional else selected
        fingerprint = sha256(encoded(identity))
        snapshot = self.transaction()
        previous = self.completed_etag(snapshot, name, upload, fingerprint)
        if previous is not None:
            return previous
        self.open_upload(snapshot, name, upload)
        observed_head = self.complete_target(snapshot, name, if_match, create_only)

        records = []
        piece_digests = bytearray()
        size = 0
        for index, (number, supplied) in enumerate(selected):
            key = self.key("part", upload, number)
            raw = snapshot[key].value
            if raw is None:
                raise S3Error(400, "InvalidPart")
            file_id, length, actual, checksum = tuples.unpack(raw)
            if supplied != actual:
                raise S3Error(400, "InvalidPart")
            if index != len(selected) - 1 and length < MIN_PART:
                raise S3Error(400, "EntityTooSmall")
            records.append((key, raw, file_id, length, checksum))
            size += length
            piece_digests.extend(bytes.fromhex(actual))

        digest = f"{etag(piece_digests)}-{len(selected)}"
        staging = self.work / "staging"
        with tempfile.TemporaryDirectory(prefix=".multipart-", dir=staging) as scratch:
            temporary = Path(scratch) / "payload"
            combined = hashlib.sha256()
            with temporary.open("xb") as target:
                for _, _, file_id, length, checksum in records:
                    with (self.parts / file_id).open("rb") as source:
                        verified_stream(source, {"size": length, "sha256": checksum}, target, combined)
                target.flush()
                os.fsync(target.fileno())
            checksum = combined.hexdigest()
            object_id = sha256(encoded((upload, fingerprint, checksum)))
            obj = self.metadata_for_digest(object_id, size, checksum, digest)
            path = staging / object_id
            try:
                os.link(temporary, path)
            except FileExistsError:
                with path.open("rb") as existing:
                    verified_stream(existing, obj)
                    os.fsync(existing.fileno())
            sync_directory(staging)

        # File assembly may outlive an FDB transaction. Compare each selected
        # immutable part and the session again in a fresh publish transaction.
        tr = self.transaction()
        previous = self.completed_etag(tr, name, upload, fingerprint)
        if previous is not None:
            return previous
        session = self.open_upload(tr, name, upload)
        if self.complete_target(tr, name, if_match, create_only) != observed_head:
            raise S3Error(409, "ConditionalRequestConflict")
        if any(tr[key].value != raw for key, raw, *_ in records):
            raise S3Error(409, "OperationAborted")
        completion = self.key("complete-receipt", upload)
        tr[self.key("object", name)] = encoded(obj)
        tr[self.key("archive", object_id)] = encoded({"state": "PENDING"})
        tr[self.key("multipart-published", object_id)] = tuples.pack((name, upload, digest))
        tr[session] = b"COMPLETED"
        tr[completion] = tuples.pack((fingerprint, digest, object_id, COMPLETE_RECEIPT_V2))
        self.close_part_budget(tr, upload)
        before_commit()
        try:
            tr.commit().wait()
        except fdb.FDBError as error:
            if conditional and error.code == CONFLICT:
                raise S3Error(409, "ConditionalRequestConflict") from error
            raise
        after_commit()
        return digest

    def completed_etag(self, tr, name, upload, fingerprint):
        if tr[self.key("upload", name, upload)].value != b"COMPLETED":
            return None
        confirmed = tr[self.key("complete-receipt", upload)].value
        if confirmed is None:
            raise S3Error(503, "ServiceUnavailable")
        try:
            previous, digest, object_id, *layout = tuples.unpack(confirmed)
        except (IndexError, ValueError) as error:
            raise S3Error(503, "ServiceUnavailable") from error
        if previous != fingerprint:
            raise S3Error(409, "OperationAborted")
        if tr[self.key("archive", object_id)].value is None:
            raise S3Error(503, "ServiceUnavailable")
        if not layout:
            # A receipt from the older test layout can only be reconciled
            # while its original object is still the current head.
            current = tr[self.key("object", name)].value
            metadata = json.loads(current) if current is not None else {}
            if (metadata.get("id"), metadata.get("etag")) != (object_id, digest):
                raise S3Error(503, "ServiceUnavailable")
        elif (layout != [COMPLETE_RECEIPT_V2] or
              tr[self.key("multipart-published", object_id)].value != tuples.pack((name, upload, digest))):
            raise S3Error(503, "ServiceUnavailable")
        return digest

    def close_part_budget(self, tr, upload):
        active = self.key("part-bytes", upload)
        # Closing the logical upload must not claim that its part files have
        # been physically released. Keep the original debit for reconciliation.
        tr[self.key("retained-part-bytes", upload)] = tr[active].value or tuples.pack((0,))
        del tr[active]

    def abort(self, name, upload):
        tr = self.transaction()
        tr[self.open_upload(tr, name, upload)] = b"ABORTED"
        self.close_part_budget(tr, upload)
        tr.commit().wait()

    @staticmethod
    def list_group(name, prefix, delimiter):
        if delimiter:
            leading, separator, _ = name[len(prefix):].partition(delimiter)
            if separator:
                return prefix + leading + separator
        return None

    def list_bounds(self, prefix):
        lower = self.key("object", prefix)[:-1]
        significant = lower.rstrip(b"\xff")
        upper = significant[:-1] + bytes((significant[-1] + 1,))
        return lower, upper

    def list_cursor(self, prefix, delimiter, token):
        if token is None:
            return self.list_bounds(prefix)[0]
        try:
            raw = base64.b64decode(token, altchars=b"-_", validate=True)
            previous = tuples.unpack(raw)
            scope = self.prefix + ("list-v2", prefix, delimiter)
            if previous[:-2] == scope:
                name, kind = previous[-2:]
            elif not delimiter and previous[:-1] == self.prefix + ("object",):
                # The earlier flat-only probe used the last physical object key.
                name, kind = previous[-1], "object"
            else:
                raise ValueError
            if not isinstance(name, str) or not name or not name.startswith(prefix):
                raise ValueError
            group = self.list_group(name, prefix, delimiter)
            if kind == "prefix" and group == name:
                return self.list_bounds(name)[1]
            if kind == "object" and group is None:
                return self.key("object", name) + b"\x00"
            raise ValueError
        except (TypeError, ValueError, IndexError) as error:
            raise S3Error(400, "InvalidArgument") from error

    def list_page(self, prefix, max_keys, token, delimiter=""):
        begin = self.list_cursor(prefix, delimiter, token)
        _, end = self.list_bounds(prefix)
        # A single read version covers this page. Jump to each rolled-up
        # group's upper bound instead of walking all of its child keys.
        tr = self.transaction()
        entries = []
        while begin < end and len(entries) <= max_keys:
            remaining = max_keys + 1 - len(entries)
            rows = list(tr.get_range(begin, end, limit=min(32, remaining) if delimiter else remaining))
            if not rows:
                break
            for row in rows:
                if row.key < begin:
                    continue
                name = tuples.unpack(row.key)[-1]
                group = self.list_group(name, prefix, delimiter)
                if group is None:
                    entries.append((name, json.loads(row.value)))
                    begin = row.key + b"\x00"
                else:
                    entries.append((group, None))
                    begin = self.list_bounds(group)[1]
        if len(entries) <= max_keys:
            return entries, None
        entries.pop()
        name, metadata = entries[-1]
        kind = "prefix" if metadata is None else "object"
        raw = self.key("list-v2", prefix, delimiter, name, kind)
        return entries, base64.urlsafe_b64encode(raw).decode()


class MultipartHandler(Handler):
    do_DELETE = Handler.serve

    def xml(self, root):
        self.reply(200, ET.tostring(root), {"Content-Type": "application/xml"})

    def dispatch_bucket(self, query, body):
        params = self.params(query)
        if self.command != "GET" or params.get("list-type") != "2" or set(params) - {
            "list-type", "prefix", "delimiter", "max-keys", "continuation-token", "encoding-type",
        }:
            raise S3Error(400, "InvalidArgument")
        encoding = params.get("encoding-type")
        if encoding not in (None, "url"):
            raise S3Error(400, "InvalidArgument")
        limit = int(params.get("max-keys", "1000"))
        if not 1 <= limit <= 1000:
            raise S3Error(400, "InvalidArgument")
        prefix, delimiter = params.get("prefix", ""), params.get("delimiter", "")
        rows, token = self.server.flow.list_page(prefix, limit, params.get("continuation-token"), delimiter)

        def key_output(value):
            return quote(value, safe="") if encoding else value

        root = ET.Element("ListBucketResult")
        ET.SubElement(root, "Name").text = BUCKET
        ET.SubElement(root, "Prefix").text = key_output(prefix)
        if delimiter:
            ET.SubElement(root, "Delimiter").text = key_output(delimiter)
        if encoding:
            ET.SubElement(root, "EncodingType").text = encoding
        ET.SubElement(root, "KeyCount").text = str(len(rows))
        ET.SubElement(root, "IsTruncated").text = "true" if token else "false"
        if token:
            ET.SubElement(root, "NextContinuationToken").text = token
        for name, obj in rows:
            if obj is None:
                grouped = ET.SubElement(root, "CommonPrefixes")
                ET.SubElement(grouped, "Prefix").text = key_output(name)
                continue
            node = ET.SubElement(root, "Contents")
            ET.SubElement(node, "Key").text = key_output(name)
            ET.SubElement(node, "ETag").text = '"' + obj["etag"] + '"'
            ET.SubElement(node, "Size").text = str(obj["size"])
        self.xml(root)

    @staticmethod
    def params(query):
        args = parse_qs(query, keep_blank_values=True, strict_parsing=True)
        if any(len(values) != 1 for values in args.values()):
            raise S3Error(400, "InvalidArgument")
        return {name: values[0] for name, values in args.items()}

    def dispatch(self, name, query, body):
        if query in ("restore", "restore="):
            return super().dispatch(name, query, body)
        if query in ("uploads", "uploads=") and self.command == "POST":
            upload = self.server.flow.create(name)
            root = ET.Element("InitiateMultipartUploadResult")
            ET.SubElement(root, "Bucket").text = BUCKET
            ET.SubElement(root, "Key").text = name
            ET.SubElement(root, "UploadId").text = upload
            self.xml(root)
            return
        params = self.params(query) if query else {}
        if "uploadId" not in params:
            return super().dispatch(name, query, body)
        upload = params["uploadId"]
        flow = self.server.flow
        if set(params) == {"uploadId", "partNumber"} and self.command == "PUT":
            digest = flow.store_part(name, upload, int(params["partNumber"]), body)
            self.reply(200, headers={"ETag": '"' + digest + '"'})
        elif set(params) == {"uploadId"} and self.command == "DELETE":
            flow.abort(name, upload)
            self.reply(204)
        elif set(params) == {"uploadId"} and self.command == "POST":
            if b"<!" in body:
                raise S3Error(400, "MalformedXML")
            root = ET.fromstring(body)
            if root.tag.split("}")[-1] != "CompleteMultipartUpload":
                raise S3Error(400, "MalformedXML")
            selected = [(int(part.findtext("{*}PartNumber", "")), part.findtext("{*}ETag", "").strip('"'))
                        for part in root.findall("{*}Part")]
            if_match = tuple(value.strip() for value in self.headers.get_all("If-Match", []))
            if_none_match = [value.strip() for value in self.headers.get_all("If-None-Match", [])]
            if if_none_match and if_none_match != ["*"]:
                raise S3Error(400, "InvalidArgument")
            digest = flow.complete(name, upload, selected, if_match=if_match, create_only=bool(if_none_match))
            response = ET.Element("CompleteMultipartUploadResult")
            ET.SubElement(response, "Bucket").text = BUCKET
            ET.SubElement(response, "Key").text = name
            ET.SubElement(response, "ETag").text = '"' + digest + '"'
            self.xml(response)
        else:
            raise S3Error(405, "MethodNotAllowed")


def exercise_conditional_completion(flow, client):
    obj = {"Bucket": BUCKET, "Key": "conditional-multipart"}

    def upload_part(request, data):
        upload = client.create_multipart_upload(**request)["UploadId"]
        part = client.upload_part(**request, UploadId=upload, PartNumber=1, Body=data)["ETag"]
        return {**request, "UploadId": upload,
                "MultipartUpload": {"Parts": [{"PartNumber": 1, "ETag": part}]}}

    first = upload_part(obj, b"original")
    expect_error("NoSuchKey", lambda: client.complete_multipart_upload(**first, IfMatch='"missing"'))
    tag = client.complete_multipart_upload(**first, IfNoneMatch="*")["ETag"]
    assert client.complete_multipart_upload(**first, IfNoneMatch="*")["ETag"] == tag
    expect_error("OperationAborted", lambda: client.complete_multipart_upload(**first))
    _, _, object_id, _ = tuples.unpack(flow.database[flow.key("complete-receipt", first["UploadId"])])
    witness = flow.key("multipart-published", object_id)
    original = flow.database[witness]
    del flow.database[witness]
    expect_error("ServiceUnavailable", lambda: client.complete_multipart_upload(**first, IfNoneMatch="*"))
    flow.database[witness] = original

    second = upload_part(obj, b"replacement")
    expect_error("PreconditionFailed", lambda: client.complete_multipart_upload(**second, IfNoneMatch="*"))
    expect_error("PreconditionFailed", lambda: client.complete_multipart_upload(**second, IfMatch='"stale"'))
    assert flow.database[flow.key("complete-receipt", second["UploadId"])] is None
    fresh = client.complete_multipart_upload(**second, IfMatch=tag)["ETag"]
    assert fresh != tag and client.head_object(**obj)["ETag"] == fresh
    assert client.complete_multipart_upload(**first, IfNoneMatch="*")["ETag"] == tag
    with closing(client.get_object(**obj)["Body"]) as body:
        assert body.read() == b"replacement"

    other = {**obj, "Key": "conditional-multipart-race"}
    competing = upload_part(other, b"losing multipart")
    complete = flow.complete

    def publish_competing_head(*args, **kwargs):
        return complete(*args, before_commit=lambda: flow.put(other["Key"], b"winner"), **kwargs)

    with patch.object(flow, "complete", side_effect=publish_competing_head):
        expect_error("ConditionalRequestConflict",
                     lambda: client.complete_multipart_upload(**competing, IfNoneMatch="*"))
    assert flow.database[flow.key("upload", other["Key"], competing["UploadId"])] == b"OPEN"
    assert flow.database[flow.key("complete-receipt", competing["UploadId"])] is None
    assert flow.database[flow.key("part-bytes", competing["UploadId"])] == tuples.pack((len(b"losing multipart"),))
    with closing(client.get_object(**other)["Body"]) as body:
        assert body.read() == b"winner"
    print("AT-013 signed conditional completion: 404, 412 and 409, guarded overwrite, "
          "and exact prior receipt replay after replacement", flush=True)


def exercise_part_replay_races(flow, client):
    original = b"same part replay"
    checked = flow.checked_bytes
    for action, expected in (("abort", "NoSuchUpload"), ("replace", "OperationAborted")):
        name = f"multipart-replay-{action}"
        upload = flow.create(name)
        flow.store_part(name, upload, 1, original)

        def race_after_verification(*args):
            payload = checked(*args)
            if action == "abort":
                flow.abort(name, upload)
            else:
                flow.store_part(name, upload, 1, b"replacement part")
            return payload

        with patch.object(flow, "checked_bytes", side_effect=race_after_verification):
            expect_error(expected, lambda: client.upload_part(Bucket=BUCKET, Key=name, UploadId=upload,
                                                               PartNumber=1, Body=original))
        part = tuples.unpack(flow.database[flow.key("part", upload, 1)])
        expected_bytes = original if action == "abort" else b"replacement part"
        assert (flow.parts / part[0]).read_bytes() == expected_bytes
    print("AT-013 signed part replay: intervening abort and replacement rejected", flush=True)


def exercise_grouped_listing(flow, client):
    owner = {"Bucket": BUCKET}
    prefix = "grouped/"
    for name in (prefix, prefix + "a/", prefix + "a1", prefix + "b/leaf", prefix + "目录/leaf"):
        client.put_object(**owner, Key=name, Body=b"x")
    for index in range(70):
        flow.put(f"{prefix}a/{index:03}", b"x")

    query = {**owner, "Prefix": prefix, "Delimiter": "/", "MaxKeys": 2}
    first = client.list_objects_v2(**query)
    assert first["KeyCount"] == 2 and first["IsTruncated"]
    assert [item["Key"] for item in first["Contents"]] == [prefix]
    assert first["CommonPrefixes"] == [{"Prefix": prefix + "a/"}]
    token = first["NextContinuationToken"]
    expect_error("InvalidArgument", lambda: client.list_objects_v2(**{**query, "Delimiter": ":"},
                                                                   ContinuationToken=token))
    expect_error("InvalidArgument", lambda: client.list_objects_v2(**{**query, "Prefix": prefix + "a/"},
                                                                   ContinuationToken=token))

    # A child inserted after the cursor's group stays under that group.
    # An independently ordered key after it is visible on the next page.
    client.put_object(**owner, Key=prefix + "a/new", Body=b"late child")
    client.put_object(**owner, Key=prefix + "a0", Body=b"late peer")
    second = client.list_objects_v2(**query, ContinuationToken=token)
    assert second["KeyCount"] == 2 and second["IsTruncated"]
    assert [item["Key"] for item in second["Contents"]] == [prefix + "a0", prefix + "a1"]
    assert not second.get("CommonPrefixes")
    last = client.list_objects_v2(**query, ContinuationToken=second["NextContinuationToken"])
    assert last["KeyCount"] == 2 and not last["IsTruncated"]
    assert not last.get("Contents")
    assert last["CommonPrefixes"] == [{"Prefix": prefix + "b/"}, {"Prefix": prefix + "目录/"}]

    explicit = client.list_objects_v2(**owner, Prefix=prefix + "目", Delimiter="/", EncodingType="url")
    assert explicit["Delimiter"] == "%2F"
    assert explicit["CommonPrefixes"] == [{"Prefix": quote(prefix + "目录/", safe="")}]
    flow.put(prefix + "multi::first::tail", b"x")
    multichar = client.list_objects_v2(**owner, Prefix=prefix + "multi", Delimiter="::")
    assert multichar["CommonPrefixes"] == [{"Prefix": prefix + "multi::"}]

    old_token = base64.urlsafe_b64encode(flow.key("object", prefix + "a0")).decode()
    legacy = client.list_objects_v2(**owner, Prefix=prefix, MaxKeys=1, ContinuationToken=old_token)
    assert [item["Key"] for item in legacy["Contents"]] == [prefix + "a1"]
    print("CV-014 signed LIST: ordered delimiter pages, skipped children, scoped cursors, "
          "UTF-8 encoding, and legacy flat resume verified", flush=True)


def exercise(db, root):
    flow = Multipart(db, root)
    auth = ("multipart-poc", secrets.token_hex(32))
    request = {"Bucket": BUCKET, "Key": "test/multipart"}
    front, back = b"a" * MIN_PART, b"tail"
    with gateway(flow, auth, MultipartHandler) as endpoint, closing(sdk(endpoint, auth)) as s3:
        s3.put_object(Bucket=BUCKET, Key="test/prior", Body=b"prior")
        upload = s3.create_multipart_upload(**request)["UploadId"]
        parts = []
        for number, data in enumerate((front, back), 1):
            result = s3.upload_part(**request, UploadId=upload, PartNumber=number, Body=data)
            parts.append({"PartNumber": number, "ETag": result["ETag"]})
        expect_error("NoSuchKey", lambda: s3.get_object(**request))
        assert s3.list_objects_v2(Bucket=BUCKET, Prefix="test/")["KeyCount"] == 1
        expect_error("InvalidPartOrder", lambda: s3.complete_multipart_upload(
            **request, UploadId=upload, MultipartUpload={"Parts": parts[::-1]}))
        expect_error("InvalidPart", lambda: s3.complete_multipart_upload(
            **request, UploadId=upload, MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": '"invalid"'}]}))

        def crash():
            raise InterruptedError("before authoritative completion")

        selected = [(1, etag(front)), (2, etag(back))]
        try:
            flow.complete(request["Key"], upload, selected, before_commit=crash)
        except InterruptedError:
            pass
        else:
            raise AssertionError("completion fault was not reached")
        expect_error("NoSuchKey", lambda: s3.get_object(**request))
        assert s3.list_objects_v2(Bucket=BUCKET, Prefix="test/")["KeyCount"] == 1
        try:
            flow.complete(request["Key"], upload, selected, after_commit=crash)
        except InterruptedError:
            pass
        else:
            raise AssertionError("lost completion response was not injected")
        expected_tag = s3.head_object(**request)["ETag"]
        complete = s3.complete_multipart_upload(**request, UploadId=upload, MultipartUpload={"Parts": parts})
        assert complete["ETag"] == expected_tag
        expect_error("NoSuchUpload", lambda: s3.abort_multipart_upload(**request, UploadId=upload))
        expect_error("OperationAborted", lambda: s3.complete_multipart_upload(
            **request, UploadId=upload, MultipartUpload={"Parts": parts[:1]}))
        with s3.get_object(**request)["Body"] as stream:
            assert stream.read() == front + back
        page = s3.list_objects_v2(Bucket=BUCKET, Prefix="test/", MaxKeys=1)
        assert page["IsTruncated"] and [item["Key"] for item in page["Contents"]] == ["test/multipart"]
        final = s3.list_objects_v2(Bucket=BUCKET, Prefix="test/", MaxKeys=1,
                                   ContinuationToken=page["NextContinuationToken"])
        assert not final["IsTruncated"] and [item["Key"] for item in final["Contents"]] == ["test/prior"]
        expect_error("InvalidArgument", lambda: s3.list_objects_v2(
            Bucket=BUCKET, Prefix="other/", ContinuationToken=page["NextContinuationToken"]))

        other = {"Bucket": BUCKET, "Key": "test/aborted"}
        unfinished = s3.create_multipart_upload(**other)["UploadId"]
        small = [s3.upload_part(**other, UploadId=unfinished, PartNumber=i, Body=b"small")["ETag"]
                 for i in (1, 2)]
        expect_error("EntityTooSmall", lambda: s3.complete_multipart_upload(
            **other, UploadId=unfinished, MultipartUpload={"Parts": [
                {"PartNumber": i, "ETag": tag} for i, tag in enumerate(small, 1)]}))
        s3.abort_multipart_upload(**other, UploadId=unfinished)
        expect_error("NoSuchUpload", lambda: s3.upload_part(**other, UploadId=unfinished, PartNumber=1, Body=b"late"))
        expect_error("NoSuchKey", lambda: s3.get_object(**other))
        competing = s3.create_multipart_upload(**other)["UploadId"]
        s3.upload_part(**other, UploadId=competing, PartNumber=1, Body=b"last")
        try:
            flow.complete(other["Key"], competing, [(1, etag(b"last"))],
                          before_commit=lambda: flow.abort(other["Key"], competing))
        except fdb.FDBError as error:
            assert error.code == 1020
        else:
            raise AssertionError("racing abort must conflict")
        expect_error("NoSuchKey", lambda: s3.get_object(**other))

        oversized = s3.create_multipart_upload(**other)["UploadId"]
        s3.upload_part(**other, UploadId=oversized, PartNumber=1, Body=bytes(MAX_DATA))
        expect_error("EntityTooLarge", lambda: s3.upload_part(
            **other, UploadId=oversized, PartNumber=2, Body=b"over limit"))
        s3.abort_multipart_upload(**other, UploadId=oversized)
        slow = {"Bucket": BUCKET, "Key": "test/slow-part-durability"}
        slow_upload = s3.create_multipart_upload(**slow)["UploadId"]
        save_part = save_exclusive

        def slow_save(*args, **kwargs):
            # The old transaction would time out while the part is made durable.
            time.sleep(4.2)
            save_part(*args, **kwargs)

        with patch(__name__ + ".save_exclusive", side_effect=slow_save):
            part_response = s3.upload_part(**slow, UploadId=slow_upload, PartNumber=1, Body=b"slow")
        assert part_response["ETag"] == '"' + etag(b"slow") + '"'
        s3.abort_multipart_upload(**slow, UploadId=slow_upload)

        recovering = {"Bucket": BUCKET, "Key": "test/part-durable-retry"}
        recover_upload = s3.create_multipart_upload(**recovering)["UploadId"]
        submit = flow.commit_part
        injected = [1007, 1021]

        def retry_part(*args):
            if injected:
                code = injected.pop(0)
                if code == 1021:
                    submit(*args)
                raise fdb.FDBError(code)
            submit(*args)

        old_files = set(flow.parts.iterdir())
        with patch.object(flow, "commit_part", side_effect=retry_part) as attempts:
            result = s3.upload_part(**recovering, UploadId=recover_upload, PartNumber=1, Body=b"retry")
        assert result["ETag"] == '"' + etag(b"retry") + '"' and attempts.call_count == 3
        assert len(set(flow.parts.iterdir()) - old_files) == 1
        assert flow.database[flow.key("part-bytes", recover_upload)] == tuples.pack((5,))

        old_files = set(flow.parts.iterdir())
        part_key = flow.key("part", recover_upload, 1)
        original_part = flow.database[part_key]
        injected = [1007, 1020]
        with (patch.object(flow, "commit_part", side_effect=retry_part) as attempts,
              patch.object(flow, "read_part_snapshot", wraps=flow.read_part_snapshot) as snapshots):
            replay = s3.upload_part(**recovering, UploadId=recover_upload, PartNumber=1, Body=b"retry")
        assert replay["ETag"] == result["ETag"] and attempts.call_count == 3
        assert snapshots.call_count == 1
        assert set(flow.parts.iterdir()) == old_files
        assert flow.database[part_key] == original_part
        assert flow.database[flow.key("part-bytes", recover_upload)] == tuples.pack((5,))

        changing = {"Bucket": BUCKET, "Key": "test/part-replaced-during-assembly"}
        upload_id = s3.create_multipart_upload(**changing)["UploadId"]
        part = {**changing, "UploadId": upload_id, "PartNumber": 1}
        s3.upload_part(**part, Body=b"original")

        copy_part = verified_stream

        def replace_after_copy(source, obj, target, combined):
            copy_part(source, obj, target, combined)
            s3.upload_part(**part, Body=b"replacement")

        with patch(__name__ + ".verified_stream", side_effect=replace_after_copy):
            try:
                flow.complete(changing["Key"], upload_id, [(1, etag(b"original"))])
            except S3Error as error:
                assert (error.status, error.code) == (409, "OperationAborted")
            else:
                raise AssertionError("old multipart assembly committed after a part changed")
        expect_error("NoSuchKey", lambda: s3.get_object(**changing))
        s3.complete_multipart_upload(**changing, UploadId=upload_id, MultipartUpload={
            "Parts": [{"PartNumber": 1, "ETag": etag(b"replacement")}],
        })
        with closing(s3.get_object(**changing)["Body"]) as body:
            assert body.read() == b"replacement"
        exercise_grouped_listing(flow, s3)
        exercise_conditional_completion(flow, s3)
        exercise_part_replay_races(flow, s3)
    print("Signed LIST and multipart: pagination, invalid parts, interrupted completion, "
          "lost commit reply, racing abort and part replacement, over-quota and late-part denial passed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release_dir", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("the probe requires enabled assertions")
    fdb.api_version(740)
    with tempfile.TemporaryDirectory(prefix="cryovault-multipart-") as root:
        with local_cluster(args.release_dir.resolve()) as db:
            exercise(db, Path(root))


if __name__ == "__main__":
    main()
