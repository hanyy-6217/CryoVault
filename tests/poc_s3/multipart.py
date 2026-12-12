"""Signed ListObjectsV2 and bounded multipart PUT on an isolated FDB test bucket."""

import argparse
import base64
from contextlib import closing
from hashlib import md5
import json
import os
from pathlib import Path
import secrets
import tempfile
from urllib.parse import parse_qs, quote
from xml.etree import ElementTree as ET

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import local_cluster
from tests.poc_s3.acceptance import expect_error, sdk
from tests.poc_s3.s3_flow import (BUCKET, MAX_DATA, Flow, Handler, S3Error, encoded,
                                  gateway, save_exclusive, sha256)

MIN_PART = 5 * 1024 * 1024
MAX_PARTS = 16


def etag(data):
    return md5(data, usedforsecurity=False).hexdigest()


class Multipart(Flow):
    def __init__(self, db, work):
        super().__init__(db, work, "s3-multipart", "mock")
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
        if not 1 <= number <= MAX_PARTS:
            raise S3Error(400, "InvalidArgument")
        tr = self.transaction()
        self.open_upload(tr, name, upload)
        part = self.key("part", upload, number)
        previous = tr[part].value
        total_key = self.key("part-bytes", upload)
        total, = tuples.unpack(tr[total_key].value or tuples.pack((0,)))
        digest, strong = etag(data), sha256(data)
        if previous:
            prior_id, prior_size, prior_etag, prior_digest = tuples.unpack(previous)
            if (prior_size, prior_etag, prior_digest) == (len(data), digest, strong):
                self.checked_bytes(self.parts / prior_id, {"size": prior_size, "sha256": prior_digest})
                return digest
            total -= prior_size
        if total + len(data) > MAX_DATA:
            raise S3Error(400, "EntityTooLarge")
        file_id = secrets.token_hex(16)
        save_exclusive(self.parts / file_id, data, durable=True)
        tr[part] = tuples.pack((file_id, len(data), digest, strong))
        tr[total_key] = tuples.pack((total + len(data),))
        tr.commit().wait()
        return digest

    def complete(self, name, upload, selected, before_commit=lambda: None, after_commit=lambda: None):
        if not selected or len(selected) > MAX_PARTS:
            raise S3Error(400, "InvalidPart")
        order = [number for number, _ in selected]
        if any(left >= right for left, right in zip(order, order[1:])):
            raise S3Error(400, "InvalidPartOrder")
        tr = self.transaction()
        completion = self.key("complete-receipt", upload)
        fingerprint = sha256(encoded(selected))
        if tr[self.key("upload", name, upload)].value == b"COMPLETED":
            confirmed = tr[completion].value
            if confirmed is None:
                raise S3Error(503, "ServiceUnavailable")
            previous, digest, object_id = tuples.unpack(confirmed)
            if previous != fingerprint:
                raise S3Error(409, "OperationAborted")
            current = tr[self.key("object", name)].value
            metadata = json.loads(current) if current is not None else {}
            if (metadata.get("id"), metadata.get("etag")) != (object_id, digest):
                raise S3Error(503, "ServiceUnavailable")
            return digest
        session = self.open_upload(tr, name, upload)
        if tr[self.key("object", name)].value is not None:
            raise S3Error(409, "OperationAborted")
        data = bytearray()
        piece_digests = bytearray()
        for index, (number, supplied) in enumerate(selected):
            raw = tr[self.key("part", upload, number)].value
            if raw is None:
                raise S3Error(400, "InvalidPart")
            file_id, length, actual, sha = tuples.unpack(raw)
            if supplied != actual:
                raise S3Error(400, "InvalidPart")
            if index != len(selected) - 1 and length < MIN_PART:
                raise S3Error(400, "EntityTooSmall")
            with (self.parts / file_id).open("rb") as source:
                part = source.read(length + 1)
            if len(part) != length or sha256(part) != sha:
                raise S3Error(503, "ServiceUnavailable")
            data.extend(part)
            piece_digests.extend(bytes.fromhex(actual))
        object_id = sha256(encoded((upload, fingerprint, sha256(data))))
        digest = f"{etag(piece_digests)}-{len(selected)}"
        obj = self.object_metadata(object_id, data, digest)
        path = self.work / "staging" / object_id
        try:
            save_exclusive(path, data, durable=True)
        except FileExistsError:
            if self.checked_bytes(path, obj) != data:
                raise S3Error(503, "ServiceUnavailable")
            with path.open("rb") as candidate:
                os.fsync(candidate.fileno())
            directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        tr[self.key("object", name)] = encoded(obj)
        tr[self.key("archive", object_id)] = encoded({"state": "PENDING"})
        tr[session] = b"COMPLETED"
        tr[completion] = tuples.pack((fingerprint, digest, object_id))
        self.close_part_budget(tr, upload)
        before_commit()
        tr.commit().wait()
        after_commit()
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

    def list_page(self, prefix, max_keys, token):
        begin = self.key("object", prefix)[:-1]
        end = begin + b"\xff"
        if token:
            try:
                raw = base64.b64decode(token, altchars=b"-_", validate=True)
                previous = tuples.unpack(raw)
                if previous[:-1] != self.prefix + ("object",) or not previous[-1].startswith(prefix):
                    raise ValueError
            except (TypeError, ValueError, IndexError, AttributeError) as error:
                raise S3Error(400, "InvalidArgument") from error
            begin = fdb.KeySelector.first_greater_than(raw)
        rows = list(self.database.get_range(begin, end, limit=max_keys + 1))
        next_token = None
        if len(rows) > max_keys:
            rows.pop()
            next_token = base64.urlsafe_b64encode(rows[-1].key).decode()
        return [(tuples.unpack(row.key)[-1], json.loads(row.value)) for row in rows], next_token


class MultipartHandler(Handler):
    do_DELETE = Handler.serve

    def xml(self, root):
        self.reply(200, ET.tostring(root), {"Content-Type": "application/xml"})

    def dispatch_bucket(self, query, body):
        params = self.params(query)
        if self.command != "GET" or params.get("list-type") != "2" or set(params) - {
            "list-type", "prefix", "max-keys", "continuation-token", "encoding-type",
        }:
            raise S3Error(400, "InvalidArgument")
        encoding = params.get("encoding-type")
        if encoding not in (None, "url"):
            raise S3Error(400, "InvalidArgument")
        limit = int(params.get("max-keys", "1000"))
        if not 1 <= limit <= 1000:
            raise S3Error(400, "InvalidArgument")
        rows, token = self.server.flow.list_page(params.get("prefix", ""), limit, params.get("continuation-token"))
        root = ET.Element("ListBucketResult")
        ET.SubElement(root, "Name").text = BUCKET
        if encoding:
            ET.SubElement(root, "EncodingType").text = encoding
        ET.SubElement(root, "KeyCount").text = str(len(rows))
        ET.SubElement(root, "IsTruncated").text = "true" if token else "false"
        if token:
            ET.SubElement(root, "NextContinuationToken").text = token
        for name, obj in rows:
            node = ET.SubElement(root, "Contents")
            ET.SubElement(node, "Key").text = quote(name, safe="") if encoding else name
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
            digest = flow.complete(name, upload, selected)
            response = ET.Element("CompleteMultipartUploadResult")
            ET.SubElement(response, "Bucket").text = BUCKET
            ET.SubElement(response, "Key").text = name
            ET.SubElement(response, "ETag").text = '"' + digest + '"'
            self.xml(response)
        else:
            raise S3Error(405, "MethodNotAllowed")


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
                          before_commit=lambda: s3.abort_multipart_upload(**other, UploadId=competing))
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
    print("Signed LIST and multipart: pagination, invalid parts, interrupted completion, "
          "lost commit reply, racing abort, over-quota and late-part denial passed")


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
