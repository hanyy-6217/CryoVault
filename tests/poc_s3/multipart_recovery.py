"""AT-013: real FDB unknown completion with signed multipart retry."""

import argparse
from contextlib import closing
import json
from pathlib import Path
import re
import secrets
import subprocess
import sys
import tempfile

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import CONFLICT, local_cluster
from tests.poc_s3.acceptance import expect_error, sdk
from tests.poc_s3.multipart import COMPLETE_RECEIPT_V2, Multipart, MultipartHandler, etag
from tests.poc_s3.s3_flow import BUCKET, S3Error, encoded, gateway, sha256

CASES = 120
BATCHES = 4
UNKNOWN = 1021
CONDITIONS = ("unconditional", "create-only")


def case(index):
    return f"multipart/{index:04d}", f"checked multipart payload {index}".encode() * 24


def create_only(index):
    return index % 2 == 1


def native_client(cluster, work, start):
    if not re.fullmatch(r"cryovault:poc4@127\.0\.0\.1:\d+\n", cluster.read_text()):
        raise ValueError("expected a disposable loopback FDB cluster")
    fdb.options.set_client_buggify_section_activated_probability(100)
    fdb.options.set_client_buggify_section_fired_probability(25)
    fdb.options.set_client_buggify_enable()
    flow = Multipart(fdb.open(str(cluster)), work)
    uploads = json.loads((work / f"samples-{start}.json").read_text())
    outcomes = {}
    for index, upload in enumerate(uploads, start):
        name, data = case(index)
        try:
            flow.complete(name, upload, [(1, etag(data))], create_only=create_only(index))
        except fdb.FDBError as error:
            outcomes[index] = error.code
        except S3Error as error:
            if not isinstance(error.__cause__, fdb.FDBError) or error.__cause__.code != CONFLICT:
                raise
            outcomes[index] = CONFLICT
    print(json.dumps(outcomes))


def read_outcome(flow, name, upload, data, conditional):
    tr = flow.transaction()
    checksum = etag(data)
    selected = [(1, checksum)]
    fingerprint = sha256(encoded((selected, (), True) if conditional else selected))
    object_id = sha256(encoded((upload, fingerprint, sha256(data))))
    session, receipt, obj, archive, published, debit, retained = (tr[key].value for key in (
        flow.key("upload", name, upload), flow.key("complete-receipt", upload), flow.key("object", name),
        flow.key("archive", object_id), flow.key("multipart-published", object_id),
        flow.key("part-bytes", upload), flow.key("retained-part-bytes", upload)))
    size = tuples.pack((len(data),))
    if session == b"COMPLETED":
        digest = f"{etag(bytes.fromhex(checksum))}-1"
        assert receipt == tuples.pack((fingerprint, digest, object_id, COMPLETE_RECEIPT_V2))
        assert published == tuples.pack((name, upload, digest))
        metadata = json.loads(obj)
        assert metadata["size"] == len(data) and metadata["sha256"] == sha256(data) and metadata["id"] == object_id
        assert archive == encoded({"state": "PENDING"}) and debit is None and retained == size
        result = "committed"
    else:
        assert session == b"OPEN" and receipt is None and obj is None and archive is None
        assert published is None and debit == size and retained is None
        result = "missing"
    assert (flow.work / "staging" / object_id).read_bytes() == data
    return result


def reconcile_samples(flow, cluster):
    observed = {condition: {"committed": 0, "missing": 0} for condition in CONDITIONS}
    selected = {}
    for batch in range(BATCHES):
        start = batch * CASES
        uploads = []
        for index in range(start, start + CASES):
            name, data = case(index)
            upload = flow.create(name)
            flow.store_part(name, upload, 1, data)
            uploads.append(upload)
        (flow.work / f"samples-{start}.json").write_text(json.dumps(uploads))
        result = subprocess.check_output([sys.executable, "-m", __spec__.name, str(cluster), str(flow.work),
                                          "--native-start", str(start)], text=True, timeout=90)
        for key, code in json.loads(result).items():
            if code == UNKNOWN:
                index = int(key)
                name, data = case(index)
                upload = uploads[index - start]
                conditional = create_only(index)
                verdict = read_outcome(flow, name, upload, data, conditional)
                observed[CONDITIONS[conditional]][verdict] += 1
                selected.setdefault((conditional, verdict), (name, upload, data))
        if all(all(counts.values()) for counts in observed.values()):
            break
    assert all(all(counts.values()) for counts in observed.values()), observed
    print(f"AT-013 native {UNKNOWN} multipart: {observed} over {(batch + 1) * CASES} attempts", flush=True)
    return selected


def verify_signed(flow, samples):
    auth = ("isolated-multipart", secrets.token_hex(32))
    with gateway(flow, auth, MultipartHandler) as endpoint, closing(sdk(endpoint, auth)) as client:
        for (conditional, verdict), (name, upload, data) in samples.items():
            obj = {"Bucket": BUCKET, "Key": name}
            upload_args = {**obj, "UploadId": upload}
            condition = {"IfNoneMatch": "*"} if conditional else {}
            if verdict == "missing":
                expect_error("NoSuchKey", lambda: client.get_object(**obj))
                assert client.list_objects_v2(Bucket=BUCKET, Prefix=name)["KeyCount"] == 0
            available = set((flow.work / "staging").iterdir())
            ordered = {"Parts": [{"PartNumber": 1, "ETag": '"' + etag(data) + '"'}]}
            first = client.complete_multipart_upload(**upload_args, **condition, MultipartUpload=ordered)["ETag"]
            assert client.complete_multipart_upload(**upload_args, **condition, MultipartUpload=ordered)["ETag"] == first
            expect_error("OperationAborted", lambda: client.complete_multipart_upload(
                **upload_args, **condition, MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": '"wrong"'}]}))
            if conditional:
                expect_error("OperationAborted", lambda: client.complete_multipart_upload(
                    **upload_args, MultipartUpload=ordered))
            expect_error("NoSuchUpload", lambda: client.abort_multipart_upload(**upload_args))
            with closing(client.get_object(**obj)["Body"]) as stream:
                assert stream.read() == data
            assert set((flow.work / "staging").iterdir()) == available
            assert read_outcome(flow, name, upload, data, conditional) == "committed"

        name, data = "explicitly-aborted", b"part retained for reconciliation"
        args = {"Bucket": BUCKET, "Key": name}
        upload = client.create_multipart_upload(**args)["UploadId"]
        initial = client.upload_part(**args, UploadId=upload, PartNumber=1, Body=data)["ETag"]
        part_files = set(flow.parts.iterdir())
        assert client.upload_part(**args, UploadId=upload, PartNumber=1, Body=data)["ETag"] == initial
        assert set(flow.parts.iterdir()) == part_files
        part, _, _, _ = tuples.unpack(flow.database[flow.key("part", upload, 1)])
        client.abort_multipart_upload(**args, UploadId=upload)
        assert flow.database[flow.key("part-bytes", upload)] is None
        assert flow.database[flow.key("retained-part-bytes", upload)] == tuples.pack((len(data),))
        assert (flow.parts / part).read_bytes() == data
        expect_error("NoSuchKey", lambda: client.get_object(**args))
    print("AT-013: both outcomes reconciled through signed retry, same staged file; "
          "exact part replay preserved bytes, completion and abort retained physical part accounting", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    parser.add_argument("work", type=Path, nargs="?", help=argparse.SUPPRESS)
    parser.add_argument("--native-start", type=int, choices=range(0, CASES * BATCHES, CASES), help=argparse.SUPPRESS)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    fdb.api_version(740)
    if args.native_start is not None:
        if args.work is None:
            parser.error("native sample requires its existing test directory")
        native_client(args.release, args.work, args.native_start)
    else:
        with tempfile.TemporaryDirectory(prefix="cryo-multipart-native-") as work:
            with local_cluster(args.release.resolve(), with_process=True) as (db, manager):
                cluster = Path(manager.args[manager.args.index("-C") + 1])
                flow = Multipart(db, Path(work))
                verify_signed(flow, reconcile_samples(flow, cluster))


if __name__ == "__main__":
    main()
