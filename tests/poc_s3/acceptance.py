"""Run a signed S3-to-tape-to-S3 acceptance test with temporary FDB state."""

import argparse
import base64
from contextlib import closing, nullcontext
from datetime import timedelta
import hashlib
import os
from pathlib import Path
import secrets
import tempfile
import time
import zlib

from botocore.config import Config
from botocore.exceptions import ClientError
from botocore.session import Session
import fdb

from tests.poc4.fdb_probe import local_cluster
from tests.poc_s3.s3_flow import BUCKET, REGION, Flow, gateway
from tests.poc_s3.tape import Tape


def sdk(endpoint, auth, *, read_timeout=20):
    return Session().create_client(
        "s3", region_name=REGION, endpoint_url=endpoint, aws_access_key_id=auth[0],
        aws_secret_access_key=auth[1], config=Config(
            signature_version="s3v4", s3={"addressing_style": "path", "payload_signing_enabled": True},
            connect_timeout=3, read_timeout=read_timeout, retries={"total_max_attempts": 1},
            request_checksum_calculation="when_required", response_checksum_validation="when_required",
        ),
    )


def expect_error(code, call):
    try:
        call()
    except ClientError as error:
        assert error.response["Error"]["Code"] == code, error
    else:
        raise AssertionError(f"expected S3 error {code}")


def expect_status(status, call):
    try:
        call()
    except ClientError as error:
        metadata = error.response["ResponseMetadata"]
        assert metadata["HTTPStatusCode"] == status, error
        if status == 304:
            assert "content-length" not in metadata["HTTPHeaders"]
        return metadata["HTTPHeaders"]
    raise AssertionError(f"expected HTTP status {status}")


def check_upload_checksums(client, flow):
    data = b"explicit signed payload checksum"
    vectors = {
        "ContentMD5": hashlib.md5(data, usedforsecurity=False).digest(),
        "ChecksumCRC32": zlib.crc32(data).to_bytes(4, "big"),
        "ChecksumSHA1": hashlib.sha1(data, usedforsecurity=False).digest(),
        "ChecksumSHA256": hashlib.sha256(data).digest(),
    }
    for field, checksum in vectors.items():
        request = {"Bucket": BUCKET, "Key": f"checksums/{field}"}
        staging = set((flow.work / "staging").iterdir())
        expect_error("BadDigest", lambda: client.put_object(
            **request, Body=data, **{field: base64.b64encode(bytes(len(checksum))).decode()}))
        assert set((flow.work / "staging").iterdir()) == staging
        assert flow.database[flow.key("object", request["Key"])] is None
        result = client.put_object(**request, Body=data, **{field: base64.b64encode(checksum).decode()})
        assert result["ResponseMetadata"]["HTTPStatusCode"] == 200
        with closing(client.get_object(**request)["Body"]) as body:
            assert body.read() == data

    request = {"Bucket": BUCKET, "Key": "checksums/sdk-declared"}
    result = client.put_object(**request, Body=data, ChecksumAlgorithm="CRC32")
    assert result["ResponseMetadata"]["HTTPStatusCode"] == 200
    unsupported = {"Bucket": BUCKET, "Key": "checksums/unsupported"}
    expect_error("NotImplemented", lambda: client.put_object(
        **unsupported, Body=data, ChecksumCRC32C="AAAAAA=="))
    assert flow.database[flow.key("object", unsupported["Key"])] is None
    print("Signed PutObject: MD5, CRC32, SHA1 and SHA256 validated before staging; SDK CRC32 passed", flush=True)


def check_ranges(client, request, data):
    for value, first, last in (("bytes=0-63", 0, min(63, len(data) - 1)),
                               ("bytes=-16", max(0, len(data) - 16), len(data) - 1),
                               (f"bytes={len(data) - 1}-", len(data) - 1, len(data) - 1)):
        response = client.get_object(**request, Range=value)
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 206
        assert response["ContentRange"] == f"bytes {first}-{last}/{len(data)}"
        with response["Body"] as body:
            assert body.read() == data[first:last + 1]
    for value in (f"bytes={len(data)}-", "bytes=-0", "bytes=3-0", "bytes=0-0,2-2"):
        expect_error("InvalidRange", lambda: client.get_object(**request, Range=value))


def check_conditional_reads(client, request, data, metadata, *, cold=False):
    tag = metadata["ETag"]
    updated = metadata["LastModified"]
    earlier = updated - timedelta(seconds=1)
    different = '"different"'
    unsatisfied = f"bytes={len(data)}-"
    head = client.head_object
    get = client.get_object

    for read in (head,) if cold else (head, get):
        # Failure/not-modified precedes evaluation of an invalid byte range.
        headers = expect_status(304, lambda: read(**request, IfNoneMatch=f"W/{tag}", Range=unsatisfied))
        assert headers["etag"] == tag
        expect_status(304, lambda: read(**request, IfModifiedSince=updated))
        expect_status(304, lambda: read(**request, IfNoneMatch=tag, IfModifiedSince=earlier))
        expect_status(412, lambda: read(**request, IfMatch=f"W/{tag}", Range=unsatisfied))
        expect_status(412, lambda: read(**request, IfUnmodifiedSince=earlier))

    if cold:
        expect_error("InvalidObjectState", lambda: get(**request, IfNoneMatch=tag, Range="bytes=0-0"))
        expect_error("InvalidObjectState", lambda: get(**request, IfMatch=different, Range=unsatisfied))
        assert head(**request, IfMatch=tag)["StorageClass"] == "GLACIER"
        return

    response = get(**request, IfMatch=f"{different}, {tag}", IfUnmodifiedSince=earlier, Range="bytes=0-0")
    assert response["ResponseMetadata"]["HTTPStatusCode"] == 206
    assert response["ContentRange"] == f"bytes 0-0/{len(data)}"
    assert response["ETag"] == tag and response["LastModified"] == updated
    with response["Body"] as body:
        assert body.read() == data[:1]
    response = get(**request, IfNoneMatch=different, IfModifiedSince=updated, Range="bytes=-1")
    assert response["ResponseMetadata"]["HTTPStatusCode"] == 206
    with response["Body"] as body:
        assert body.read() == data[-1:]
    response = head(**request, IfMatch="*", Range="bytes=0-0")
    assert response["ResponseMetadata"]["HTTPStatusCode"] == 200
    assert response["ContentLength"] == 1 and "ContentRange" not in response
    expect_status(416, lambda: head(**request, IfMatch=tag, Range=unsatisfied))


def verify(db, work, tape, size):
    run_id = secrets.token_hex(8)
    secret = ("poc-" + secrets.token_hex(8), secrets.token_hex(32))
    volume_id = tape.barcode if tape else "SIM-VOLUME"
    simulated_media = work / "simulated-media"
    if not tape:
        simulated_media.mkdir()
    flow = Flow(db, work, run_id, volume_id)
    data = os.urandom(size)
    digest = hashlib.sha256(data)
    request = {"Bucket": BUCKET, "Key": "acceptance/signed object.bin"}

    if tape is None:
        checksum_root = work / "checksum-requests"
        checksum_root.mkdir()
        checksum_flow = Flow(db, checksum_root, run_id + "-checksums", volume_id)
        with gateway(checksum_flow, secret) as endpoint, closing(sdk(endpoint, secret)) as s3:
            check_upload_checksums(s3, checksum_flow)

    with gateway(flow, secret) as endpoint, closing(sdk(endpoint, secret)) as s3:
        with closing(sdk(endpoint, (secret[0], secrets.token_hex(32)))) as wrong:
            expect_error("SignatureDoesNotMatch", lambda: wrong.get_object(**request))
        expect_error("BadDigest", lambda: s3.put_object(
            **request, Body=data, ChecksumSHA256=base64.b64encode(b"\0" * 32).decode()
        ))
        assert s3.put_object(**request, Body=data, ChecksumSHA256=base64.b64encode(digest.digest()).decode())[
            "ResponseMetadata"]["HTTPStatusCode"] == 200
        metadata = s3.head_object(**request)
        assert metadata["ContentLength"] == len(data)
        with s3.get_object(**request)["Body"] as body:
            assert hashlib.sha256(body.read()).digest() == digest.digest()
        check_ranges(s3, request, data)
        check_conditional_reads(s3, request, data, metadata)
        print("Signed PutObject, HeadObject, staging GetObject and negative checks passed", flush=True)

        with tape.mounted(read_only=False) if tape else nullcontext(simulated_media) as target:
            flow.archive(request["Key"], target, tape.sync if tape else lambda: None)
            flow.archive(request["Key"], target, tape.sync if tape else lambda: None)
            assert len(flow.archive_events()) == 1
        cold = s3.head_object(**request)
        assert cold["StorageClass"] == "GLACIER" and cold["LastModified"] == metadata["LastModified"]
        expect_error("InvalidObjectState", lambda: s3.get_object(**request))
        expect_error("InvalidObjectState", lambda: s3.get_object(**request, Range="bytes=0-0"))
        obj, archive, _ = flow.state(request["Key"])
        assert archive["state"] == "COMMITTED"
        (work / "staging" / obj["id"]).unlink()
        assert not list((work / "staging").iterdir())
        check_conditional_reads(s3, request, data, metadata, cold=True)

    # Recreate the gateway with the committed FDB state, without a hot object.
    now = time.time()
    recovered = Flow(db, work, run_id, volume_id, clock=lambda: now)
    with tape.mounted(read_only=True) if tape else nullcontext(simulated_media) as target:
        recovered.restore_volume = target
        with gateway(recovered, secret) as endpoint, closing(sdk(endpoint, secret)) as s3:
            expect_error("InvalidObjectState", lambda: s3.get_object(**request))
            restore = lambda: s3.restore_object(**request, RestoreRequest={"Days": 1})
            assert restore()["ResponseMetadata"]["HTTPStatusCode"] == 202
            assert recovered.restore_started.wait(5)
            assert s3.head_object(**request)["Restore"] == 'ongoing-request="true"'
            expect_error("RestoreAlreadyInProgress", restore)
            expect_error("InvalidObjectState", lambda: s3.get_object(**request))
            recovered.restore_gate.set()
            until = time.monotonic() + 420
            while time.monotonic() < until:
                if s3.head_object(**request).get("Restore", "").startswith('ongoing-request="false"'):
                    break
                if recovered.state(request["Key"])[2]["state"] == "FAILED":
                    raise RuntimeError("tape recall failed")
                time.sleep(2 if tape else 0.05)
            else:
                raise TimeoutError("recall did not complete")
            assert restore()["ResponseMetadata"]["HTTPStatusCode"] == 200
            with s3.get_object(**request)["Body"] as body:
                downloaded = body.read()
            assert downloaded == data
            assert hashlib.sha256(downloaded).digest() == digest.digest()
            check_ranges(s3, request, data)
            check_conditional_reads(s3, request, data, metadata)
            now += 86400
            assert "Restore" not in s3.head_object(**request)
            expect_error("InvalidObjectState", lambda: s3.get_object(**request, Range="bytes=0-0"))
            expect_error("InvalidObjectState", lambda: s3.get_object(**request, IfNoneMatch=metadata["ETag"]))
            print("Signed Range, ETag/date conditions, cold HEAD, and recall expiry passed", flush=True)
            print(f"Signed RestoreObject → GetObject: {len(data)} bytes, SHA-256 {digest.hexdigest()}", flush=True)
            print(f"Committed tape object: {archive['name']}", flush=True)

    print("S3 end-to-end flow passed", flush=True)


def add_hardware_options(parser):
    parser.add_argument("--hardware", action="store_true")
    parser.add_argument("--barcode")
    parser.add_argument("--slot", type=int)
    parser.add_argument("--drive")
    parser.add_argument("--changer")
    parser.add_argument("--drive-wwid")
    parser.add_argument("--changer-wwid")
    parser.add_argument("--handles")
    parser.add_argument("--allow-humidity-alert", action="store_true")


def validate_hardware_options(parser, args):
    if args.hardware and not all((args.barcode, args.slot, args.drive, args.changer,
                                 args.drive_wwid, args.changer_wwid, args.handles)):
        parser.error("hardware mode requires all device identity and barcode arguments")
    if args.hardware and not set((args.drive, args.changer)).issubset(args.handles.split(",")):
        parser.error("--handles must include the selected drive and changer")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release_dir", type=Path)
    add_hardware_options(parser)
    parser.add_argument("--bytes", dest="length", type=int, default=2 * 1024 * 1024)
    args = parser.parse_args()
    if not __debug__:
        parser.error("the acceptance probe requires enabled assertions")
    if not 1 <= args.length <= 32 * 1024 * 1024:
        parser.error("--bytes is outside the probe limit")
    validate_hardware_options(parser, args)
    fdb.api_version(740)
    if args.hardware:
        # Keep mount paths and diagnostics in case a physical operation needs reconciliation.
        work = Path(tempfile.mkdtemp(prefix="cryovault-s3-node.", dir="/var/tmp"))
        print(f"Hardware work directory: {work}", flush=True)
        with local_cluster(args.release_dir.resolve()) as db:
            verify(db, work, Tape(work, args), args.length)
    else:
        with tempfile.TemporaryDirectory(prefix="cryovault-s3-local-") as work:
            with local_cluster(args.release_dir.resolve()) as db:
                verify(db, Path(work), None, args.length)


if __name__ == "__main__":
    main()
