"""Run a signed S3-to-tape-to-S3 acceptance test with temporary FDB state."""

import argparse
import base64
from contextlib import closing, nullcontext
import hashlib
import os
from pathlib import Path
import secrets
import tempfile
import time

from botocore.config import Config
from botocore.exceptions import ClientError
from botocore.session import Session
import fdb

from tests.poc4.fdb_probe import local_cluster
from tests.poc_s3.s3_flow import BUCKET, REGION, Flow, gateway
from tests.poc_s3.tape import Tape


def sdk(endpoint, auth):
    return Session().create_client(
        "s3", region_name=REGION, endpoint_url=endpoint, aws_access_key_id=auth[0],
        aws_secret_access_key=auth[1], config=Config(
            signature_version="s3v4", s3={"addressing_style": "path", "payload_signing_enabled": True},
            connect_timeout=3, read_timeout=20, retries={"total_max_attempts": 1},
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

    with gateway(flow, secret) as endpoint, closing(sdk(endpoint, secret)) as s3:
        with closing(sdk(endpoint, (secret[0], secrets.token_hex(32)))) as wrong:
            expect_error("SignatureDoesNotMatch", lambda: wrong.get_object(**request))
        expect_error("BadDigest", lambda: s3.put_object(
            **request, Body=data, ChecksumSHA256=base64.b64encode(b"\0" * 32).decode()
        ))
        assert s3.put_object(**request, Body=data, ChecksumSHA256=base64.b64encode(digest.digest()).decode())[
            "ResponseMetadata"]["HTTPStatusCode"] == 200
        assert s3.head_object(**request)["ContentLength"] == len(data)
        with s3.get_object(**request)["Body"] as body:
            assert hashlib.sha256(body.read()).digest() == digest.digest()
        check_ranges(s3, request, data)
        print("Signed PutObject, HeadObject, staging GetObject and negative checks passed", flush=True)

        with tape.mounted(read_only=False) if tape else nullcontext(simulated_media) as target:
            flow.archive(request["Key"], target, tape.sync if tape else lambda: None)
            flow.archive(request["Key"], target, tape.sync if tape else lambda: None)
            assert len(flow.archive_events()) == 1
        assert s3.head_object(**request)["StorageClass"] == "GLACIER"
        expect_error("InvalidObjectState", lambda: s3.get_object(**request))
        expect_error("InvalidObjectState", lambda: s3.get_object(**request, Range="bytes=0-0"))
        obj, archive, _ = flow.state(request["Key"])
        assert archive["state"] == "COMMITTED"
        (work / "staging" / obj["id"]).unlink()
        assert not list((work / "staging").iterdir())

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
            now += 86400
            assert "Restore" not in s3.head_object(**request)
            expect_error("InvalidObjectState", lambda: s3.get_object(**request, Range="bytes=0-0"))
            print("Signed Range checks and recall expiry passed", flush=True)
            print(f"Signed RestoreObject → GetObject: {len(data)} bytes, SHA-256 {digest.hexdigest()}", flush=True)
            print(f"Committed tape object: {archive['name']}", flush=True)

    print("S3 end-to-end flow passed", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release_dir", type=Path)
    parser.add_argument("--hardware", action="store_true")
    parser.add_argument("--barcode")
    parser.add_argument("--slot", type=int)
    parser.add_argument("--drive")
    parser.add_argument("--changer")
    parser.add_argument("--drive-wwid")
    parser.add_argument("--changer-wwid")
    parser.add_argument("--handles")
    parser.add_argument("--allow-humidity-alert", action="store_true")
    parser.add_argument("--bytes", dest="length", type=int, default=2 * 1024 * 1024)
    args = parser.parse_args()
    if not __debug__:
        parser.error("the acceptance probe requires enabled assertions")
    if not 1 <= args.length <= 32 * 1024 * 1024:
        parser.error("--bytes is outside the probe limit")
    if args.hardware and not all((args.barcode, args.slot, args.drive, args.changer,
                                 args.drive_wwid, args.changer_wwid, args.handles)):
        parser.error("hardware mode requires all device identity and barcode arguments")
    if args.hardware and not set((args.drive, args.changer)).issubset(args.handles.split(",")):
        parser.error("--handles must include the selected drive and changer")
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
