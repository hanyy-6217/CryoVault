"""Archive and recall the AT-007 mixed sizes using signed, bounded multipart requests."""

import argparse
from contextlib import closing, contextmanager, nullcontext
from itertools import islice
import json
import os
from pathlib import Path
import secrets
import shutil
import sys
import tempfile

import fdb

from tests.poc4.fdb_probe import local_cluster
from tests.poc_s3 import acceptance, at007_corpus
from tests.poc_s3.multipart import Multipart, MultipartHandler
from tests.poc_s3.s3_flow import BUCKET, MAX_DATA, gateway, save_exclusive, sync_directory
from tests.poc_s3.tape import Tape

PART_BLOCKS = MAX_DATA // at007_corpus.BLOCK_BYTES
CI_SIZES = (4 << 10, 1 << 20, (64 << 20) + 211)
DISK_RESERVE = 2 << 30
RSS_LIMIT_KIB = 256 * 1024


def upload(client, request, corpus, ordinal):
    length = corpus.length(ordinal)
    if length <= MAX_DATA:
        return client.put_object(**request, Body=b"".join(corpus.payload(ordinal)))["ETag"]
    upload_id = client.create_multipart_upload(**request)["UploadId"]
    pending = {**request, "UploadId": upload_id}
    pieces = []
    blocks = corpus.payload(ordinal)
    while data := b"".join(islice(blocks, PART_BLOCKS)):
        number = len(pieces) + 1
        result = client.upload_part(**pending, PartNumber=number, Body=data)
        pieces.append({"PartNumber": number, "ETag": result["ETag"]})
        del data
    acceptance.expect_error("NoSuchKey", lambda: client.get_object(**request))
    completion = client.complete_multipart_upload(**pending, MultipartUpload={"Parts": pieces})
    assert completion["ETag"].endswith(f'-{len(pieces)}"')
    return completion["ETag"]


def sync_media(media):
    for path in media.iterdir():
        with path.open("rb") as source:
            os.fsync(source.fileno())
    sync_directory(media)


def archive_corpus(flow, client, media, corpus, sync, receipts):
    archived = {}
    for ordinal in range(corpus.count):
        key = corpus.key(ordinal)
        request = {"Bucket": BUCKET, "Key": key}
        etag = upload(client, request, corpus, ordinal)
        assert client.head_object(**request)["ContentLength"] == corpus.length(ordinal)
        obj, pending, _ = flow.state(key)
        assert pending["state"] == "PENDING"
        flow.archive(key, media, sync)
        object_after_archive, location, _ = flow.state(key)
        assert object_after_archive == obj and location["state"] == "COMMITTED"
        archived[key] = (obj, location, etag)
        if receipts is not None:
            receipts.write(json.dumps({"ordinal": ordinal, "key": key, "object": obj, "placement": location,
                                       "volume": flow.volume, "etag": etag}, sort_keys=True) + "\n")
            receipts.flush()
            os.fsync(receipts.fileno())
        (flow.work / "staging" / obj["id"]).unlink()
        print(f"Archived object {ordinal + 1}/{corpus.count}: {obj['size']} bytes", file=sys.stderr)
    assert not list((flow.work / "staging").iterdir())
    assert len(flow.archive_events()) == len({obj["id"] for obj, _, _ in archived.values()}) == corpus.count
    return archived


def recall_corpus(flow, client, corpus, archived, io_timeout):
    now = flow.clock()
    flow.clock = lambda: now

    @contextmanager
    def readback(key):
        nonlocal now
        request = {"Bucket": BUCKET, "Key": key}
        obj, location, etag = archived[key]
        assert flow.state(key) == (obj, location, {"state": "NONE"})
        head = client.head_object(**request)
        assert head["ContentLength"] == obj["size"] and head["ETag"] == etag
        acceptance.expect_error("InvalidObjectState", lambda: client.get_object(**request))
        assert client.restore_object(**request, RestoreRequest={"Days": 1})["ResponseMetadata"]["HTTPStatusCode"] == 202
        flow.restore_thread.join(io_timeout)
        assert not flow.restore_thread.is_alive()
        recalled, placement, restore = flow.state(key)
        assert (recalled, placement) == (obj, location) and restore["state"] == "READY"
        response = client.get_object(**request)
        with closing(response["Body"]) as body:
            assert response["ETag"] == etag and response["ContentLength"] == obj["size"]
            yield body
        # Expire this isolated recall before removing its fixture file.
        now = restore["expires"]
        acceptance.expect_error("InvalidObjectState", lambda: client.get_object(**request))
        (flow.work / "restore" / restore["id"]).unlink()
        print(f"Verified recalled object: {obj['size']} bytes", file=sys.stderr)

    result = at007_corpus.verify_readbacks(corpus, readback)
    assert len(flow.archive_events()) == corpus.count
    return result


def exercise(db, work, corpus, tape, io_timeout):
    max_size = max(corpus.mixed_sizes)
    limits = {"object_limit": max_size, "part_limit": (max_size + MAX_DATA - 1) // MAX_DATA}
    volume = tape.barcode if tape else "mock"
    media = work / "simulated-media"
    if tape is None:
        media.mkdir()
    auth = ("at007-" + secrets.token_hex(8), secrets.token_hex(32))
    flow = Multipart(db, work, volume=volume, **limits)
    with tape.mounted(read_only=False) if tape else nullcontext(media) as target:
        with gateway(flow, auth, MultipartHandler) as endpoint, closing(acceptance.sdk(endpoint, auth, read_timeout=io_timeout)) as client:
            with (work / "archived.jsonl").open("x") if tape else nullcontext() as receipts:
                if receipts is not None:
                    sync_directory(work)
                archived = archive_corpus(flow, client, target, corpus, tape.sync if tape else lambda: sync_media(media), receipts)

    flow = Multipart(db, work, volume=volume, **limits)
    with tape.mounted(read_only=True) if tape else nullcontext(media) as target:
        flow.restore_volume = target
        flow.restore_gate.set()
        with gateway(flow, auth, MultipartHandler) as endpoint, closing(acceptance.sdk(endpoint, auth, read_timeout=io_timeout)) as client:
            result = recall_corpus(flow, client, corpus, archived, io_timeout)
    return {**result, "archive_events": len(archived), "media": "ltfs" if tape else "simulated", "volume": volume}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=lambda path: Path(path).resolve())
    parser.add_argument("--full-mixed", action="store_true", help="exercise real 1 GiB and 2 GiB objects")
    parser.add_argument("--io-timeout", type=int, help="seconds for a durable completion or recall")
    parser.add_argument("--total-bytes", type=int, help="mixed corpus size up to a decimal terabyte")
    parser.add_argument("--work-parent", type=Path, help="parent directory for isolated data and evidence")
    acceptance.add_hardware_options(parser)
    args = parser.parse_args()
    acceptance.validate_hardware_options(parser, args)
    io_timeout = (720 if args.full_mixed else 120) if args.io_timeout is None else args.io_timeout
    if not 1 <= io_timeout <= 720:
        parser.error("--io-timeout must be between 1 and 720 seconds")
    if not __debug__:
        parser.error("assertions are required")
    sizes = (*at007_corpus.MIXED_STANDARD_BYTES, at007_corpus.MIXED_LARGE_BYTES) if args.full_mixed else CI_SIZES
    total = sum(sizes) if args.total_bytes is None else args.total_bytes
    if not sum(sizes) <= total <= at007_corpus.TOTAL_BYTES:
        parser.error("--total-bytes must fit one full mixed cycle and at most 1 TB")
    if args.hardware and (not args.full_mixed or args.work_parent is None):
        parser.error("hardware mode requires --full-mixed and an explicit --work-parent")
    corpus = at007_corpus.Corpus(total, at007_corpus.OBJECT_BYTES, at007_corpus.DEFAULT_SEED, sizes)
    os.environ["no_proxy"] = "127.0.0.1"
    fdb.api_version(740)
    with (nullcontext(tempfile.mkdtemp(prefix="cryo-at007-multipart-", dir=args.work_parent)) if args.hardware
          else tempfile.TemporaryDirectory(prefix="cryo-at007-multipart-", dir=args.work_parent)) as scratch:
        work = Path(scratch)
        # XFS on node94 temporarily allocated twice the file size while
        # extending the active file. This fixture retains completed parts.
        needed = (1 if args.hardware else 2) * corpus.total_bytes + 2 * max(sizes) + DISK_RESERVE
        if shutil.disk_usage(work).free < needed:
            raise RuntimeError(f"insufficient isolated filesystem headroom: need {needed} bytes")
        if args.hardware:
            print(f"Hardware work directory: {work}", file=sys.stderr, flush=True)
        tape = Tape(work, args) if args.hardware else None
        with local_cluster(args.release) as db:
            result = exercise(db, work, corpus, tape, io_timeout)
    # Linux resets VmHWM on exec. getrusage can retain the maximum from
    # the launcher before this Python process started.
    peak_rss = next(int(line.split()[1]) for line in Path("/proc/self/status").read_text().splitlines()
                    if line.startswith("VmHWM:"))
    assert peak_rss <= RSS_LIMIT_KIB, (peak_rss, RSS_LIMIT_KIB)
    report = json.dumps({**result, "object_sizes": sizes,
                         "multipart_objects": sum(corpus.length(i) > MAX_DATA for i in range(corpus.count)),
                         "peak_rss_kib": peak_rss, "rss_limit_kib": RSS_LIMIT_KIB, "io_timeout_seconds": io_timeout}, sort_keys=True)
    if args.hardware:
        save_exclusive(work / "summary.json", (report + "\n").encode(), durable=True)
    print(report)


if __name__ == "__main__":
    main()
