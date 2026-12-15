"""Archive and recall the AT-007 mixed sizes using signed, bounded multipart requests."""

import argparse
from contextlib import closing, contextmanager, nullcontext
from itertools import islice
import hashlib
import json
import os
import re
from pathlib import Path
import secrets
import shutil
import stat
import sys
import tempfile

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import local_cluster
from tests.poc_s3 import acceptance, at007_corpus
from tests.poc_s3.multipart import Multipart, MultipartHandler
from tests.poc_s3.s3_flow import BUCKET, MAX_DATA, encoded, gateway, save_exclusive, sha256, sync_directory
from tests.poc_s3.tape import Tape, cartridge_at_home

PART_BLOCKS = MAX_DATA // at007_corpus.BLOCK_BYTES
CI_SIZES = (4 << 10, 1 << 20, (64 << 20) + 211)
DISK_RESERVE = 2 << 30
RSS_LIMIT_KIB = 256 * 1024


def upload(client, request, corpus, ordinal):
    length = corpus.length(ordinal)
    if length <= MAX_DATA:
        return client.put_object(**request, Body=b"".join(corpus.payload(ordinal)))["ETag"], None, []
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
    return completion["ETag"], upload_id, [(p["PartNumber"], p["ETag"].strip('"')) for p in pieces]


def sync_media(media):
    for path in media.iterdir():
        with path.open("rb") as source:
            os.fsync(source.fileno())
    sync_directory(media)


def scratch_budget(object_size):
    # Account for the parts, their assembled file and allocation above the
    # final length. The isolated XFS probe previously saw 2x extent growth.
    return 4 * object_size + DISK_RESERVE


def require_scratch(work, needed):
    free = shutil.disk_usage(work).free
    if free < needed:
        raise RuntimeError(f"insufficient isolated filesystem headroom: need {needed} bytes, have {free}")


def retire_fixture_sources(flow, key, obj, location, upload_id, selected):
    """Release just this private synthetic upload after its durable archive receipt."""
    tr = flow.transaction()
    if location.get("state") != "COMMITTED" or flow.read_version(tr, key) != (obj, location):
        raise ValueError("archive outcome is not confirmed; fixture sources retained")
    if re.fullmatch(r"[0-9a-f]{32}|[0-9a-f]{64}", obj["id"]) is None:
        raise ValueError("invalid staging source identity")
    staging = flow.work / "staging"
    sources = {staging / obj["id"]: obj["size"]}
    if upload_id is not None:
        if re.fullmatch(r"[0-9a-f]{32}", upload_id) is None or not selected:
            raise ValueError("invalid completed multipart identity")
        if flow.completed_etag(tr, key, upload_id, sha256(encoded(selected))) != obj["etag"]:
            raise ValueError("completed multipart receipt does not match this archived object")
        prefix = tuples.range(flow.prefix + ("part", upload_id))
        rows = list(tr.get_range(prefix.start, prefix.stop, limit=len(selected) + 1))
        if len(rows) != len(selected):
            raise ValueError("part ledger changed; fixture sources retained")
        length = 0
        for row, (number, expected_etag) in zip(rows, selected, strict=True):
            file_id, size, tag, _ = tuples.unpack(row.value)
            part = flow.parts / file_id
            if (row.key != flow.key("part", upload_id, number) or tag != expected_etag
                    or re.fullmatch(r"[0-9a-f]{32}", file_id) is None or part in sources
                    or type(size) is not int or size <= 0):
                raise ValueError("part identity changed; fixture sources retained")
            sources[part] = size
            length += size
        if length != obj["size"]:
            raise ValueError("part bytes do not account for the archived object")
    for path, size in sources.items():
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size != size:
            raise ValueError("fixture source file changed; fixture sources retained")
    for path in sources:
        path.unlink()
    if upload_id is not None:
        sync_directory(flow.parts)
    sync_directory(staging)
    return len(sources) - 1


def persist_receipt(file, receipt):
    line = json.dumps(receipt, sort_keys=True) + "\n"
    file.write(line)
    file.flush()
    os.fsync(file.fileno())
    return sha256(line.encode())


def receipt_file_digest(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def verify_receipts(work, corpus, result, volume):
    archive_path = work / "archived.jsonl"
    recall_path = work / "recalled.jsonl"
    aggregate = hashlib.sha256(b"cryovault-at007-v1-readback:" + bytes.fromhex(corpus.identity))
    archive_digest = hashlib.sha256()
    recall_digest = hashlib.sha256()
    size = count = 0
    with archive_path.open("rb") as archives, recall_path.open("rb") as recalls:
        for ordinal, (raw_archive, raw_recall) in enumerate(zip(archives, recalls, strict=True)):
            if ordinal >= corpus.count:
                raise ValueError("unexpected extra archive or recall evidence")
            archive = json.loads(raw_archive)
            recall = json.loads(raw_recall)
            obj, placement = archive["object"], archive["placement"]
            key = corpus.key(ordinal)
            if (archive["ordinal"] != ordinal or archive["key"] != key or archive["corpus_id"] != corpus.identity
                    or archive["volume"] != volume or placement["state"] != "COMMITTED"
                    or f'"{obj["etag"]}"' != archive["etag"]
                    or obj["size"] != corpus.length(ordinal)):
                raise ValueError(f"invalid archive evidence at ordinal {ordinal}")
            expected = recall_evidence(corpus, ordinal, key, obj, placement, archive["volume"],
                                       sha256(raw_archive), obj["size"], obj["sha256"])
            if recall != expected:
                raise ValueError(f"recall evidence does not match archive at ordinal {ordinal}")
            size += recall["size"]
            count += 1
            aggregate.update(recall["size"].to_bytes(8, "big") + bytes.fromhex(recall["sha256"]))
            archive_digest.update(raw_archive)
            recall_digest.update(raw_recall)
    if ((count, size, aggregate.hexdigest()) !=
            (result["verified_objects"], result["verified_bytes"], result["ordered_readback_sha256"])
            or (count, size) != (corpus.count, corpus.total_bytes)):
        raise ValueError("persisted receipts do not cover the verified corpus")
    return {"archive_receipts_sha256": archive_digest.hexdigest(),
            "recall_receipts_sha256": recall_digest.hexdigest()}


def recall_evidence(corpus, ordinal, key, obj, location, volume, archive_digest, length, digest):
    return {"ordinal": ordinal, "key": key, "corpus_id": corpus.identity, "object_id": obj["id"],
            "attempt": location["attempt"], "volume": volume, "etag": f'"{obj["etag"]}"', "size": length,
            "sha256": digest, "archive_receipt_sha256": archive_digest, "cold_get_denied": True}


def media_identity(corpus, tape):
    identity = {"corpus_id": corpus.identity, "media": "ltfs" if tape else "simulated",
                "volume": tape.barcode if tape else "mock"}
    if tape:
        identity.update({"drive_wwid": tape.drive_wwid, "changer_wwid": tape.changer_wwid, "slot": tape.slot})
    return identity


def media_phase(path, phase, corpus, tape, *, mount=None, archive_sha=None, recall_sha=None):
    row = {"phase": phase, **media_identity(corpus, tape)}
    if archive_sha is not None:
        row["archive_receipts_sha256"] = archive_sha
    if recall_sha is not None:
        row["recall_receipts_sha256"] = recall_sha
    if tape:
        if mount is None:
            row["home_inventory"] = tape.verify_at_home()
        else:
            row["mount"] = str(mount)
    with path.open("a", encoding="utf-8", newline="\n") as journal:
        persist_receipt(journal, row)
    sync_directory(path.parent)


def verify_media_phases(path, corpus, tape, evidence):
    archive = {"archive_receipts_sha256": evidence["archive_receipts_sha256"]}
    checkpoints = (
        ("archive_open", "write", {}),
        ("archive_released", None, archive),
        ("recall_open", "read", archive),
        ("recall_released", None, evidence),
    )
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for phase, mount_type, receipts in checkpoints:
            raw = source.readline()
            if not raw.endswith(b"\n"):
                raise ValueError(f"incomplete media evidence for {phase}")
            row = json.loads(raw)
            expected = {"phase": phase, **media_identity(corpus, tape), **receipts}
            if tape and mount_type:
                expected["mount"] = str(tape.work / f"{mount_type}-mount" / tape.barcode)
            elif tape:
                inventory = row.pop("home_inventory", None)
                if (not isinstance(inventory, str) or not cartridge_at_home(inventory, tape.slot, tape.barcode)
                        or re.search(r"^Data Transfer Element 0:Empty\s*$", inventory, re.M) is None):
                    raise ValueError(f"test cartridge or empty drive unverified at {phase}")
            if row != expected:
                raise ValueError(f"media evidence identity, sequence or receipt mismatch at {phase}")
            digest.update(raw)
        if source.read(1):
            raise ValueError("unexpected extra media phase evidence")
    return digest.hexdigest()


def archive_corpus(flow, client, media, corpus, sync, receipts):
    archived = {}
    parts_retired = 0
    for ordinal in range(corpus.count):
        key = corpus.key(ordinal)
        request = {"Bucket": BUCKET, "Key": key}
        require_scratch(flow.work, scratch_budget(corpus.length(ordinal)))
        etag, upload_id, selected = upload(client, request, corpus, ordinal)
        assert client.head_object(**request)["ContentLength"] == corpus.length(ordinal)
        obj, pending, _ = flow.state(key)
        assert pending["state"] == "PENDING"
        flow.archive(key, media, sync)
        object_after_archive, location, _ = flow.state(key)
        assert object_after_archive == obj and location["state"] == "COMMITTED"
        archive_digest = persist_receipt(receipts, {
            "ordinal": ordinal, "key": key, "corpus_id": corpus.identity, "object": obj, "placement": location,
            "volume": flow.volume, "etag": etag, "upload_id": upload_id, "part_count": len(selected),
        })
        archived[key] = (obj, location, etag, archive_digest)
        parts_retired += retire_fixture_sources(flow, key, obj, location, upload_id, selected)
        print(f"Archived object {ordinal + 1}/{corpus.count}: {obj['size']} bytes", file=sys.stderr)
    assert not list((flow.work / "staging").iterdir())
    assert not list(flow.parts.iterdir())
    assert len(flow.archive_events()) == len({obj["id"] for obj, _, _, _ in archived.values()}) == corpus.count
    return archived, parts_retired


def recall_corpus(flow, client, corpus, archived, io_timeout, receipts):
    now = flow.clock()
    flow.clock = lambda: now

    @contextmanager
    def readback(key):
        nonlocal now
        request = {"Bucket": BUCKET, "Key": key}
        obj, location, etag, _ = archived[key]
        require_scratch(flow.work, scratch_budget(obj["size"]))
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

    def record(ordinal, key, length, digest):
        obj, location, _, archive_digest = archived[key]
        if digest != obj["sha256"] or length != obj["size"]:
            raise ValueError(f"{key}: verified corpus does not match archived identity")
        persist_receipt(receipts, recall_evidence(corpus, ordinal, key, obj, location, flow.volume,
                                                 archive_digest, length, digest))

    result = at007_corpus.verify_readbacks(corpus, readback, record=record)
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
    phases = work / "media-phases.jsonl"
    flow = Multipart(db, work, volume=volume, **limits)
    with tape.mounted(read_only=False) if tape else nullcontext(media) as target:
        media_phase(phases, "archive_open", corpus, tape, mount=target)
        with gateway(flow, auth, MultipartHandler) as endpoint, closing(acceptance.sdk(endpoint, auth, read_timeout=io_timeout)) as client:
            with (work / "archived.jsonl").open("x") as receipts:
                sync_directory(work)
                archived, parts_retired = archive_corpus(
                    flow, client, target, corpus, tape.sync if tape else lambda: sync_media(media), receipts,
                )

    archive_sha = receipt_file_digest(work / "archived.jsonl")
    media_phase(phases, "archive_released", corpus, tape, archive_sha=archive_sha)
    flow = Multipart(db, work, volume=volume, **limits)
    with tape.mounted(read_only=True) if tape else nullcontext(media) as target:
        media_phase(phases, "recall_open", corpus, tape, mount=target, archive_sha=archive_sha)
        flow.restore_volume = target
        flow.restore_gate.set()
        with gateway(flow, auth, MultipartHandler) as endpoint, closing(acceptance.sdk(endpoint, auth, read_timeout=io_timeout)) as client:
            with (work / "recalled.jsonl").open("x") as receipts:
                sync_directory(work)
                result = recall_corpus(flow, client, corpus, archived, io_timeout, receipts)
    recall_sha = receipt_file_digest(work / "recalled.jsonl")
    media_phase(phases, "recall_released", corpus, tape, archive_sha=archive_sha, recall_sha=recall_sha)
    evidence = verify_receipts(work, corpus, result, volume)
    media_sha = verify_media_phases(phases, corpus, tape, evidence)
    return {**result, **evidence, "media_phases_sha256": media_sha, "archive_events": len(archived), "fixture_parts_retired": parts_retired,
            "media": "ltfs" if tape else "simulated", "volume": volume}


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
        # Directory media retains one complete corpus. The real tape path
        # uses disk only for the active fixture object's bounded staging.
        needed = (0 if args.hardware else corpus.total_bytes) + scratch_budget(max(sizes))
        require_scratch(work, needed)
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
