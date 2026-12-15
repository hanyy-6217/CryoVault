"""Bounded CV-010/S3 acceptance gateway for isolated FDB and one test volume."""

import base64
from collections import Counter
from contextlib import contextmanager, nullcontext
import datetime
import email.utils
import fcntl
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import BytesIO
import json
import os
from pathlib import Path
import re
import secrets
import stat
import sys
import tempfile
import threading
import time
from urllib.parse import unquote, urlsplit
from xml.etree import ElementTree
import zlib

import botocore.auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
import fdb
import fdb.tuple as tuples

BUCKET = "cryovault-acceptance"
REGION = "us-east-1"
MAX_DATA = 32 * 1024 * 1024
COPY_BLOCK = 1024 * 1024
RESTORE_COMMIT_RECHECKS = 4
RESTORE_RECOVERY_PAGE = 16
UPLOAD_CHECKSUMS = {
    "crc32": lambda data: zlib.crc32(data).to_bytes(4, "big"),
    "md5": lambda data: hashlib.md5(data, usedforsecurity=False).digest(),
    "sha1": lambda data: hashlib.sha1(data, usedforsecurity=False).digest(),
    "sha256": lambda data: hashlib.sha256(data).digest(),
    "sha512": lambda data: hashlib.sha512(data).digest(),
}
ETAG = r'(?:W/)?"[\x21\x23-\x7e\x80-\xff]*"'
ETAG_LIST = re.compile(f"{ETAG}(?:[ \t]*,[ \t]*{ETAG})*")


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def encoded(item):
    return json.dumps(item, separators=(",", ":"), sort_keys=True).encode()


def listing_group(name, prefix, delimiter):
    if delimiter:
        leading, separator, _ = name[len(prefix):].partition(delimiter)
        if separator:
            return prefix + leading + separator
    return None


def sync_directory(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def save_exclusive(path, data, durable=False):
    with path.open("xb") as out:
        out.write(data)
        if durable:
            out.flush()
            os.fsync(out.fileno())
    if durable:
        sync_directory(path.parent)


def verified_stream(source, obj, target=None, combined_digest=None):
    digest = hashlib.sha256()
    remaining = obj["size"]
    while remaining:
        data = source.read(min(remaining, COPY_BLOCK))
        if not data:
            raise S3Error(503, "ServiceUnavailable")
        digest.update(data)
        if combined_digest is not None:
            combined_digest.update(data)
        if target is not None:
            target.write(data)
        remaining -= len(data)
    if source.read(1) or digest.hexdigest() != obj["sha256"]:
        raise S3Error(503, "ServiceUnavailable")


def copy_verified(source_path, target_path, obj, *, durable=False, verify_source_first=True):
    with source_path.open("rb") as source:
        # Check the source before creating the destination, including on LTFS.
        if verify_source_first:
            verified_stream(source, obj)
            source.seek(0)
        with target_path.open("xb") as target:
            verified_stream(source, obj, target)
            if durable:
                target.flush()
                os.fsync(target.fileno())
    if durable:
        sync_directory(target_path.parent)


class S3Error(Exception):
    def __init__(self, status, code):
        super().__init__(code)
        self.status = status
        self.code = code


class Flow:
    def __init__(self, database, work, run_id, volume, clock=time.time):
        self.database = database
        self.prefix = ("cryovault-s3-acceptance", run_id)
        self.tape_prefix = "cryovault-s3-poc-" + run_id
        self.volume = volume
        self.work = work
        self.clock = clock
        for name in ("staging", "restore"):
            (work / name).mkdir(exist_ok=True)
        self.restore_locks = work / "restore-dispatch"
        self.restore_locks.mkdir(mode=0o700, exist_ok=True)
        self.restore_volume = None
        self.restore_gate = threading.Event()
        self.restore_started = threading.Event()
        self.restore_thread = None

    def key(self, *args):
        return tuples.pack(self.prefix + args)

    def key_prefix_bounds(self, space, prefix):
        lower = self.key(space, prefix)[:-1]
        significant = lower.rstrip(b"\xff")
        upper = significant[:-1] + bytes((significant[-1] + 1,))
        return lower, upper

    def transaction(self):
        tr = self.database.create_transaction()
        tr.options.set_timeout(4000)
        return tr

    def put(self, name, data):
        # The test namespace is write-once. Concurrent requests have distinct local paths.
        object_id = secrets.token_hex(16)
        etag = hashlib.md5(data, usedforsecurity=False).hexdigest()
        obj = self.object_metadata(object_id, data, etag)
        save_exclusive(self.work / "staging" / object_id, data, durable=True)
        return self.publish_put(name, obj)

    def publish_put(self, name, obj, *, tr=None):
        if tr is None:
            tr = self.transaction()
        if tr[self.key("object", name)].value is not None:
            raise S3Error(409, "OperationAborted")
        tr[self.key("object", name)] = encoded(obj)
        tr[self.key("archive", obj["id"])] = encoded({"state": "PENDING"})
        tr.commit().wait()
        return obj

    def object_metadata(self, object_id, data, etag):
        return self.metadata_for_digest(object_id, len(data), sha256(data), etag)

    def metadata_for_digest(self, object_id, size, digest, etag):
        return {"id": object_id, "size": size, "sha256": digest,
                "etag": etag, "modified": int(self.clock())}

    def read_version(self, tr, name):
        data = tr[self.key("object", name)].value
        if data is None:
            raise S3Error(404, "NoSuchKey")
        obj = json.loads(data)
        archive = json.loads(tr[self.key("archive", obj["id"])].value)
        if archive["state"] == "COMMITTED":
            if tr[self.key("bnd", archive["attempt"])].value != b"COMMITTED":
                raise S3Error(503, "ServiceUnavailable")
        return obj, archive

    def archive(self, name, volume_path, sync):
        tr = self.transaction()
        obj, archive = self.read_version(tr, name)
        if archive["state"] == "COMMITTED":
            return
        if archive != {"state": "PENDING"}:
            raise RuntimeError("archive outcome needs reconciliation; retained source")
        # This ephemeral guard belongs to one bound test volume and one gateway run.
        # The harness checks device and volume identity before accepting a physical path.
        if tr[self.key("guard", self.volume)].value not in (None, b"ACTIVE"):
            raise RuntimeError("archive volume is not ACTIVE")
        tr[self.key("guard", self.volume)] = b"ACTIVE"
        attempt = secrets.token_hex(16)
        file_name = f"{self.tape_prefix}-{attempt}.bin"
        location = {"state": "WRITING", "attempt": attempt, "name": file_name}
        tr[self.key("archive", obj["id"])] = encoded(location)
        tr[self.key("bnd", attempt)] = b"PREPARING"
        tr[self.key("volume_ref", self.volume, attempt)] = b"HELD"
        tr.commit().wait()

        source = self.work / "staging" / obj["id"]
        payload = self.descriptor(obj, location)
        copy_verified(source, volume_path / file_name, obj)
        save_exclusive(volume_path / (file_name + ".manifest"), payload)
        sync()
        # A successful sync response alone does not check the bytes written
        # for this Attempt. This same-mount read verifies content, while
        # crash durability requires separate remount and power-loss evidence.
        with self.candidate_path(volume_path, obj, location).open("rb") as candidate:
            verified_stream(candidate, obj)

        seal = self.transaction()
        assert seal[self.key("archive", obj["id"])].value == encoded(location)
        assert seal[self.key("bnd", attempt)].value == b"PREPARING"
        assert seal[self.key("guard", self.volume)].value == b"ACTIVE"
        seal[self.key("candidate", attempt)] = hashlib.sha256(payload).digest()
        seal[self.key("bnd", attempt)] = b"SEALED"
        seal.commit().wait()

        publish = self.transaction()
        assert publish[self.key("archive", obj["id"])].value == encoded(location)
        assert publish[self.key("guard", self.volume)].value == b"ACTIVE"
        assert publish[self.key("bnd", attempt)].value == b"SEALED"
        assert publish[self.key("volume_ref", self.volume, attempt)].value == b"HELD"
        assert publish[self.key("candidate", attempt)].value == hashlib.sha256(payload).digest()
        publish[self.key("bnd", attempt)] = b"COMMITTED"
        publish[self.key("archive", obj["id"])] = encoded({**location, "state": "COMMITTED"})
        event_key = tuples.pack_with_versionstamp(
            self.prefix + ("archive_event", tuples.Versionstamp.incomplete(), obj["id"])
        )
        publish.set_versionstamped_key(event_key, encoded({"attempt": attempt, "volume": self.volume}))
        publish.commit().wait()

    def descriptor(self, obj, location):
        return encoded({"profile": "cryovault-s3-poc", "volume": self.volume, "object": obj,
                        "attempt": location["attempt"], "name": location["name"]})

    @staticmethod
    def checked_bytes(path, obj):
        if obj["size"] > MAX_DATA:
            raise S3Error(503, "ServiceUnavailable")
        with path.open("rb") as source, BytesIO() as buffered:
            verified_stream(source, obj, buffered)
            return buffered.getvalue()

    def candidate_path(self, directory, obj, location):
        name = location["name"]
        expected = self.descriptor(obj, location)
        with (directory / (name + ".manifest")).open("rb") as manifest:
            if manifest.read(len(expected) + 1) != expected:
                raise RuntimeError("tape manifest mismatch")
        return directory / name

    def checked_candidate(self, directory, obj, location):
        return self.checked_bytes(self.candidate_path(directory, obj, location), obj)

    def state(self, name):
        tr = self.transaction()
        obj, archive = self.read_version(tr, name)
        data = tr[self.key("restore", obj["id"])].value
        restore = json.loads(data) if data else {"state": "NONE"}
        if restore["state"] == "READY" and restore["expires"] <= self.clock():
            restore = {"state": "EXPIRED"}
        return obj, archive, restore

    def get(self, name):
        obj, archive, restore = self.state(name)
        return obj, self.checked_bytes(self.readable_path(obj, archive, restore), obj)

    def readable_path(self, obj, archive, restore):
        if archive["state"] != "COMMITTED":
            return self.work / "staging" / obj["id"]
        if restore["state"] != "READY":
            raise S3Error(403, "InvalidObjectState")
        return self.work / "restore" / restore["id"]

    def request_restore(self, name, days):
        tr = self.transaction()
        obj, archive = self.read_version(tr, name)
        if archive["state"] != "COMMITTED" or self.restore_volume is None:
            raise S3Error(403, "InvalidObjectState")
        data = tr[self.key("restore", obj["id"])].value
        current = json.loads(data) if data else {"state": "NONE"}
        key = self.key("restore", obj["id"])
        if current["state"] == "RUNNING":
            if current.get("source") == archive and self.start_restore(name, obj, archive, key, data, current):
                return 202
            raise S3Error(409, "RestoreAlreadyInProgress")
        if current["state"] == "READY" and current["expires"] > self.clock():
            return 200
        job = {"id": secrets.token_hex(16), "state": "RUNNING", "source": archive, "days": days,
               "name": name, "volume": self.volume}
        intent = encoded(job)
        with self.admit_restore(obj, job):
            self.write_restore_admission(tr, obj, intent)
            try:
                self.commit_restore_admission(tr)
            except fdb.FDBError as error:
                if error.code not in (1021, 1031):
                    raise
                self.recheck_restore_admission(name, (obj, archive), key, data, intent)
        self.start_restore(name, obj, archive, key, intent, job)
        return 202

    @staticmethod
    def valid_restore_identity(job):
        return (isinstance(job, dict) and isinstance(job.get("id"), str) and
                re.fullmatch(r"[a-f0-9]{32}", job["id"]) is not None and
                type(job.get("days")) is int and job["days"] >= 1)

    def try_restore_lock(self, job_id):
        # The lock belongs to this isolated local filesystem. Keep its directory
        # entry for the life of the fixture so contenders always open one inode.
        lock = os.open(self.restore_locks / job_id, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BaseException as error:
            os.close(lock)
            if isinstance(error, BlockingIOError):
                return None
            raise
        return lock

    def restore_source_bound(self, tr, archive):
        return (archive.get("state") == "COMMITTED" and
                tr[self.key("guard", self.volume)].value == b"ACTIVE" and
                tr[self.key("volume_ref", self.volume, archive["attempt"])].value == b"HELD")

    def restore_binding_matches(self, tr, name, obj, archive):
        try:
            return self.read_version(tr, name) == (obj, archive)
        except (KeyError, TypeError, ValueError, S3Error):
            return False

    def start_restore(self, name, obj, archive, key, intent, job, *, pending_key=None):
        if not self.valid_restore_identity(job):
            return None
        if job.get("name", name) != name or job.get("volume", self.volume) != self.volume:
            return None
        lock = self.try_restore_lock(job["id"])
        if lock is None:
            return None
        handed_off = False
        try:
            tr = self.transaction()
            if tr[key].value != intent or not self.restore_binding_matches(tr, name, obj, archive):
                return None
            if pending_key is not None and (tr[pending_key].value != intent or
                                            not self.restore_source_bound(tr, archive)):
                return None
            worker = threading.Thread(target=self.run_claimed_restore, args=(obj, archive, job, job["days"], lock))
            self.restore_thread = worker
            worker.start()
            handed_off = True
            return worker
        finally:
            if not handed_off:
                os.close(lock)

    def run_claimed_restore(self, obj, archive, job, days, lock):
        try:
            self.restore(obj, archive, job, days)
        finally:
            os.close(lock)

    def admit_restore(self, obj, job):
        return nullcontext()

    def write_restore_admission(self, tr, obj, intent):
        tr[self.key("restore", obj["id"])] = intent
        tr[self.key("restore_pending", obj["id"])] = intent

    def commit_restore_admission(self, tr):
        tr.commit().wait()

    def migrate_legacy_restore_page(self, after=None):
        """Enqueue recoverable legacy intents, one bounded namespace page at a time."""
        span = tuples.range(self.prefix + ("object",))
        if after is not None and not span.start <= after < span.stop:
            raise ValueError("legacy recall migration cursor is outside the object namespace")
        begin = span.start if after is None else fdb.KeySelector.first_greater_than(after)
        rows = list(self.transaction().get_range(begin, span.stop, limit=RESTORE_RECOVERY_PAGE))
        outcomes = Counter()
        for row in rows:
            parts = tuples.unpack(row.key)[len(self.prefix) + 1:]
            if len(parts) == 1 and isinstance(parts[0], str):
                outcomes[self.enqueue_legacy_restore(parts[0])] += 1
            else:
                outcomes["unverified"] += 1
        return (rows[-1].key if len(rows) == RESTORE_RECOVERY_PAGE else None), dict(outcomes)

    def enqueue_legacy_restore(self, name):
        try:
            tr = self.transaction()
            obj, archive = self.read_version(tr, name)
            key = self.key("restore", obj["id"])
            pending = self.key("restore_pending", obj["id"])
            prior = tr[key].value
            if prior is None:
                return "ignored"
            job = json.loads(prior)
            if not isinstance(job, dict) or job.get("state") != "RUNNING":
                return "ignored"
            if tr[pending].value is not None:
                return "indexed"
            if (not self.valid_restore_identity(job) or "name" in job or "volume" in job or
                    job.get("source") != archive or not self.restore_source_bound(tr, archive)):
                return "unverified"
        except (KeyError, TypeError, ValueError, S3Error):
            return "unverified"
        lock = self.try_restore_lock(job["id"])
        if lock is None:
            return "busy"
        try:
            tr = self.transaction()
            if (tr[key].value != prior or tr[pending].value is not None or
                    not self.restore_binding_matches(tr, name, obj, archive) or
                    not self.restore_source_bound(tr, archive)):
                return "changed"
            upgraded = encoded({**job, "name": name, "volume": self.volume})
            self.write_restore_admission(tr, obj, upgraded)
            try:
                self.commit_restore_admission(tr)
            except fdb.FDBError as error:
                if error.code == 1020:
                    return "changed"
                if error.code not in (1021, 1031):
                    raise
                tr = self.transaction()
                if tr[key].value != upgraded or tr[pending].value != upgraded:
                    raise
            return "enqueued"
        finally:
            os.close(lock)

    def recheck_restore_admission(self, name, source, key, previous, intent):
        for attempt in range(RESTORE_COMMIT_RECHECKS):
            tr = self.transaction()
            try:
                binding = self.read_version(tr, name)
            except S3Error as error:
                raise S3Error(503, "ServiceUnavailable") from error
            if binding != source:
                raise S3Error(503, "ServiceUnavailable")
            observed = tr[key].value
            if observed == intent:
                return
            if observed != previous or attempt == RESTORE_COMMIT_RECHECKS - 1:
                raise S3Error(503, "ServiceUnavailable")
            # Reading the original slot in this write transaction fences the
            # earlier attempt. The reservation and job identity are reused.
            self.write_restore_admission(tr, source[0], intent)
            try:
                self.commit_restore_admission(tr)
            except fdb.FDBError as error:
                if error.code not in (1020, 1021, 1031):
                    raise
            else:
                return

    def recover_pending_restores(self, stop):
        span = tuples.range(self.prefix + ("restore_pending",))
        begin = span.start
        while not stop.wait(0.05):
            if self.restore_volume is None:
                continue
            try:
                rows = list(self.transaction().get_range(begin, span.stop, limit=RESTORE_RECOVERY_PAGE))
                for row in rows:
                    if stop.is_set():
                        return
                    worker = self.resume_pending_restore(row)
                    if worker is not None:
                        worker.join()
                    begin = fdb.KeySelector.first_greater_than(row.key)
                if len(rows) < RESTORE_RECOVERY_PAGE:
                    begin = span.start
            except (fdb.FDBError, OSError) as error:
                print(f"Restore queue unavailable: {type(error).__name__}", flush=True)

    def resume_pending_restore(self, row):
        try:
            job = json.loads(row.value)
            if (not isinstance(job, dict) or job.get("state") != "RUNNING" or
                    job.get("volume") != self.volume or not isinstance(job.get("name"), str)):
                return None
            name = job["name"]
            obj, archive = self.read_version(self.transaction(), name)
            if (row.key != self.key("restore_pending", obj["id"]) or archive.get("state") != "COMMITTED" or
                    archive != job.get("source")):
                return None
        except (KeyError, TypeError, ValueError, S3Error):
            # Leave an unbound or unreadable entry for reconciliation.
            return None
        return self.start_restore(name, obj, archive, self.key("restore", obj["id"]), row.value, job,
                                  pending_key=row.key)

    def materialize_restore(self, obj, archive, job):
        source = self.candidate_path(self.restore_volume, obj, archive)
        restore_dir = self.work / "restore"
        with tempfile.TemporaryDirectory(prefix=".recall-", dir=restore_dir) as scratch:
            candidate = Path(scratch) / "payload"
            copy_verified(source, candidate, obj, durable=True, verify_source_first=False)
            os.link(candidate, restore_dir / job["id"])
            sync_directory(restore_dir)

    def ensure_restore_payload(self, obj, archive, job):
        restore_dir = self.work / "restore"
        try:
            descriptor = os.open(restore_dir / job["id"], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        except FileNotFoundError:
            self.materialize_restore(obj, archive, job)
            return
        with os.fdopen(descriptor, "rb") as source:
            if not stat.S_ISREG(os.fstat(source.fileno()).st_mode):
                raise S3Error(503, "ServiceUnavailable")
            verified_stream(source, obj)
        # A predecessor may have stopped after linking the verified payload
        # and before syncing the directory entry.
        sync_directory(restore_dir)

    def restore(self, obj, archive, job, days):
        self.restore_started.set()
        result = {"state": "FAILED"}
        try:
            if not self.restore_gate.wait(30):
                raise RuntimeError("acceptance barrier timed out")
            self.ensure_restore_payload(obj, archive, job)
            result = {"id": job["id"], "state": "READY", "expires": self.clock() + days * 86400}
        except (OSError, RuntimeError, S3Error) as error:
            print(f"Restore failed: {error}", flush=True)
        try:
            self.publish_restore_result(obj, archive, encoded(job), encoded(result))
        except fdb.FDBError as error:
            print(f"Restore result unavailable: FDBError {error.code}", flush=True)

    def publish_restore_result(self, obj, archive, intent, result):
        key = self.key("restore", obj["id"])
        pending_key = self.key("restore_pending", obj["id"])
        for attempt in range(RESTORE_COMMIT_RECHECKS):
            final_check = attempt == RESTORE_COMMIT_RECHECKS - 1
            try:
                tr = self.transaction()
                # A completed or replaced slot ends this worker's write authority.
                if tr[key].value != intent:
                    return
                if (tr[self.key("archive", obj["id"])].value != encoded(archive) or
                        tr[self.key("bnd", archive["attempt"])].value != b"COMMITTED"):
                    return
                if final_check:
                    raise fdb.FDBError(1021)
                tr[key] = result
                if tr[pending_key].value == intent:
                    del tr[pending_key]
                self.commit_restore_result(tr)
            except fdb.FDBError as error:
                # Authority reads can expire too. Use a fresh transaction to
                # recheck the same task and location without repeating media I/O.
                if final_check or error.code not in (1007, 1009, 1020, 1021, 1031):
                    raise
            else:
                return

    def commit_restore_result(self, tr):
        tr.commit().wait()

    def archive_events(self):
        keys = tuples.range(self.prefix + ("archive_event",))
        return list(self.database.get_range(keys.start, keys.stop))


def authenticate(handler, body):
    if handler.headers.get("Host") != handler.server.expected_host:
        raise S3Error(403, "AccessDenied")
    verify_payload(handler, body)
    return authenticate_headers(handler)


def verify_payload(handler, body):
    headers = handler.headers
    provided_hash = headers.get_all("x-amz-content-sha256", [])
    payload_sha = hashlib.sha256(body)
    if len(provided_hash) != 1 or not hmac.compare_digest(
            provided_hash[0].encode("latin-1"), payload_sha.hexdigest().encode("ascii")):
        raise S3Error(400, "BadDigest")
    if handler.command == "PUT":
        verify_upload_checksums(headers, body, payload_sha.digest())
    else:
        checksum = headers.get("x-amz-checksum-sha256")
        if checksum and not hmac.compare_digest(checksum.encode("latin-1"), base64.b64encode(payload_sha.digest())):
            raise S3Error(400, "BadDigest")


def verify_upload_checksums(headers, body, payload_digest):
    prefix = "x-amz-checksum-"
    algorithms = {name.lower().removeprefix(prefix) for name in headers.keys()
                  if name.lower().startswith(prefix) and name.lower() != prefix + "type"}
    declared = headers.get_all("x-amz-sdk-checksum-algorithm", [])
    if declared and (len(declared) != 1 or declared[0].lower() not in algorithms):
        raise S3Error(400, "BadDigest")
    if algorithms - UPLOAD_CHECKSUMS.keys():
        raise S3Error(501, "NotImplemented")
    supplied = {prefix + name: name for name in algorithms}
    if headers.get_all("Content-MD5", []):
        supplied["Content-MD5"] = "md5"
    for name, algorithm in supplied.items():
        values = headers.get_all(name, [])
        expected = payload_digest if algorithm == "sha256" else UPLOAD_CHECKSUMS[algorithm](body)
        if len(values) != 1 or not hmac.compare_digest(values[0].encode("latin-1"), base64.b64encode(expected)):
            raise S3Error(400, "BadDigest")


def authenticate_headers(handler):
    if handler.headers.get("Host") != handler.server.expected_host:
        raise S3Error(403, "AccessDenied")
    supplied = handler.headers.get("Authorization", "")
    try:
        _, auth = supplied.split(" ", 1)
        fields = dict(field.strip().split("=", 1) for field in auth.split(","))
        access_key = fields["Credential"].split("/", 1)[0]
        credentials = handler.credentials_for(access_key)
        if credentials is None:
            raise ValueError("unknown signing identity")
        selected = fields["SignedHeaders"].split(";")
        if not set(("host", "x-amz-date", "x-amz-content-sha256")) <= set(selected):
            raise ValueError("missing mandatory signed header")
        headers = {name: handler.headers[name] for name in selected}
        timestamp = headers["x-amz-date"]
        received = datetime.datetime.strptime(timestamp, "%Y%m%dT%H%M%SZ").replace(
            tzinfo=datetime.timezone.utc
        )
        if abs(received.timestamp() - time.time()) > 300:
            raise ValueError("timestamp out of range")
        request = AWSRequest(method=handler.command, url=handler.server.url + handler.path, headers=headers)
        request.context["timestamp"] = timestamp
        signer = botocore.auth.S3SigV4Auth(credentials, "s3", REGION)
        canonical = signer.canonical_request(request)
        signature = signer.signature(signer.string_to_sign(request, canonical), request)
        expected = (f"AWS4-HMAC-SHA256 Credential={credentials.access_key}/"
                    f"{signer.credential_scope(request)}, SignedHeaders={';'.join(selected)}, Signature={signature}")
        if signer.signed_headers(signer.headers_to_sign(request)) != ";".join(selected):
            raise ValueError("invalid header ordering")
        if not hmac.compare_digest(supplied, expected):
            raise ValueError("signature mismatch")
    except (KeyError, ValueError, TypeError):
        raise S3Error(403, "SignatureDoesNotMatch") from None
    return credentials.access_key


def requested_range(header, size):
    match = re.fullmatch(r"bytes=([0-9]{0,20})-([0-9]{0,20})", header)
    if not match or not size or not any(match.groups()):
        raise S3Error(416, "InvalidRange")
    first, last = match.groups()
    if not first:
        suffix = int(last)
        if suffix == 0:
            raise S3Error(416, "InvalidRange")
        return max(0, size - suffix), size - 1
    start = int(first)
    end = min(int(last), size - 1) if last else size - 1
    if start > end:
        raise S3Error(416, "InvalidRange")
    return start, end


def matches_etag(values, etag, *, weak=False):
    raw = ",".join(values).strip()
    if raw == "*":
        return True
    if ETAG_LIST.fullmatch(raw) is None:
        raise S3Error(400, "InvalidArgument")
    return any((tag.removeprefix("W/") if weak else tag) == etag for tag in re.findall(ETAG, raw))


def date_condition(headers, name):
    values = headers.get_all(name, [])
    if len(values) != 1:
        return None
    try:
        timestamp = email.utils.parsedate_to_datetime(values[0])
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=datetime.timezone.utc)
        return int(timestamp.timestamp())
    except (ValueError, OverflowError, OSError):
        return None


def read_preconditions(headers, etag, modified):
    matches = headers.get_all("If-Match", [])
    if matches:
        if not matches_etag(matches, etag):
            raise S3Error(412, "PreconditionFailed")
    elif modified is not None:
        cutoff = date_condition(headers, "If-Unmodified-Since")
        if cutoff is not None and modified > cutoff:
            raise S3Error(412, "PreconditionFailed")

    none_matches = headers.get_all("If-None-Match", [])
    if none_matches:
        return not matches_etag(none_matches, etag, weak=True)
    if modified is None:
        return True
    cutoff = date_condition(headers, "If-Modified-Since")
    return cutoff is None or modified > cutoff


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        return

    def reply_headers(self, status, headers, content_length=None):
        self.send_response(status)
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        if content_length is not None:
            self.send_header("Content-Length", str(content_length))
        self.end_headers()

    def reply(self, status, body=b"", headers=None):
        send_body = self.command != "HEAD" and status != 304
        self.reply_headers(status, headers, len(body) if send_body else None)
        if send_body:
            self.wfile.write(body)

    def reply_file(self, source, obj, headers, bounds):
        verified_stream(source, obj)
        first, last = bounds if bounds else (0, obj["size"] - 1)
        source.seek(first)
        remaining = last - first + 1
        if bounds:
            headers["Content-Range"] = f"bytes {first}-{last}/{obj['size']}"
        self.reply_headers(206 if bounds else 200, headers, remaining)
        try:
            while remaining:
                data = source.read(min(remaining, COPY_BLOCK))
                if not data:
                    raise OSError("verified response source ended early")
                self.wfile.write(data)
                remaining -= len(data)
        except OSError:
            # The response has started. Closing makes a short read visible to
            # the client, without appending a second response to the body.
            self.close_connection = True

    def credentials_for(self, key):
        credentials = self.server.credentials
        return credentials if credentials.access_key == key else None

    def select_bucket(self, bucket, signer):
        if bucket != BUCKET:
            raise S3Error(404, "NoSuchBucket")
        return self.server.flow

    def read_body(self, length):
        body = self.rfile.read(length)
        if len(body) != length:
            raise S3Error(400, "IncompleteBody")
        return body

    @contextmanager
    def request_content(self, length):
        body = self.read_body(length)
        yield authenticate(self, body), body

    def serve(self):
        try:
            self.connection.settimeout(15)
            length = int(self.headers.get("Content-Length", "0"))
            limit = MAX_DATA if self.command == "PUT" else 8192
            if not 0 <= length <= limit or self.headers.get("Transfer-Encoding"):
                raise S3Error(400, "InvalidRequest")
            with self.request_content(length) as (signer, body):
                self.dispatch_signed(signer, body)
        except S3Error as error:
            response = f"<Error><Code>{error.code}</Code></Error>".encode()
            self.reply(error.status, response, {"Content-Type": "application/xml"})
        except (ValueError, ElementTree.ParseError):
            self.reply(400, b"<Error><Code>InvalidRequest</Code></Error>")
        except (OSError, fdb.FDBError) as error:
            code = error.code if isinstance(error, fdb.FDBError) else error.errno
            print(f"Acceptance request unavailable: {type(error).__name__} {code}", file=sys.stderr)
            self.reply(503, b"<Error><Code>ServiceUnavailable</Code></Error>")

    def request_target(self, signer):
        url = urlsplit(self.path)
        parts = url.path.split("/", 2)
        if len(parts) < 2:
            raise S3Error(404, "NoSuchBucket")
        flow = self.select_bucket(parts[1], signer)
        self.bucket_name = parts[1]
        if len(parts) == 2 or not parts[2]:
            return flow, None, url.query
        name = unquote(parts[2], errors="strict")
        if not name or len(name.encode()) > 1024:
            raise S3Error(400, "InvalidArgument")
        return flow, name, url.query

    def dispatch_signed(self, signer, body):
        self.flow, name, query = self.request_target(signer)
        if name is None:
            self.dispatch_bucket(query, body)
        else:
            self.dispatch(name, query, body)

    def dispatch_bucket(self, query, body):
        raise S3Error(405, "MethodNotAllowed")

    def read_object(self, name):
        flow = self.flow
        obj, archive, restore = flow.state(name)
        head = self.command == "HEAD"
        # A cold GET is ineligible to return a representation before applying
        # validators. HEAD uses metadata alone, including on archived objects.
        path = None if head else flow.readable_path(obj, archive, restore)
        etag = '"' + obj["etag"] + '"'
        modified = obj.get("modified")
        headers = {"ETag": etag}
        if modified is not None:
            headers["Last-Modified"] = email.utils.formatdate(modified, usegmt=True)
        if not read_preconditions(self.headers, etag, modified):
            self.reply(304, headers=headers)
            return

        headers["Accept-Ranges"] = "bytes"
        if archive["state"] == "COMMITTED":
            headers["x-amz-storage-class"] = "GLACIER"
            if restore["state"] == "RUNNING":
                headers["x-amz-restore"] = 'ongoing-request="true"'
            elif restore["state"] == "READY":
                expires = email.utils.formatdate(restore["expires"], usegmt=True)
                headers["x-amz-restore"] = f'ongoing-request="false", expiry-date="{expires}"'
        ranges = self.headers.get_all("Range", [])
        if len(ranges) > 1:
            raise S3Error(416, "InvalidRange")
        bounds = requested_range(ranges[0], obj["size"]) if ranges else None
        if head:
            length = bounds[1] - bounds[0] + 1 if bounds else obj["size"]
            headers["Content-Length"] = str(length)
            self.reply(200, headers=headers)
            return
        with path.open("rb") as source:
            self.reply_file(source, obj, headers, bounds)

    def dispatch(self, name, query, body):
        flow = self.flow
        if self.command == "POST" and query in ("restore", "restore="):
            if b"<!" in body:
                raise S3Error(400, "MalformedXML")
            root = ElementTree.fromstring(body)
            days = int(root.findtext("{*}Days") or root.findtext("Days") or "0")
            if root.tag.split("}")[-1] != "RestoreRequest" or not 1 <= days <= 7:
                raise S3Error(400, "InvalidArgument")
            self.reply(flow.request_restore(name, days))
            return
        if query:
            raise S3Error(400, "InvalidRequest")
        if self.command == "PUT":
            obj = flow.put(name, body)
            self.reply(200, headers={"ETag": '"' + obj["etag"] + '"'})
        elif self.command in ("GET", "HEAD"):
            self.read_object(name)
        else:
            raise S3Error(405, "MethodNotAllowed")

    do_GET = do_HEAD = do_PUT = do_POST = serve


@contextmanager
def gateway(flow, credentials, handler=Handler, *, configure=None, recover_pending=False):
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        server.expected_host = f"127.0.0.1:{server.server_port}"
        server.url = f"http://{server.expected_host}"
        server.flow = flow
        server.credentials = Credentials(*credentials)
        if configure is not None:
            configure(server)
        worker = threading.Thread(target=server.serve_forever)
        worker.start()
        stop = threading.Event()
        recovery = None
        if recover_pending:
            recovery = threading.Thread(target=flow.recover_pending_restores, args=(stop,))
            recovery.start()
        try:
            yield server.url
        finally:
            stop.set()
            server.shutdown()
            worker.join()
            flow.restore_gate.set()
            if recovery is not None:
                recovery.join()
            if flow.restore_thread:
                flow.restore_thread.join()
