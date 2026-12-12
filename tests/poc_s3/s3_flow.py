"""Bounded CV-010/S3 acceptance gateway for isolated FDB and one test volume."""

import base64
from contextlib import contextmanager, nullcontext
import datetime
import email.utils
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import re
import secrets
import threading
import time
from urllib.parse import unquote, urlsplit
from xml.etree import ElementTree

import botocore.auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
import fdb
import fdb.tuple as tuples

BUCKET = "cryovault-acceptance"
REGION = "us-east-1"
MAX_DATA = 32 * 1024 * 1024
ETAG = r'(?:W/)?"[\x21\x23-\x7e\x80-\xff]*"'
ETAG_LIST = re.compile(f"{ETAG}(?:[ \t]*,[ \t]*{ETAG})*")


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def encoded(item):
    return json.dumps(item, separators=(",", ":"), sort_keys=True).encode()


def save_exclusive(path, data, durable=False):
    with path.open("xb") as out:
        out.write(data)
        if durable:
            out.flush()
            os.fsync(out.fileno())
    if durable:
        descriptor = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)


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
        self.restore_volume = None
        self.restore_gate = threading.Event()
        self.restore_started = threading.Event()
        self.restore_thread = None

    def key(self, *args):
        return tuples.pack(self.prefix + args)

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

    def publish_put(self, name, obj):
        tr = self.transaction()
        if tr[self.key("object", name)].value is not None:
            raise S3Error(409, "OperationAborted")
        tr[self.key("object", name)] = encoded(obj)
        tr[self.key("archive", obj["id"])] = encoded({"state": "PENDING"})
        tr.commit().wait()
        return obj

    def object_metadata(self, object_id, data, etag):
        return {"id": object_id, "size": len(data), "sha256": sha256(data),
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
        save_exclusive(volume_path / file_name, self.checked_bytes(source, obj))
        save_exclusive(volume_path / (file_name + ".manifest"), payload)
        sync()
        # A successful sync response alone does not check the bytes written
        # for this Attempt. This same-mount read verifies content, while
        # crash durability requires separate remount and power-loss evidence.
        self.checked_candidate(volume_path, obj, location)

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
        with path.open("rb") as source:
            contents = source.read(MAX_DATA + 1)
        if len(contents) != obj["size"] or sha256(contents) != obj["sha256"]:
            raise S3Error(503, "ServiceUnavailable")
        return contents

    def checked_candidate(self, directory, obj, location):
        name = location["name"]
        expected = self.descriptor(obj, location)
        with (directory / (name + ".manifest")).open("rb") as manifest:
            if manifest.read(len(expected) + 1) != expected:
                raise RuntimeError("tape manifest mismatch")
        return self.checked_bytes(directory / name, obj)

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
        if current["state"] == "RUNNING":
            raise S3Error(409, "RestoreAlreadyInProgress")
        if current["state"] == "READY" and current["expires"] > self.clock():
            return 200
        job = {"id": secrets.token_hex(16), "state": "RUNNING"}
        with self.admit_restore(obj, job):
            tr[self.key("restore", obj["id"])] = encoded(job)
            tr.commit().wait()
        self.restore_thread = threading.Thread(target=self.restore, args=(obj, archive, job, days))
        self.restore_thread.start()
        return 202

    def admit_restore(self, obj, job):
        return nullcontext()

    def materialize_restore(self, obj, archive, job):
        raw = self.checked_candidate(self.restore_volume, obj, archive)
        save_exclusive(self.work / "restore" / job["id"], raw, durable=True)

    def restore(self, obj, archive, job, days):
        self.restore_started.set()
        result = {"state": "FAILED"}
        try:
            if not self.restore_gate.wait(30):
                raise RuntimeError("acceptance barrier timed out")
            self.materialize_restore(obj, archive, job)
            result = {**job, "state": "READY", "expires": self.clock() + days * 86400}
        except (OSError, RuntimeError, S3Error) as error:
            print(f"Restore failed: {error}", flush=True)
        tr = self.transaction()
        if tr[self.key("restore", obj["id"])].value == encoded(job):
            tr[self.key("restore", obj["id"])] = encoded(result)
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
    provided_hash = handler.headers.get("x-amz-content-sha256", "")
    if not hmac.compare_digest(provided_hash, sha256(body)):
        raise S3Error(400, "BadDigest")
    checksum = handler.headers.get("x-amz-checksum-sha256")
    if checksum and not hmac.compare_digest(checksum, base64.b64encode(hashlib.sha256(body).digest()).decode()):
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

    def reply(self, status, body=b"", headers=None):
        self.send_response(status)
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        send_body = self.command != "HEAD" and status != 304
        if send_body:
            self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if send_body:
            self.wfile.write(body)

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
        except (OSError, fdb.FDBError):
            self.reply(503, b"<Error><Code>ServiceUnavailable</Code></Error>")

    def request_target(self, signer):
        url = urlsplit(self.path)
        parts = url.path.split("/", 2)
        if len(parts) < 2:
            raise S3Error(404, "NoSuchBucket")
        flow = self.select_bucket(parts[1], signer)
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
        data = flow.checked_bytes(path, obj)
        if bounds:
            first, last = bounds
            headers["Content-Range"] = f"bytes {first}-{last}/{obj['size']}"
            self.reply(206, data[first:last + 1], headers)
        else:
            self.reply(200, data, headers)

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
def gateway(flow, credentials, handler=Handler, *, configure=None):
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        server.expected_host = f"127.0.0.1:{server.server_port}"
        server.url = f"http://{server.expected_host}"
        server.flow = flow
        server.credentials = Credentials(*credentials)
        if configure is not None:
            configure(server)
        worker = threading.Thread(target=server.serve_forever)
        worker.start()
        try:
            yield server.url
        finally:
            server.shutdown()
            worker.join()
            flow.restore_gate.set()
            if flow.restore_thread:
                flow.restore_thread.join()
