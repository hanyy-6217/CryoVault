"""P4-05: overlap signed version reads and overwrites with physical publication."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from hashlib import md5, sha256
import json
from pathlib import Path
from queue import SimpleQueue
import secrets
import tempfile
from threading import Barrier, Event

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import Probe, commit, local_cluster
from tests.poc_s3.acceptance import sdk
from tests.poc_s3.s3_flow import BUCKET, gateway, save_exclusive
from tests.poc_versions.s3_version_probe import DATA, VersionFlow, VersionHandler

REPEATS = 20


class PublishedVersions(VersionFlow):
    def __init__(self, db, work):
        super().__init__(db, work, "p4-signed-overwrite", "SIMULATED")
        self.media = work / "media"
        self.media.mkdir()
        self.attempts = {}
        self.paused_name = None

    def prepare_candidate(self, name, version, body):
        attempt = Probe(self.database, f"signed-{name}-v{version}", volumes=2)
        attempt.begin_attempt()
        attempt.prewrite(1)
        candidate = f"{name}-v{version}.bin"
        save_exclusive(self.media / candidate, body, durable=True)
        self.database[attempt.key("loc", b"A", 0)] = candidate.encode()
        self.attempts[name, version] = attempt
        return attempt

    def location(self, tr, name, version):
        attempt = self.attempts.get((name, version))
        if attempt is None:
            return None
        location, = attempt.locations_at(tr, (0,))
        return location.decode() if location is not None else None

    def read_payload(self, tr, name, version, blob):
        location = self.location(tr, name, version)
        if location is None:
            return super().read_payload(tr, name, version, blob)
        payload = (self.media / location).read_bytes()
        assert sha256(payload).hexdigest() == blob
        return payload

    def pause_current_reads(self, name):
        self.paused_name = name
        self.ready = Barrier(3, timeout=3)
        self.resume = Event()
        self.anchors = SimpleQueue()

    def read_at(self, tr, name, version=None):
        if self.paused_name == name and version is None:
            anchor = tr.get_read_version().wait()
            self.anchors.put(anchor)
            self.ready.wait()
            assert self.resume.wait(timeout=3)
        return super().read_at(tr, name, version)


def without_expect(request, **_kwargs):
    if "Expect" in request.headers:
        del request.headers["Expect"]


def signed_read(endpoint, auth, request, method, version, payload):
    with closing(sdk(endpoint, auth)) as client:
        return verify_s3(client, request, method, version, payload)


def verify_s3(client, request, method, version, payload):
    result = getattr(client, method)(**request)
    assert result["VersionId"] == version
    assert result["ContentLength"] == len(payload)
    assert result["ETag"] == '"' + md5(payload, usedforsecurity=False).hexdigest() + '"'
    if method == "get_object":
        with result["Body"] as stream:
            assert stream.read() == payload


def verify_locations(flow, name, versions, bodies, published):
    tr = flow.transaction()
    read_version = tr.get_read_version().wait()
    assert flow.read_at(tr, name, versions[-1]) == (DATA, versions[-1], bodies[-1])
    assert tr[flow.key("head", name)].value == versions[-1].encode()
    for version, data in zip(versions, bodies, strict=True):
        location = flow.location(tr, name, version)
        assert location == (f"{name}-v{version}.bin" if version in published else None)
        assert flow.read_at(tr, name, version) == (DATA, version, data)
    return read_version


def attempt_snapshot(attempt):
    span = tuples.range(attempt.prefix)
    return {row.key: row.value for row in attempt.db.get_range(span.start, span.stop)}


def exercise_order(flow, endpoint, auth, client, readers, name, reverse):
    request = {"Bucket": BUCKET, "Key": name}
    bodies = tuple(f"{name}/revision-{number}".encode() for number in (1, 2, 3))
    first_two = tuple(client.put_object(**request, Body=data)["VersionId"] for data in bodies[:2])
    assert first_two == ("1", "2")
    attempts = {version: flow.prepare_candidate(name, version, data)
                for version, data in zip(first_two, bodies[:2], strict=True)}
    verify_locations(flow, name, first_two, bodies[:2], ())
    prepared = {version: attempt.prepared_publish(b"A", 1) for version, attempt in attempts.items()}

    flow.pause_current_reads(name)
    inflight = [readers.submit(signed_read, endpoint, auth, request, method, "2", bodies[1])
                for method in ("head_object", "get_object")]
    published = []
    commit_versions = []
    try:
        flow.ready.wait()
        pinned = [flow.anchors.get_nowait() for _ in inflight]
        third = client.put_object(**request, Body=bodies[2])["VersionId"]
        assert third == "3"
        versions = first_two + (third,)
        attempts[third] = flow.prepare_candidate(name, third, bodies[2])
        prepared[third] = attempts[third].prepared_publish(b"A", 1)
        before = verify_locations(flow, name, versions, bodies, ())
        sequence = versions[::-1] if reverse else versions
        for version in sequence:
            attempt = attempts[version]
            original = attempt_snapshot(attempt)
            transaction = prepared[version]
            commit(transaction)
            committed = transaction.get_committed_version()
            published.append(version)
            commit_versions.append(committed)
            visible_at = verify_locations(flow, name, versions, bodies, published)
            assert before < committed <= visible_at
            assert max(pinned) < committed
            before = visible_at
            updated = attempt_snapshot(attempt)
            event, = attempt.events()
            changed = {key for key in original.keys() | updated.keys()
                       if original.get(key) != updated.get(key)}
            assert changed == {attempt.key("archive"), attempt.key("bnd", b"A"), event.key}
            verify_s3(client, {**request, "VersionId": version}, "get_object", version, bodies[int(version) - 1])
    finally:
        flow.resume.set()
        flow.ready.abort()
    for reader in inflight:
        reader.result(timeout=4)
    flow.paused_name = None

    for method in ("head_object", "get_object"):
        verify_s3(client, request, method, "3", bodies[2])
        for version, body in zip(versions, bodies, strict=True):
            verify_s3(client, {**request, "VersionId": version}, method, version, body)
    for version, committed in zip(published, commit_versions, strict=True):
        event, = attempts[version].events()
        stamp = tuples.unpack(event.key)[-2]
        assert event.value == b"A" and int.from_bytes(stamp.tr_version[:8], "big") == committed
        assert attempts[version].prepared_publish(b"A", 1) == b"A"
    return {"published_order": published, "pinned_reads": pinned, "commit_versions": commit_versions}


def run(db, work, repeats):
    flow = PublishedVersions(db, work)
    auth = ("p4-signed-versions", secrets.token_hex(32))
    with (gateway(flow, auth, VersionHandler) as endpoint, closing(sdk(endpoint, auth)) as client,
          ThreadPoolExecutor(max_workers=2) as readers):
        client.meta.events.register("before-sign.s3.PutObject", without_expect)
        for reverse, label in ((False, "old-first"), (True, "new-first")):
            for run_id in range(repeats):
                proof = exercise_order(flow, endpoint, auth, client, readers, f"{label}-{run_id:02d}", reverse)
                print(json.dumps({"case": label, "run": run_id, **proof}, sort_keys=True), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release_dir", type=Path)
    parser.add_argument("--repeats", type=int, default=REPEATS)
    args = parser.parse_args()
    if not __debug__ or not 1 <= args.repeats <= 50:
        parser.error("enabled assertions and 1 to 50 repetitions are required")
    fdb.api_version(740)
    with tempfile.TemporaryDirectory(prefix="cryo-signed-overwrite-") as directory:
        with local_cluster(args.release_dir.resolve()) as db:
            run(db, Path(directory), args.repeats)


if __name__ == "__main__":
    main()
