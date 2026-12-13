"""AT-032: verify local PUT durability and native unknown commits against GC."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from hashlib import md5
import json
from pathlib import Path
import re
import secrets
import subprocess
import sys
import tempfile
from threading import Event

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import commit, expect_conflict, local_cluster
from tests.poc_s3.acceptance import expect_error, sdk
from tests.poc_s3.s3_flow import BUCKET, Flow, S3Error, encoded, gateway, save_exclusive, sha256

TRIALS = 160
MAX_BATCHES = 4
UNKNOWN = 1021


class Uploads(Flow):
    """Fixture keys name one intent. No retry identity is added to the S3 API."""

    def __init__(self, db, work, *, label="at032-native"):
        super().__init__(db, work, label, "NO-MEDIA", clock=lambda: 1_800_000_000)

    def fixture_object(self, name, payload):
        return self.object_metadata(sha256(name.encode()), payload, md5(payload, usedforsecurity=False).hexdigest())

    def path_for(self, name):
        return self.work / "staging" / sha256(name.encode())

    def reserve_intent(self, name, obj):
        tr = self.transaction()
        intent = self.key("upload-intent", name)
        existing = tr[intent].value
        if existing is None:
            tr[intent] = encoded(obj)
            commit(tr)
        elif existing != encoded(obj):
            raise S3Error(409, "OperationAborted")

    def reserve_and_flush(self, name, payload):
        obj = self.fixture_object(name, payload)
        self.reserve_intent(name, obj)
        path = self.path_for(name)
        try:
            save_exclusive(path, payload, durable=True)
        except FileExistsError:
            self.checked_bytes(path, obj)
        assert self.checked_bytes(path, obj) == payload
        return obj

    def prepare_accept(self, name, obj):
        # Local readback and durability checks precede this short transaction.
        tr = self.transaction()
        receipt = self.key("put-receipt", name)
        old = tr[receipt].value
        if tr[self.key("upload-intent", name)].value != encoded(obj) or tr[self.key("sweep-claim", name)].value is not None:
            raise S3Error(409, "OperationAborted")
        object_key = self.key("object", name)
        archive_key = self.key("archive", obj["id"])
        stage_ref = self.key("stage-ref", name)
        archive = encoded({"state": "PENDING"})
        ref = obj["id"].encode()
        if old is not None:
            if (old != encoded(obj) or tr[object_key].value != old or
                    tr[archive_key].value != archive or tr[stage_ref].value != ref):
                raise S3Error(409, "OperationAborted")
            return None
        if any(tr[key].value is not None for key in (object_key, archive_key, stage_ref)):
            raise S3Error(409, "OperationAborted")
        tr[receipt] = encoded(obj)
        tr[object_key] = encoded(obj)
        tr[archive_key] = archive
        tr[stage_ref] = ref
        return tr

    def put(self, name, data):
        obj = self.reserve_and_flush(name, data)
        pending = self.prepare_accept(name, obj)
        if pending is not None:
            commit(pending)
        return obj

    def abandon(self, name, obj):
        tr = self.transaction()
        intent = self.key("upload-intent", name)
        assert tr[intent].value == encoded(obj)
        assert tr[self.key("put-receipt", name)].value is None
        tr[intent] = b"ABANDONED"
        return tr

    def prepare_sweep(self, name):
        tr = self.transaction()
        if (tr[self.key("upload-intent", name)].value != b"ABANDONED" or
                tr[self.key("put-receipt", name)].value is not None or
                tr[self.key("stage-ref", name)].value is not None or
                tr[self.key("object", name)].value is not None):
            return None
        sweep = self.key("sweep-claim", name)
        if tr[sweep].value is not None:
            return None
        tr[sweep] = b"EXPLICITLY_ABANDONED"
        return tr

    def observed(self, name, obj):
        tr = self.transaction()
        return tuple(tr[key].value for key in (self.key("put-receipt", name), self.key("object", name),
                                                self.key("archive", obj["id"]), self.key("stage-ref", name)))


def sample(index):
    return f"put-{index:04d}", f"durable payload {index} on the test spool".encode() * 20


def native_client(cluster, work, start):
    if not re.fullmatch(r"cryovault:poc4@127\.0\.0\.1:\d+\n", cluster.read_text()) or not work.is_dir():
        raise ValueError("expected a disposable loopback cluster and its test directory")
    fdb.options.set_client_buggify_section_activated_probability(100)
    fdb.options.set_client_buggify_section_fired_probability(25)
    fdb.options.set_client_buggify_enable()
    flow = Uploads(fdb.open(str(cluster)), work)
    errors = {}
    for index in range(start, start + TRIALS):
        name, data = sample(index)
        obj = flow.fixture_object(name, data)
        assert flow.checked_bytes(flow.path_for(name), obj) == data
        try:
            commit(flow.prepare_accept(name, obj))
        except fdb.FDBError as error:
            errors[index] = error.code
    print(json.dumps(errors))


def collect_contenders(flow, name):
    assert flow.prepare_sweep(name) is None


def verify_native(flow, cluster):
    seen = {"committed": 0, "missing": 0}
    selected = {}
    sweeps = 0
    with ThreadPoolExecutor(max_workers=1) as sweeper:
        for batch in range(MAX_BATCHES):
            start = batch * TRIALS
            for index in range(start, start + TRIALS):
                name, data = sample(index)
                flow.reserve_and_flush(name, data)
            child = [sys.executable, "-m", __spec__.name, str(cluster), str(flow.work), "--native-start", str(start)]
            stop = Event()
            active = Event()
            collector = sweeper.submit(sweep_batch, flow, start, stop, active)
            try:
                assert active.wait(8), "collector did not start"
                raw = subprocess.check_output(child, text=True, timeout=90)
            finally:
                stop.set()
            sweeps += collector.result(timeout=25)
            for index, code in json.loads(raw).items():
                if code != UNKNOWN:
                    continue
                name, data = sample(int(index))
                obj = flow.fixture_object(name, data)
                durable = (encoded(obj), encoded(obj), encoded({"state": "PENDING"}), obj["id"].encode())
                observed = flow.observed(name, obj)
                assert observed in (durable, (None,) * 4), observed
                verdict = "committed" if observed == durable else "missing"
                seen[verdict] += 1
                selected.setdefault(verdict, (name, data))
                collect_contenders(flow, name)
                assert flow.path_for(name).read_bytes() == data
            if all(seen.values()):
                break
    assert all(seen.values()), seen
    assert sweeps >= (batch + 1) * TRIALS
    print(f"AT-032 native {UNKNOWN}: {seen} over {(batch + 1) * TRIALS} attempts; {sweeps} denied sweeps", flush=True)
    return selected


def sweep_batch(flow, start, stop, active):
    examined = 0
    while not stop.is_set():
        for index in range(start, start + TRIALS):
            collect_contenders(flow, sample(index)[0])
        examined += TRIALS
        active.set()
    return examined


def exercise(flow, cluster):
    selected = verify_native(flow, cluster)
    auth = ("acceptance", secrets.token_hex(32))
    with gateway(flow, auth) as endpoint:
        client = sdk(endpoint, auth)
        for name, data in selected.values():
            args = {"Bucket": BUCKET, "Key": name}
            first = client.put_object(**args, Body=data)["ETag"]
            assert client.put_object(**args, Body=data)["ETag"] == first
            expect_error("OperationAborted", lambda: client.put_object(**args, Body=b"different body"))
            with closing(client.get_object(**args)["Body"]) as result:
                assert result.read() == data
            assert flow.prepare_sweep(name) is None
            obj = flow.fixture_object(name, data)
            assert flow.observed(name, obj) == (encoded(obj), encoded(obj), encoded({"state": "PENDING"}),
                                                obj["id"].encode())
    name, data = "explicitly-abandoned", b"exclusive synthetic fixture eligible for removal"
    obj = flow.reserve_and_flush(name, data)
    late = flow.prepare_accept(name, obj)
    commit(flow.abandon(name, obj))
    expect_conflict(late)
    commit(flow.prepare_sweep(name))
    assert flow.prepare_sweep(name) is None and flow.observed(name, obj) == (None,) * 4
    flow.path_for(name).unlink()
    for name, data in selected.values():
        assert flow.path_for(name).read_bytes() == data
    print("AT-032: signed PUT replay and GET verified both observed native outcomes; separate abandoned control removed", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    parser.add_argument("work", nargs="?", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--native-start", type=int, choices=range(0, MAX_BATCHES * TRIALS, TRIALS), help=argparse.SUPPRESS)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    fdb.api_version(740)
    if args.native_start is not None:
        if args.work is None:
            parser.error("native sample needs its fixture directory")
        native_client(args.release, args.work, args.native_start)
    else:
        with tempfile.TemporaryDirectory(prefix="cryo-native-put-") as directory:
            with local_cluster(args.release.resolve(), with_process=True, storage_engine="ssd") as (db, server):
                cluster = Path(server.args[server.args.index("-C") + 1])
                exercise(Uploads(db, Path(directory)), cluster)


if __name__ == "__main__":
    main()
