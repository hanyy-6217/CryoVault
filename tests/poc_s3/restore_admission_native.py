"""Check real FDB unknown commit results at the recall admission boundary."""

import argparse
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile

import fdb

from tests.poc4.fdb_probe import local_cluster
from tests.poc_s3.s3_flow import Flow, encoded, sha256

SAMPLES = 120
BATCHES = 4
FIXTURE_TIME = 1_800_000_000


def sample(flow, index):
    name = f"recall-{index:04d}"
    obj = flow.metadata_for_digest(name, 1, sha256(b"x"), "fixture")
    archive = {"state": "COMMITTED", "attempt": name, "name": f"{name}.bin"}
    key = flow.key("restore", obj["id"])
    intent = encoded({"state": "RUNNING", "id": f"{index:032x}", "source": archive,
                      "days": 3, "name": name, "volume": flow.volume})
    return name, obj, archive, key, intent


def native_client(cluster_path, work, first):
    if not re.fullmatch(r"cryovault:poc4@127\.0\.0\.1:\d+\n", cluster_path.read_text()):
        raise ValueError("expected a disposable loopback FoundationDB cluster")
    fdb.options.set_client_buggify_section_activated_probability(100)
    fdb.options.set_client_buggify_section_fired_probability(25)
    fdb.options.set_client_buggify_enable()
    flow = Flow(fdb.open(str(cluster_path)), work, "restore-native", "SIM-VOLUME", clock=lambda: FIXTURE_TIME)
    results = {}
    for index in range(first, first + SAMPLES):
        name, obj, archive, key, intent = sample(flow, index)
        tr = flow.transaction()
        try:
            assert flow.read_version(tr, name) == (obj, archive)
            assert tr[key].value is None
        except fdb.FDBError:
            # Only count errors returned from the actual commit attempt.
            continue
        flow.write_restore_admission(tr, obj, intent)
        try:
            flow.commit_restore_admission(tr)
        except fdb.FDBError as error:
            results[index] = error.code
    print(json.dumps(results))


def exercise(db, server, work):
    flow = Flow(db, work, "restore-native", "SIM-VOLUME", clock=lambda: FIXTURE_TIME)
    cluster = server.args[server.args.index("-C") + 1]
    observed = {"committed": 0, "pending": 0}
    for batch in range(BATCHES):
        first = batch * SAMPLES
        seed = flow.transaction()
        for index in range(first, first + SAMPLES):
            name, obj, archive, _, _ = sample(flow, index)
            seed[flow.key("object", name)] = encoded(obj)
            seed[flow.key("archive", obj["id"])] = encoded(archive)
            seed[flow.key("bnd", archive["attempt"])] = b"COMMITTED"
        seed.commit().wait()

        errors = subprocess.check_output([sys.executable, "-m", __spec__.name, cluster, str(work),
                                          "--native-first", str(first)], text=True, timeout=90)
        for index, code in json.loads(errors).items():
            if code != 1021:
                continue
            name, obj, archive, key, intent = sample(flow, int(index))
            state = db[key]
            assert state in (None, intent), state
            pending = flow.key("restore_pending", obj["id"])
            assert db[pending] == state
            observed["pending" if state is None else "committed"] += 1
            flow.recheck_restore_admission(name, (obj, archive), key, None, intent)
            assert db[key] == intent
            assert db[pending] == intent
            assert flow.state(name) == (obj, archive, json.loads(intent))
        if all(observed.values()):
            break
    assert all(observed.values()), observed
    print(f"Native recall admission 1021: {observed} across {(batch + 1) * SAMPLES} attempts; "
          "the original job was reconciled without rewriting its identity", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    parser.add_argument("work", type=Path, nargs="?")
    parser.add_argument("--native-first", type=int, choices=range(0, SAMPLES * BATCHES, SAMPLES))
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    fdb.api_version(740)
    if args.native_first is not None:
        if args.work is None:
            parser.error("the native client requires its existing test directory")
        native_client(args.release, args.work, args.native_first)
    else:
        with tempfile.TemporaryDirectory(prefix="cryo-recall-admission-") as work:
            with local_cluster(args.release.resolve(), with_process=True) as (db, server):
                exercise(db, server, Path(work))


if __name__ == "__main__":
    main()
