"""Validate scheduler bootstrap and catalog activation against isolated native FDB."""

import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import local_cluster

CATALOG = {"cleaner": "cleaning", "data": "data", "resident": "data"}
KEY = tuples.pack(("cartridge-catalog-bootstrap-poc", "fixture"))


def read_catalog(db):
    tr = db.create_transaction()
    tr.options.set_timeout(1800)
    return tr[KEY].value


def run_allocator(binary, run, label, snapshot, misclassified, next_snapshot=None, *, missing_health=False):
    fixture = run / f"{label}.json"
    input_data = json.loads(snapshot) if snapshot is not None else {"Revision": 0, "Catalog": None}
    input_data["Misclassified"] = misclassified
    input_data["MissingHealth"] = missing_health
    if next_snapshot is not None:
        next_record = json.loads(next_snapshot)
        input_data.update(NextCatalog=next_record["Catalog"], NextRevision=next_record["Revision"])
    fixture.write_text(json.dumps(input_data))
    env = {**os.environ, "CRYOVAULT_CARTRIDGE_CATALOG_TEST": str(fixture)}
    with subprocess.Popen([str(binary), "-test.run", "^TestCartridgeCatalogBootstrapProcess$", "-test.v"],
                          env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True) as process:
        try:
            stdout, _ = process.communicate(timeout=12)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
            raise
        assert process.returncode == 0 and "--- PASS: TestCartridgeCatalogBootstrapProcess" in stdout, stdout
        return {"case": label, "pid": process.pid, "exit_code": process.returncode}


def exercise(db, server, run, binary):
    content = json.dumps({"Catalog": CATALOG, "Revision": 3}, sort_keys=True).encode()
    db[KEY] = content
    first = read_catalog(db)
    assert first == content
    outcomes = [run_allocator(binary, run, "baseline", first, False)]
    outcomes.append(run_allocator(binary, run, "contradictory_first_inventory", read_catalog(db), True))
    outcomes.append(run_allocator(binary, run, "missing_first_tapealert", read_catalog(db), False, missing_health=True))

    # Only the fdbserver started by this fixture is paused.
    server.send_signal(signal.SIGSTOP)
    try:
        try:
            read_catalog(db)
        except fdb.FDBError as error:
            assert error.code == 1031, error
            outage = error.code
        else:
            raise AssertionError("paused catalog authority answered a fresh read")
        outcomes.append(run_allocator(binary, run, "unavailable_authority", None, True))
    finally:
        server.send_signal(signal.SIGCONT)
    recovered = read_catalog(db)
    assert recovered == content
    outcomes.append(run_allocator(binary, run, "recovered_authority", recovered, False))
    old_decision = db.create_transaction()
    old_decision.options.set_timeout(4000)
    assert old_decision[KEY].value == recovered
    old_decision[tuples.pack(("cartridge-catalog-bootstrap-poc", "old-decision"))] = b"fixture-only"
    next_catalog = {"cleaner": "cleaning", "resident": "data", "unlisted": "data"}
    next_content = json.dumps({"Catalog": next_catalog, "Revision": 4}, sort_keys=True).encode()
    db[KEY] = next_content
    try:
        old_decision.commit().wait()
    except fdb.FDBError as error:
        assert error.code == 1020, error
        stale_decision_code = error.code
    else:
        raise AssertionError("an old read point admitted a decision after catalog activation")
    verified_next = read_catalog(db)
    assert verified_next == next_content
    outcomes.append(run_allocator(binary, run, "catalog_activation", recovered, False, verified_next))
    assert len({case["pid"] for case in outcomes}) == len(outcomes)
    return {"catalog_sha256": sha256(content).hexdigest(), "authority_outage_fdb_code": outage,
            "activated_catalog_sha256": sha256(next_content).hexdigest(),
            "stale_decision_fdb_code": stale_decision_code,
            "allocator_processes": outcomes}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    parser.add_argument("scheduler_test", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("the probe requires enabled assertions")
    fdb.api_version(740)
    with (tempfile.TemporaryDirectory(prefix="cryovault-catalog-bootstrap-") as root,
          local_cluster(args.release.resolve(), with_process=True) as (db, server)):
        result = exercise(db, server, Path(root), args.scheduler_test.resolve())
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
