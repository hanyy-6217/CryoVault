"""Validate a fresh local scheduler against an isolated native FDB catalog."""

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


def run_allocator(binary, run, label, snapshot, misclassified):
    fixture = run / f"{label}.json"
    fixture.write_text(json.dumps({"Catalog": json.loads(snapshot) if snapshot is not None else None,
                                   "Misclassified": misclassified}))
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
    content = json.dumps(CATALOG, sort_keys=True).encode()
    db[KEY] = content
    first = read_catalog(db)
    assert first == content
    outcomes = [run_allocator(binary, run, "baseline", first, False)]
    outcomes.append(run_allocator(binary, run, "contradictory_first_inventory", read_catalog(db), True))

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
    assert len({case["pid"] for case in outcomes}) == len(outcomes)
    return {"catalog_sha256": sha256(content).hexdigest(), "authority_outage_fdb_code": outage,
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
