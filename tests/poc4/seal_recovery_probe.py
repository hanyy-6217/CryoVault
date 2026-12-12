"""P4-02/12 native unknown outcomes for batch prewrite and media seal."""

import argparse
import json
from pathlib import Path
import re
import subprocess
import sys

import fdb
import fdb.tuple as tuples

from tests.poc4.fault_probe import (
    PLAN, PREPARING, UNKNOWN, batch_keys, batch_status, expected_receipts, prepared_media_publish,
    seal, seal_proof, try_batch,
)
from tests.poc4.fdb_probe import CONFLICT, PENDING, SEALED, Probe, commit, expect_conflict, local_cluster

TRIALS = 160
ROUNDS = 5
PHASES = ("batch", "seal")


def receipts(probe):
    return expected_receipts(probe.transaction(), probe, b"A", 1)


def seed(probe, phase):
    probe.begin_attempt()
    tr = probe.transaction()
    tr[probe.key("bnd", b"A")] = PREPARING
    for volume in probe.volumes:
        tr[probe.key("fence", volume)] = f"volume/{volume}/owner/1".encode()
    commit(tr)
    if phase == "seal":
        for index, row in enumerate(PLAN):
            commit(try_batch(probe, b"A", 1, index, row))


def operation(probe, phase, evidence):
    if phase == "batch":
        return try_batch(probe, b"A", 1, 0, PLAN[0])
    return seal(probe, b"A", 1, evidence)


def observe(probe, phase, evidence):
    tr = probe.transaction()
    assert tr[probe.key("archive")].value == tuples.pack((PENDING, b"A", 1))
    bundle = tr[probe.key("bnd", b"A")].value
    if phase == "batch":
        assert bundle == PREPARING
        return batch_status(tr, probe, b"A", 0, PLAN[0])
    proof = tr[probe.key("seal-proof", b"A")].value
    fences = [tr[probe.key("sealed-fence", b"A", v)].value for v in probe.volumes]
    if bundle == PREPARING and proof is None and all(fence is None for fence in fences):
        return "missing"
    expected_fences = [evidence[v][3] for v in probe.volumes]
    if bundle == SEALED and proof == seal_proof(probe, evidence) and fences == expected_fences:
        return "confirmed"
    return "mismatch"


def fixture(db, phase, index):
    return Probe(db, f"native-seal-recovery-{phase}-{index:03d}", volumes=2)


def native_client(cluster_file, phase, start):
    if phase not in PHASES or start not in range(0, TRIALS * ROUNDS, TRIALS):
        raise ValueError("invalid native sample range")
    if not re.fullmatch(r"cryovault:poc4@127\.0\.0\.1:\d+\n", cluster_file.read_text()):
        raise ValueError("expected a disposable loopback-only cluster")
    fdb.api_version(740)
    fdb.options.set_client_buggify_section_activated_probability(100)
    fdb.options.set_client_buggify_section_fired_probability(25)
    fdb.options.set_client_buggify_enable()
    db = fdb.open(str(cluster_file))
    codes = {}
    for index in range(start, start + TRIALS):
        probe = fixture(db, phase, index)
        try:
            pending = operation(probe, phase, receipts(probe) if phase == "seal" else None)
            assert pending is not None and pending != "replayed"
            commit(pending)
        except fdb.FDBError as error:
            codes[index] = error.code
    print(json.dumps(codes))


def reconcile(probe, phase, evidence, status):
    if status == "missing":
        retry = operation(probe, phase, evidence)
        try:
            if retry == "replayed" or retry is None:
                assert observe(probe, phase, evidence) == "confirmed"
            else:
                commit(retry)
        except fdb.FDBError as error:
            assert error.code == CONFLICT
    assert observe(probe, phase, evidence) == "confirmed"
    assert not probe.events()
    if phase == "batch":
        assert operation(probe, phase, evidence) == "replayed"
        assert try_batch(probe, b"A", 1, 0, PLAN[1]) is None
        assert seal(probe, b"A", 1, evidence) is None
        commit(try_batch(probe, b"A", 1, 1, PLAN[1]))
        commit(seal(probe, b"A", 1, evidence))
    assert observe(probe, "seal", evidence) == "confirmed"
    changed = {**evidence, 1: evidence[1][:-1] + (0,)}
    assert observe(probe, "seal", changed) == "mismatch"
    # A repeat neither changes seal evidence nor creates a second seal.
    assert seal(probe, b"A", 1, evidence) is None
    assert try_batch(probe, b"A", 1, 0, PLAN[0]) is None
    commit(prepared_media_publish(probe, b"A", 1))
    assert prepared_media_publish(probe, b"A", 1) == b"A"
    assert [event.value for event in probe.events()] == [b"A"]


def native_unknown(db, cluster_file, phase):
    observed = {"confirmed": 0, "missing": 0}
    for start in range(0, TRIALS * ROUNDS, TRIALS):
        for index in range(start, start + TRIALS):
            seed(fixture(db, phase, index), phase)
        output = subprocess.check_output(
            [sys.executable, "-m", "tests.poc4.seal_recovery_probe", cluster_file,
             "--native-client", phase, "--start", str(start)], text=True, timeout=90,
        )
        for index, code in json.loads(output).items():
            if code != UNKNOWN:
                continue
            probe = fixture(db, phase, int(index))
            evidence = receipts(probe)
            observed_status = observe(probe, phase, evidence)
            assert observed_status in observed, observed_status
            observed[observed_status] += 1
            reconcile(probe, phase, evidence, observed_status)
        if all(observed.values()):
            break
    assert all(observed.values()), (phase, start + TRIALS, observed)
    return {"phase": phase, "attempts": start + TRIALS, "native_error": UNKNOWN, **observed}


def deterministic(db):
    for run in range(20):
        probe = Probe(db, f"seal-integrity-race-{run}", volumes=2)
        seed(probe, "batch")
        assert try_batch(probe, b"A", 1, -1, PLAN[-1]) is None
        assert try_batch(probe, b"A", 1, len(PLAN), PLAN[0]) is None
        good = receipts(probe)
        for index, row in enumerate(PLAN):
            commit(try_batch(probe, b"A", 1, index, row))
        for key in batch_keys(probe, b"A", 0, PLAN[0]):
            db[key] = b"damaged"
            assert try_batch(probe, b"A", 1, 0, PLAN[0]) is None
            assert seal(probe, b"A", 1, good) is None
            assert prepared_media_publish(probe, b"A", 1) is None
            db[key] = tuples.pack(PLAN[0])
        _, _, tape_index = batch_keys(probe, b"A", 0, PLAN[0])
        del db[tape_index]
        assert try_batch(probe, b"A", 1, 0, PLAN[0]) is None
        assert seal(probe, b"A", 1, good) is None
        db[tape_index] = tuples.pack(PLAN[0])
        assert seal(probe, b"A", 1, {**good, 2: good[0]}) is None
        pending = seal(probe, b"A", 1, good)
        db[probe.key("fence", 1)] = b"volume/1/owner/2"
        expect_conflict(pending)
        assert seal(probe, b"A", 1, good) is None
        current = receipts(probe)
        assert observe(probe, "seal", current) == "missing"
        commit(seal(probe, b"A", 1, current))
        assert observe(probe, "seal", current) == "confirmed"
        assert try_batch(probe, b"A", 1, 0, PLAN[0]) is None and not probe.events()
        proof_key = probe.key("seal-proof", b"A")
        db[proof_key] = seal_proof(probe, good)
        assert prepared_media_publish(probe, b"A", 1) is None
        db[proof_key] = seal_proof(probe, current)
        commit(prepared_media_publish(probe, b"A", 1))
        assert len(probe.events()) == 1
    return {"deterministic_cases": 20, "damaged_batch_shapes": 4, "fence_conflicts": 20}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release_dir", type=Path)
    parser.add_argument("--native-client", choices=PHASES, help=argparse.SUPPRESS)
    parser.add_argument("--start", type=int, default=0, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if not __debug__:
        parser.error("the probe requires enabled assertions")
    if args.native_client:
        native_client(args.release_dir, args.native_client, args.start)
        return
    fdb.api_version(740)
    with local_cluster(args.release_dir.resolve(), with_process=True) as (db, server):
        cluster_file = server.args[server.args.index("-C") + 1]
        print(json.dumps(deterministic(db), sort_keys=True), flush=True)
        for phase in PHASES:
            print(json.dumps(native_unknown(db, cluster_file, phase), sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
