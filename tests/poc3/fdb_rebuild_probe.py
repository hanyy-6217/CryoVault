"""Measure FDB storage replacement separately from read/write recovery."""

import argparse
from contextlib import ExitStack
from hashlib import sha256, shake_256
from pathlib import Path
import subprocess
import tempfile
import time

import fdb

from tests.poc3.fdb_role_probe import (
    Process, Workload, data_state, exc_path, loopback_addresses, seconds,
    status, verify_acks, wait_baseline,
)
from tests.poc3.fdb_zone_probe import MINIMA

CLASSES = ("stateless", "log", "log", "commit_proxy", "grv_proxy", "resolution")
SIZE = 8192
BATCH = 48
STEADY_SAMPLES = 3


def sample_key(index):
    return f"rebalance-probe/{index:08d}".encode()


def sample_bytes(index):
    return shake_256(sample_key(index)).digest(SIZE)


def seed(db, rows):
    for first in range(0, rows, BATCH):
        tr = db.create_transaction()
        tr.options.set_timeout(5000)
        for index in range(first, min(first + BATCH, rows)):
            tr[sample_key(index)] = sample_bytes(index)
        tr.commit().wait()


def verify_seed(db, rows, stores=None):
    placement = sha256()
    expected_addresses = None if stores is None else sorted(address.encode() for address in stores)
    for first in range(0, rows, BATCH):
        tr = db.create_transaction()
        tr.options.set_timeout(5000)
        stop = min(first + BATCH, rows)
        expected = [(sample_key(index), sample_bytes(index)) for index in range(first, stop)]
        observed = [(row.key, row.value) for row in tr.get_range(sample_key(first), sample_key(stop))]
        assert observed == expected, f"seed range mismatch at {first}"
        if expected_addresses is not None:
            locations = [(key, fdb.locality.get_addresses_for_key(tr, key)) for key, _ in expected]
            for key, future in locations:
                addresses = sorted(future.wait())
                if addresses != expected_addresses:
                    raise AssertionError(f"seed placement mismatch for {key!r}: {addresses!r}")
                placement.update(b":".join((key, *addresses)) + b"\n")
    return placement.hexdigest() if stores is not None else None


def storage_report(cluster):
    result = {}
    for process in cluster.get("processes", {}).values():
        for role in process.get("roles", ()):
            if role.get("role") == "storage" and not role.get("tss"):
                result[process["address"]] = role.get("stored_bytes", 0)
    return result


def moving_bytes(cluster):
    moving = cluster.get("data", {}).get("moving_data", {})
    values = (moving.get("in_flight_bytes"), moving.get("in_queue_bytes"))
    return values if all(type(value) is int and value >= 0 for value in values) else None


def settled_distribution(cluster, observed, expected, smallest):
    state = data_state(cluster)
    return (cluster.get("database_available") is True and state.get("healthy") is True
            and type(state.get("min_replicas_remaining")) is int and state["min_replicas_remaining"] >= 3
            and moving_bytes(cluster) == (0, 0) and observed.keys() == set(expected)
            and all(type(value) is int and value >= smallest for value in observed.values()))


def wait_distribution(release, cluster_file, expected, smallest, wait):
    until = time.monotonic() + wait
    previous = {}
    moving_peak = 0
    consecutive = 0
    while time.monotonic() < until:
        cluster = status(release, cluster_file)
        observed = storage_report(cluster)
        if observed:
            previous = observed
        moving = moving_bytes(cluster)
        if moving is not None:
            moving_peak = max(moving_peak, sum(moving))
        # Losing telemetry also breaks the proof of continuous placement.
        consecutive = consecutive + 1 if settled_distribution(cluster, observed, expected, smallest) else 0
        if consecutive >= STEADY_SAMPLES:
            return time.monotonic(), observed, moving_peak
        time.sleep(0.4)
    raise TimeoutError(f"storage placement did not converge: expected={expected}, observed={previous}")


def availability_during_rebuild(acks, started, stopped, finished):
    confirmed = sorted(ack.acknowledged for ack in acks
                       if ack.started >= stopped and ack.acknowledged <= finished)
    points = [started, *confirmed, finished]
    return {"first_delay": confirmed[0] - started if confirmed else None, "post_fault_confirmed": len(confirmed),
            "longest_gap": max(end - start for start, end in zip(points, points[1:]))}


def exclude_failed(release, cluster_file, address):
    for attempt in range(3):
        result = subprocess.run([str(release / "fdbcli.x86_64"), "-C", str(cluster_file),
                                 "--exec", f"exclude failed no_wait {address}"],
                                capture_output=True, text=True, timeout=15)
        output = result.stdout + result.stderr
        if result.returncode == 0 and "ERROR" not in output:
            return time.monotonic()
        if "Could not calculate the impact" not in output or attempt == 2:
            raise RuntimeError(f"could not retire failed storage address: {output}")
        # The server may not yet have an up-to-date capacity sample. Keep
        # the normal protection checks and wait for the requested refresh.
        print("exclude_capacity_sample_unavailable; retrying after 30 s", flush=True)
        time.sleep(30)


def exercise(release, rows):
    with tempfile.TemporaryDirectory(prefix="cryovault-fdb-rebuild-") as work, ExitStack() as cleanup:
        root = Path(work)
        addresses = iter(loopback_addresses(4 * len(CLASSES) + 4))
        processes, stores, coordinators = [], [], []
        for zone in range(4):
            for cls in CLASSES:
                address = next(addresses)
                processes.append(Process(address, cls, root / f"process-{len(processes)}", zone))
                if cls == "stateless" and zone < 3:
                    coordinators.append(address)
            stores.append(Process(next(addresses), "storage", root / f"storage-{zone}", zone))
        cluster_file = root / "fdb.cluster"
        cluster_file.write_text(f"cryovault:poc3rebuild@{','.join(coordinators)}\n")

        def start(proc):
            proc.start(release, cluster_file)
            cleanup.callback(proc.close)

        initial = processes + stores[:3]
        for proc in initial:
            start(proc)
        subprocess.run([str(release / "fdbcli.x86_64"), "-C", str(cluster_file),
                        "--exec", "configure new triple ssd"], check=True, timeout=35)
        wait_baseline(release, cluster_file, initial, MINIMA)
        db = fdb.open(str(cluster_file))
        seed(db, rows)
        verify_seed(db, rows)
        payload_bytes = rows * SIZE
        # The native per-role byte count is estimated. The separate seed
        # readback checks every byte, and cluster health requires three live
        # replicas before any placement is reported as rebuilt.
        floor = payload_bytes * 9 // 10
        baseline_stores = [s.address for s in stores[:3]]
        _, before, _ = wait_distribution(release, cluster_file, baseline_stores, floor, 60)
        baseline_placement_digest = verify_seed(db, rows, baseline_stores)
        print(f"baseline_rows={rows} payload_bytes={payload_bytes} placed_storage_bytes={before}", flush=True)
        target, newcomer = stores[0], stores[3]
        with Workload(db) as traffic:
            assert traffic.wait_for(lambda acks: len(acks) >= 20, 15)
            fault = time.monotonic()
            target.inject_failure()
            stopped = time.monotonic()
            # Only the process just lost from this disposable triple cluster
            # is marked failed. Do not bypass the server's exclusion checks.
            start(newcomer)
            excluded = exclude_failed(release, cluster_file, target.address)
            replacement_stores = [s.address for s in stores[1:]]
            rebuilt, after, moving = wait_distribution(release, cluster_file, replacement_stores, floor, 120)
            replacement_placement_digest = verify_seed(db, rows, replacement_stores)
            completed = time.monotonic()
        acks, failures = traffic.snapshot()
        availability = availability_during_rebuild(acks, fault, stopped, completed)
        verify_acks(db, acks)
        print(f"new_request_first_ack_s={seconds(availability['first_delay'])} "
              f"longest_confirmation_gap_s={seconds(availability['longest_gap'])} "
              f"post_fault_confirmed={availability['post_fault_confirmed']} exclusion_accepted_s={excluded - fault:.3f} "
              f"placement_rebuilt_s={rebuilt - fault:.3f} placement_verified_s={completed - fault:.3f} "
              f"steady_samples={STEADY_SAMPLES} new_storage_bytes={after[newcomer.address]} "
              f"moving_bytes_sample_max={moving} removed_address={target.address} "
              f"seed_baseline_addresses={sorted(baseline_stores)} seed_final_addresses={sorted(replacement_stores)} "
              f"baseline_placement_sha256={baseline_placement_digest} "
              f"replacement_placement_sha256={replacement_placement_digest} "
              f"terminal_failures={[exc_path(error) for _, error in failures]} "
              "all_seed_rows_verified=yes", flush=True)
        return (availability["first_delay"] is not None and availability["longest_gap"] <= 5 and not failures)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    parser.add_argument("--rows", type=int, default=3072)
    args = parser.parse_args()
    if not __debug__ or not 128 <= args.rows <= 24576:
        parser.error("assertions and a bounded sample of 128–24576 rows are required")
    fdb.api_version(740)
    if not exercise(args.release.resolve(), args.rows):
        raise SystemExit("read/write availability target exceeded during isolated storage rebuild")


if __name__ == "__main__":
    main()
