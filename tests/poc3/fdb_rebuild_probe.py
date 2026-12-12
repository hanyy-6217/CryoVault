"""Measure FDB storage replacement separately from read/write recovery."""

import argparse
from contextlib import ExitStack
from hashlib import shake_256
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


def verify_seed(db, rows):
    for first in range(0, rows, BATCH):
        tr = db.create_transaction()
        tr.options.set_timeout(5000)
        stop = min(first + BATCH, rows)
        expected = [(sample_key(index), sample_bytes(index)) for index in range(first, stop)]
        observed = [(row.key, row.value) for row in tr.get_range(sample_key(first), sample_key(stop))]
        assert observed == expected, f"seed range mismatch at {first}"


def storage_report(cluster):
    result = {}
    for process in cluster.get("processes", {}).values():
        for role in process.get("roles", ()):
            if role.get("role") == "storage":
                result[process["address"]] = role.get("stored_bytes", 0)
    return result


def wait_distribution(release, cluster_file, expected, smallest, wait, removed=None):
    until = time.monotonic() + wait
    previous = {}
    moving_peak = 0
    while time.monotonic() < until:
        cluster = status(release, cluster_file)
        observed = storage_report(cluster)
        if observed:
            previous = observed
        moving = cluster.get("data", {}).get("moving_data", {})
        moving_peak = max(moving_peak, moving.get("in_flight_bytes", 0), moving.get("in_queue_bytes", 0))
        # In this fixture only the three named processes have the storage
        # class. Require all three actual placements, not merely recruitment.
        state = data_state(cluster)
        if (cluster.get("database_available") is not False and state.get("healthy") is True
                and state.get("min_replicas_remaining", 0) >= 3
                and (removed is None or observed.get(removed, 0) == 0)
                and all(observed.get(address, 0) >= smallest for address in expected)):
            return time.monotonic(), observed, moving_peak
        time.sleep(0.25)
    raise TimeoutError(f"storage placement did not converge: expected={expected}, observed={previous}")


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
        _, before, _ = wait_distribution(release, cluster_file, [s.address for s in stores[:3]], floor, 60)
        print(f"baseline_rows={rows} payload_bytes={payload_bytes} placed_storage_bytes={before}", flush=True)
        target, newcomer = stores[0], stores[3]
        with Workload(db) as traffic:
            assert traffic.wait_for(lambda acks: len(acks) >= 20, 15)
            target.inject_failure()
            fault = time.monotonic()
            # Only the process just lost from this disposable triple cluster
            # is marked failed. Do not bypass the server's exclusion checks.
            start(newcomer)
            excluded = exclude_failed(release, cluster_file, target.address)
            rebuilt, after, moving = wait_distribution(
                release, cluster_file, [s.address for s in stores[1:]], floor, 105, target.address,
            )
        acks, failures = traffic.snapshot()
        first = min((ack.acknowledged for ack in acks if ack.started >= fault), default=None)
        delay = first - fault if first is not None else None
        verify_seed(db, rows)
        verify_acks(db, acks)
        print(f"new_request_first_ack_s={seconds(delay)} exclusion_accepted_s={excluded - fault:.3f} "
              f"placement_rebuilt_s={rebuilt - fault:.3f} "
              f"new_storage_bytes={after[newcomer.address]} moving_bytes_sample_max={moving} "
              f"terminal_failures={[exc_path(error) for _, error in failures]} "
              "all_seed_rows_verified=yes", flush=True)
        return delay is not None and delay <= 5 and not failures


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
