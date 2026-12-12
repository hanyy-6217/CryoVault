"""Observe one logical zone's process-group loss in a disposable FDB."""

import argparse
from collections import Counter
from contextlib import ExitStack
from pathlib import Path
import socket
import subprocess
import tempfile
import time

import fdb

from tests.poc3.fdb_role_probe import (
    Process, Workload, coordinator_status, data_state, exc_path, loopback_addresses,
    put_once, seconds, status, verify_acks, wait_baseline, wait_coordinators,
)

# Multiple processes have the same machine and zone ID, as they would on one
# node. No database process, cluster file, or coordinator is supplied by users.
CLASSES = ("stateless", "storage", "storage", "log", "log", "commit_proxy", "grv_proxy", "resolution")
MINIMA = {"storage": 3, "log": 3, "commit_proxy": 3, "grv_proxy": 1}


def reachable_ports(addresses):
    found = set()
    for address in addresses:
        host, port = address.rsplit(":", 1)
        try:
            with socket.create_connection((host, int(port)), timeout=0.5):
                found.add(address)
        except OSError:
            continue
    return found


def exercise(release, zones, target, hold_seconds):
    with tempfile.TemporaryDirectory(prefix="cryovault-fdb-zones-") as work, ExitStack() as cleanup:
        root = Path(work)
        addresses = loopback_addresses(zones * len(CLASSES))
        cluster_file = root / "fdb.cluster"
        coordinators = set(addresses[::len(CLASSES)][:3])
        cluster_file.write_text(f"cryovault:poc3zones@{','.join(sorted(coordinators))}\n")
        groups = []
        for zone in range(zones):
            group = []
            for index, process_class in enumerate(CLASSES):
                process = Process(addresses[zone * len(CLASSES) + index], process_class,
                                  root / f"node-{zone}-{index}", zone)
                process.start(release, cluster_file)
                cleanup.callback(process.close)
                group.append(process)
            groups.append(group)
        processes = [process for group in groups for process in group]
        subprocess.run([str(release / "fdbcli.x86_64"), "-C", str(cluster_file),
                        "--exec", "configure new triple ssd"], check=True, timeout=35)
        initial = wait_baseline(release, cluster_file, processes, MINIMA)
        assert len(initial.get("machines", {})) == zones, "cluster did not recognize the logical machine count"
        wait_coordinators(release, cluster_file, coordinators, coordinators)
        print(f"baseline_zones={zones} processes={len(processes)} engine=triple_ssd "
              f"fault_tolerance={initial.get('fault_tolerance')}", flush=True)
        db = fdb.open(str(cluster_file))

        with Workload(db) as traffic:
            assert traffic.wait_for(lambda acks: len(acks) >= 35, 20)
            observed = status(release, cluster_file).get("processes", {})
            target_addresses = {process.address for process in groups[target]}
            assert target_addresses <= {process["address"] for process in observed.values()}, \
                "target zone processes were not observable before injection"
            target_roles = Counter(role["role"] for process in observed.values()
                                   if process["address"] in target_addresses for role in process.get("roles", ()))
            print(f"zone={target} observed_target_roles={dict(sorted(target_roles.items()))}", flush=True)
            injection_started = time.monotonic()
            for process in groups[target]:
                process.inject_failure()
            fault = time.monotonic()
            injection_seconds = fault - injection_started
            expected_online = coordinators - {groups[target][0].address}
            # Keep the group absent even if a new request can finish early.
            time.sleep(max(0, fault + hold_seconds - time.monotonic()))
            ports = reachable_ports(coordinators)
            assert ports == expected_online, "coordinator TCP endpoints disagreed with the injected process loss"
            quorum = "NOT_OBSERVED"
            try:
                configured, reachable, has_quorum = coordinator_status(release, cluster_file)
                if configured == coordinators and reachable == expected_online:
                    quorum = "yes" if has_quorum else "no"
            except (subprocess.SubprocessError, OSError, ValueError):
                pass
        # The workload has stopped, so these acknowledgments all occurred
        # while the group was absent or before the fault.
        acks, failures = traffic.snapshot()
        first = min((ack.acknowledged for ack in acks if ack.started >= fault), default=None)
        previous = max((ack.acknowledged for ack in acks if ack.acknowledged < fault), default=None)
        first_delay = first - fault if first is not None else None
        absence_end = time.monotonic()
        confirmed = sorted(ack.acknowledged for ack in acks if ack.started >= fault)
        observation_points = [fault, *confirmed, absence_end]
        longest_confirmation_gap = max(end - start for start, end in zip(observation_points, observation_points[1:]))
        print(f"zone={target} stopped_processes={len(groups[target])} injection_s={injection_seconds:.3f} "
              f"coordinator_tcp_ports={len(ports)} fdb_quorum_status={quorum} "
              f"new_request_first_ack_s={seconds(first_delay)} "
              f"post_fault_confirmed={len(confirmed)} longest_confirmation_gap_s={seconds(longest_confirmation_gap)} "
              f"ack_gap_s={seconds(first - previous if first is not None and previous is not None else None)} "
              f"terminal_failures={[exc_path(error) for _, error in failures]}", flush=True)

        resume = time.monotonic()
        for process in groups[target]:
            process.start(release, cluster_file)
        restored = wait_baseline(release, cluster_file, processes, MINIMA)
        wait_coordinators(release, cluster_file, coordinators, coordinators)
        put_once(db, b"zone-probe/rejoined", b"read-write-verified", time.monotonic() + 20)
        verify_acks(db, acks)
        print(f"zone={target} absent_s={resume - fault:.3f} "
              f"post_restart_ready_s={time.monotonic() - resume:.3f} "
              f"data_after_restart={data_state(restored).get('name')}", flush=True)
        return first_delay is not None and longest_confirmation_gap <= 5 and not failures


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    parser.add_argument("--zones", type=int, choices=(3, 4), default=3)
    parser.add_argument("--target", type=int, choices=range(4), default=0)
    parser.add_argument("--hold-seconds", type=int, choices=range(5, 21), default=12)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    if args.target >= args.zones:
        parser.error("--target must identify one of the configured zones")
    fdb.api_version(740)
    if not exercise(args.release.resolve(), args.zones, args.target, args.hold_seconds):
        print(f"{args.zones}-zone process layout exceeded the read/write target with a full logical zone absent",
              flush=True)
        raise SystemExit(1)


if __name__ == "__main__":
    main()
