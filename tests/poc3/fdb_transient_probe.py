"""Check a brief FDB packet loss in a fresh Linux network namespace."""

import argparse
from collections import Counter
from contextlib import ExitStack
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time

import fdb

from tests.poc3.fdb_role_probe import Process, Workload, loopback_addresses, verify_acks, wait_baseline
from tests.poc3.fdb_zone_probe import CLASSES, MINIMA, check_server_options

NAMESPACE = "/proc/self/ns/net"
TABLE = "cryovault_transient"
FOLLOWUP_SECONDS = 6


def briefly_partition(ports, duration):
    elements = ", ".join(str(port) for port in ports)
    rules = f"""
add table inet {TABLE}
add chain inet {TABLE} input {{ type filter hook input priority 0; policy accept; }}
add rule inet {TABLE} input iifname "lo" tcp dport {{ {elements} }} counter drop
add rule inet {TABLE} input iifname "lo" tcp sport {{ {elements} }} counter drop
"""
    started = time.monotonic()
    subprocess.run(["nft", "-f", "-"], input=rules, text=True, check=True, timeout=5)
    try:
        time.sleep(duration)
        counters = json.loads(subprocess.check_output(["nft", "-j", "list", "table", "inet", TABLE], timeout=5))
    finally:
        subprocess.run(["nft", "delete", "table", "inet", TABLE], check=True, timeout=5)
    ended = time.monotonic()
    dropped = sum(item["counter"]["packets"] for entry in counters["nftables"]
                  for item in entry.get("rule", {}).get("expr", ()) if "counter" in item)
    assert dropped > 0, "no packets matched the temporary filter"
    return started, ended, dropped


def select_target(processes, status):
    by_address = {process.address: process.node for process in processes}
    roles = {zone: Counter() for zone in by_address.values()}
    for process in status["processes"].values():
        roles[by_address[process["address"]]].update(item["role"] for item in process.get("roles", ()))
    eligible = [zone for zone, counts in roles.items() if counts["log"] and not counts["cluster_controller"]]
    assert eligible, "no isolated TLog zone available"
    target = max(eligible, key=lambda zone: roles[zone]["commit_proxy"] + roles[zone]["grv_proxy"])
    return target, dict(sorted(roles[target].items()))


def exercise(release, delay, duration):
    fdb.api_version(740)
    with tempfile.TemporaryDirectory(prefix="cryovault-fdb-brief-") as folder, ExitStack() as cleanup:
        root = Path(folder)
        addresses = loopback_addresses(4 * len(CLASSES))
        cluster = root / "fdb.cluster"
        coordinators = addresses[::len(CLASSES)][:3]
        cluster.write_text(f"cryo:brief@{','.join(coordinators)}\n")
        processes = [Process(address, CLASSES[index % len(CLASSES)], root / f"node-{index}", index // len(CLASSES))
                     for index, address in enumerate(addresses)]
        for process in processes:
            process.start(release, cluster, failure_detection_seconds=delay)
            cleanup.callback(process.close)
        subprocess.run([str(release / "fdbcli.x86_64"), "-C", str(cluster),
                        "--exec", "configure new triple ssd logs=3"], check=True, timeout=35)
        baseline = wait_baseline(release, cluster, processes, MINIMA)
        check_server_options(processes)
        target, roles = select_target(processes, baseline)
        ports = [int(process.address.rsplit(":", 1)[1]) for process in processes if process.node == target]
        db = fdb.open(str(cluster))
        with Workload(db) as traffic:
            assert traffic.wait_for(lambda acks: len(acks) >= 35, 20)
            start, resumed, dropped = briefly_partition(ports, duration)
            time.sleep(FOLLOWUP_SECONDS)
        acks, failures = traffic.snapshot()
        restored = wait_baseline(release, cluster, processes, MINIMA)
        assert not failures, failures
        assert any(ack.started >= resumed for ack in acks), "no new request confirmed after connectivity returned"
        verify_acks(db, acks)
        previous = max(ack.acknowledged for ack in acks if ack.acknowledged < start)
        times = [previous, *sorted(ack.acknowledged for ack in acks if ack.acknowledged >= start)]
        gap = max(after - before for before, after in zip(times, times[1:]))
        first_new_ack = min(ack.acknowledged for ack in acks if ack.started >= start)
        assert all(type(status["generation"]) is int for status in (baseline, restored))
        print(json.dumps({"failure_detection_s": delay, "zone": target, "roles": roles,
                          "requested_partition_s": duration, "filter_interval_s": round(resumed - start, 3),
                          "dropped_packets": dropped,
                          "generation_after": restored["generation"], "generation_before": baseline["generation"],
                          "first_new_request_ack_s": round(first_new_ack - start, 3),
                          "acks_while_filter_active": sum(start <= ack.acknowledged < resumed for ack in acks),
                          "longest_ack_gap_s": round(gap, 3), "checked_records": len(acks),
                          "terminal_errors": len(failures)}, sort_keys=True),
              flush=True)
        if duration == 1:
            assert restored["generation"] == baseline["generation"], "brief loss triggered transaction system recovery"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    parser.add_argument("--failure-detection-seconds", type=int, choices=(2, 4), default=2)
    parser.add_argument("--partition-seconds", type=int, choices=(1, 3), default=1,
                        help="1 second checks generation continuity, 3 seconds measures the candidate boundary")
    parser.add_argument("--parent-netns", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    if args.parent_netns is None:
        return subprocess.call(["unshare", "--net", "--", sys.executable, "-m", __spec__.name,
                                str(args.release.resolve()), "--failure-detection-seconds",
                                str(args.failure_detection_seconds), "--partition-seconds",
                                str(args.partition_seconds), "--parent-netns", os.readlink(NAMESPACE)])
    if args.parent_netns == os.readlink(NAMESPACE) or [name for _, name in socket.if_nameindex()] != ["lo"]:
        parser.error("a fresh network namespace with only loopback is required")
    subprocess.run(["ip", "link", "set", "lo", "up"], check=True, timeout=5)
    exercise(args.release.resolve(), args.failure_detection_seconds, args.partition_seconds)
    return 0


if __name__ == "__main__":
    sys.exit(main())
