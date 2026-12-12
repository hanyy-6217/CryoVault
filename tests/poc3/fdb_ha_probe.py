"""Crash one process in a loopback triple FDB cluster and measure recovery."""

import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import socket
import subprocess
import tempfile
import time

import fdb


def loopback_addresses(count):
    with ExitStack() as stack:
        ports = []
        for _ in range(count):
            reserved = stack.enter_context(socket.socket())
            reserved.bind(("127.0.0.1", 0))
            ports.append(reserved.getsockname()[1])
    return [f"127.0.0.1:{port}" for port in ports]


def start_server(release, cluster_file, home, address, node):
    (home / "data").mkdir(parents=True, exist_ok=True)
    (home / "logs").mkdir(exist_ok=True)
    return subprocess.Popen(
        [
            str(release / "fdbserver.x86_64"), "-p", address, "-l", address,
            "-C", str(cluster_file), "-d", str(home / "data"), "-L", str(home / "logs"),
            "--locality-zoneid", f"node-{node}", "--locality-machineid", f"node-{node}",
        ],
        stdout=subprocess.DEVNULL,
    )


def stop_server(server):
    if server.poll() is None:
        server.terminate()
        try:
            server.wait(timeout=10)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait(timeout=10)


def put_once(db, key, value, until):
    attempts = 0
    while time.monotonic() < until:
        attempts += 1
        tr = db.create_transaction()
        tr.options.set_timeout(1_500)
        try:
            existing = tr[key].value
            if existing is None:
                tr[key] = value
                tr.commit().wait()
            elif existing != value:
                raise AssertionError("operation key contains an unexpected value")
            check = db.create_transaction()
            check.options.set_timeout(1_500)
            assert check[key].value == value
            return attempts
        except fdb.FDBError as error:
            if error.code not in (1007, 1009, 1020, 1021, 1031):
                raise
            time.sleep(0.025)
    raise TimeoutError("read/write did not recover within probe limit")


def get_status(release, cluster_file):
    run = subprocess.run(
        [str(release / "fdbcli.x86_64"), "-C", str(cluster_file), "--exec", "status json"],
        timeout=6, check=True, capture_output=True, text=True,
    )
    return json.loads(run.stdout[run.stdout.index("{"):])


def wait_ready(release, cluster_file, nodes):
    deadline = time.monotonic() + 40
    while time.monotonic() < deadline:
        snapshot = get_status(release, cluster_file)
        cluster = snapshot.get("cluster", {})
        processes = cluster.get("processes", {})
        health = cluster.get("data", {}).get("state", {}).get("healthy")
        if len(processes) == nodes and health is True:
            tolerance = cluster.get("fault_tolerance", {})
            print(f"baseline_processes={len(processes)} healthy={health} fault_tolerance={tolerance}", flush=True)
            return
        time.sleep(0.5)
    raise TimeoutError("baseline did not reach the expected process count and healthy data state")


def run_case(release, target, nodes):
    with tempfile.TemporaryDirectory(prefix="cryovault-fdb-ha-") as work, ExitStack() as servers:
        root = Path(work)
        addresses = loopback_addresses(nodes)
        cluster_file = root / "fdb.cluster"
        cluster_file.write_text(f"cryovault:poc3@{','.join(addresses[:3])}\n")
        processes = []
        for node, address in enumerate(addresses):
            server = start_server(release, cluster_file, root / f"node{node}", address, node)
            servers.callback(stop_server, server)
            processes.append(server)
        subprocess.run(
            [str(release / "fdbcli.x86_64"), "-C", str(cluster_file),
             "--exec", "configure new triple memory"],
            check=True, timeout=30,
        )

        wait_ready(release, cluster_file, nodes)
        db = fdb.open(str(cluster_file))
        for i in range(16):
            key = f"before/{i:02d}".encode()
            put_once(db, key, key, time.monotonic() + 15)

        fault = time.monotonic()
        processes[target].kill()
        processes[target].wait(timeout=5)
        try:
            attempts = put_once(db, b"after/fault", b"committed", fault + 20)
            elapsed = time.monotonic() - fault
        except TimeoutError:
            elapsed = None
            attempts = None
            try:
                snapshot = get_status(release, cluster_file)
                cluster = snapshot.get("cluster", {})
                messages = [message.get("name") for message in cluster.get("messages", [])]
                data_state = cluster.get("data", {}).get("state", {})
                print(f"node={target} no_read_write_recovery_within_s=20 "
                      f"cluster_messages={messages} data_state={data_state}", flush=True)
            except (subprocess.SubprocessError, ValueError) as error:
                print(f"node={target} no_read_write_recovery_within_s=20 status_error={error}", flush=True)
            revived = start_server(
                release, cluster_file, root / f"node{target}", addresses[target], target
            )
            servers.callback(stop_server, revived)
            put_once(db, b"after/restart", b"committed", time.monotonic() + 25)
        for i in range(16):
            key = f"before/{i:02d}".encode()
            tr = db.create_transaction()
            tr.options.set_timeout(4_000)
            assert tr[key].value == key
        if elapsed is None:
            print(f"node={target} recovery_required_process_restart all_16_prior_records_present=yes", flush=True)
        else:
            print(f"node={target} first_confirmed_read_write_s={elapsed:.3f} attempts={attempts} "
                  "all_16_prior_records_present=yes", flush=True)
        return elapsed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    parser.add_argument("--nodes", type=int, choices=(3, 5), default=3)
    parser.add_argument("--target", type=int, choices=(0, 1, 2))
    args = parser.parse_args()
    fdb.api_version(740)
    targets = range(3) if args.target is None else (args.target,)
    elapsed = [run_case(args.release.resolve(), node, args.nodes) for node in targets]
    if any(result is None or result > 5 for result in elapsed):
        print("Observed recovery exceeded the five-second target in this process topology", flush=True)
        raise SystemExit(1)


if __name__ == "__main__":
    main()
