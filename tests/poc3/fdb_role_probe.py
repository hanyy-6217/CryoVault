"""Observe independent role-process failures in a disposable FoundationDB SSD topology."""

import argparse
from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path
import subprocess
import tempfile
from threading import Condition, Event, Thread
import time

import fdb

from tests.poc3.fdb_ha_probe import get_status, loopback_addresses, put_once, stop_server

CLASSES = (("stateless",) * 3 + ("storage",) * 4 + ("log",) * 4
           + ("commit_proxy",) * 4 + ("grv_proxy",) * 2 + ("resolution",) * 2)
ROLES = ("storage", "log", "commit_proxy", "grv_proxy")
ENGINE = "ssd"
RETRY_BUDGET = 25
OBSERVATION_LIMIT = 35


@dataclass
class Process:
    address: str
    process_class: str
    home: Path
    node: int
    server: subprocess.Popen | None = None

    def start(self, release, cluster_file, *, failure_detection_seconds=None):
        (self.home / "data").mkdir(parents=True, exist_ok=True)
        (self.home / "logs").mkdir(exist_ok=True)
        command = [str(release / "fdbserver.x86_64"), "-p", self.address, "-l", self.address,
                   "-C", str(cluster_file), "-d", str(self.home / "data"), "-L", str(self.home / "logs"),
                   "--class", self.process_class, "--locality-zoneid", f"zone-{self.node}",
                   "--locality-machineid", f"machine-{self.node}", "--cache-memory", "64MiB",
                   "--storage-memory", "128MiB"]
        if failure_detection_seconds is None:
            self.server = subprocess.Popen(command, stdout=subprocess.DEVNULL)
        else:
            command += ["--knob_failure_detection_delay", str(failure_detection_seconds)]
            with (self.home / "stderr.log").open("ab") as stderr:
                self.server = subprocess.Popen(command, stdout=subprocess.DEVNULL, stderr=stderr)

    def close(self):
        stop_server(self.server)

    def inject_failure(self):
        assert self.server.poll() is None
        self.server.kill()
        self.server.wait(timeout=5)


@dataclass(frozen=True)
class Ack:
    key: bytes
    value: bytes
    started: float
    acknowledged: float
    attempts: int


class Workload:
    """One writer per sequence, with stable IDs across client retry attempts."""

    def __init__(self, db):
        self.db = db
        self.stop = Event()
        self.changed = Condition()
        self.acks = []
        self.failures = []
        self.workers = [Thread(target=self.write, args=(worker,)) for worker in range(2)]

    def write(self, worker):
        for seq in range(100000):
            if self.stop.is_set():
                return
            started = time.monotonic()
            key = f"role-probe/{worker}/{seq:08d}".encode()
            value = key * 16
            try:
                attempts = put_once(self.db, key, value, started + RETRY_BUDGET)
            except Exception as error:
                with self.changed:
                    self.failures.append((key, error))
                    self.changed.notify_all()
                return
            with self.changed:
                self.acks.append(Ack(key, value, started, time.monotonic(), attempts))
                self.changed.notify_all()
            self.stop.wait(0.04)

    def __enter__(self):
        for worker in self.workers:
            worker.start()
        return self

    def __exit__(self, *_):
        self.stop.set()
        for worker in self.workers:
            worker.join(timeout=RETRY_BUDGET + 5)
            assert not worker.is_alive(), "probe client did not stop"

    def wait_for(self, predicate, timeout):
        with self.changed:
            return self.changed.wait_for(lambda: predicate(self.acks) or self.failures, timeout)

    def snapshot(self):
        with self.changed:
            return list(self.acks), list(self.failures)


def role_addresses(cluster, role):
    return {process["address"] for process in cluster.get("processes", {}).values()
            if any(item.get("role") == role for item in process.get("roles", ()))}


def data_state(cluster):
    return cluster.get("data", {}).get("state", {})


def kill_candidate(cluster, processes, role):
    available = {process.address: process for process in processes}
    process_class = "resolution" if role == "resolver" else role
    choices = []
    for live_process in cluster["processes"].values():
        roles = live_process.get("roles", ())
        address = live_process["address"]
        candidate = available.get(address)
        if (candidate and candidate.process_class == process_class and
                {item["role"] for item in roles} == {role} and candidate.server.poll() is None):
            size = sum(item.get("stored_bytes", 0) for item in roles)
            choices.append((size, address, candidate))
    if not choices:
        raise AssertionError(f"no live process with exclusive role {role}")
    size, _, candidate = max(choices) if role == "storage" else min(choices)
    if role == "storage":
        assert size > 0, "target must carry data before storage failure"
    return candidate, size


def status(release, cluster_file):
    try:
        return get_status(release, cluster_file).get("cluster", {})
    except (subprocess.SubprocessError, OSError, ValueError):
        return {}


def wait_baseline(release, cluster_file, processes, roles, *, storage_with_bytes=False):
    until = time.monotonic() + 70
    observed = {}
    while time.monotonic() < until:
        observed = status(release, cluster_file)
        enough_roles = all(len(role_addresses(observed, role)) >= minimum for role, minimum in roles.items())
        visible_storage = any(role.get("role") == "storage" and role.get("stored_bytes", 0) > 0
                              for process in observed.get("processes", {}).values()
                              for role in process.get("roles", ()))
        if (len(observed.get("processes", {})) == len(processes) and enough_roles and
                observed.get("recovery_state", {}).get("name") == "fully_recovered" and
                (not storage_with_bytes or visible_storage) and
                data_state(observed).get("healthy") is True):
            return observed
        time.sleep(0.4)
    raise TimeoutError(f"topology did not reach baseline: recovery={observed.get('recovery_state')} "
                       f"data={data_state(observed)}")


def watch_replacement(release, cluster_file, role, previous, failed, until):
    last = {}
    while time.monotonic() < until:
        cluster = status(release, cluster_file)
        last = cluster or last
        live = role_addresses(cluster, role)
        if failed not in live and len(live) >= len(previous) and live - previous:
            return time.monotonic(), cluster
        time.sleep(0.25)
    return None, last


def exc_path(error):
    if isinstance(error, fdb.FDBError):
        return f"fdb-{error.code}"
    return type(error).__name__


def seconds(value):
    return f"{value:.3f}" if value is not None else "NOT_OBSERVED"


def coordinator_status(release, cluster_file):
    observed = get_status(release, cluster_file).get("client", {}).get("coordinators", {})
    entries = observed.get("coordinators", ())
    configured = {item["address"] for item in entries}
    reachable = {item["address"] for item in entries if item.get("reachable") is True}
    return configured, reachable, observed.get("quorum_reachable") is True


def wait_coordinators(release, cluster_file, configured, expected):
    until = time.monotonic() + OBSERVATION_LIMIT
    while time.monotonic() < until:
        try:
            addresses, reachable, quorum = coordinator_status(release, cluster_file)
            if addresses == configured and reachable == expected and quorum:
                return time.monotonic()
        except (subprocess.SubprocessError, OSError, ValueError):
            pass
        time.sleep(0.25)
    raise TimeoutError(f"could not verify coordinator quorum with {len(expected)} reachable members")


def measure_coordinator(release, cluster_file, processes, workload, minima):
    baseline = wait_baseline(release, cluster_file, processes, minima)
    configured, reachable, quorum = coordinator_status(release, cluster_file)
    assert len(configured) == 3 and reachable == configured and quorum, "invalid coordinator baseline"
    observed_roles = {item["address"]: {role["role"] for role in item.get("roles", ())}
                      for item in baseline["processes"].values()}
    target = next((process for process in processes
                   if process.address in configured and observed_roles[process.address] <= {"coordinator"}), None)
    assert target is not None, "no coordinator free of concurrent database roles"

    fault = time.monotonic()
    target.inject_failure()
    quorum_checked = wait_coordinators(release, cluster_file, configured, configured - {target.address})
    assert workload.wait_for(lambda acks: any(ack.started >= fault for ack in acks), OBSERVATION_LIMIT)
    acks, failures = workload.snapshot()
    assert not failures, failures
    first = min(ack.acknowledged for ack in acks if ack.started >= fault)
    previous = max(ack.acknowledged for ack in acks if ack.acknowledged < fault)
    print(f"role=coordinator address={target.address} reachable_while_absent=2 quorum_reachable=yes "
          f"post_fault_first_ack_s={first - fault:.3f} ack_gap_s={first - previous:.3f} "
          f"quorum_observed_s={quorum_checked - fault:.3f}", flush=True)

    rejoin = time.monotonic()
    target.start(release, cluster_file)
    restored = wait_coordinators(release, cluster_file, configured, configured)
    wait_baseline(release, cluster_file, processes, minima)
    print(f"role=coordinator all_reachable_s={restored - rejoin:.3f}", flush=True)
    return first - fault


def measure(release, cluster_file, processes, workload, role, minima):
    if role == "coordinator":
        return measure_coordinator(release, cluster_file, processes, workload, minima)
    baseline = wait_baseline(release, cluster_file, processes, minima, storage_with_bytes=(role == "storage"))
    before = role_addresses(baseline, role)
    target, stored_bytes = kill_candidate(baseline, processes, role)
    fault = time.monotonic()
    deadline = fault + OBSERVATION_LIMIT
    target.inject_failure()

    # Observe role placement while traffic and client retry continue and the
    # failed process is still absent. These are independent of later restart.
    replacement, observed = watch_replacement(release, cluster_file, role, before, target.address, deadline)
    workload.wait_for(lambda records: any(record.started >= fault for record in records),
                      max(0, deadline - time.monotonic()))
    acks, failures = workload.snapshot()
    first = min((ack for ack in acks if ack.started >= fault), key=lambda result: result.acknowledged,
                default=None)
    previous = max((ack.acknowledged for ack in acks if ack.acknowledged < fault), default=None)
    gap = first.acknowledged - previous if first is not None and previous is not None else None
    timelag = first.acknowledged - fault if first is not None else None
    # Timing attribution uses request creation; work already in flight before
    # fault is counted separately and never masquerades as a recovered probe.
    active = role_addresses(observed, role) - {target.address}
    print(f"role={role} address={target.address} active_before={len(before)} "
          f"baseline_data={data_state(baseline).get('name')} target_stored_bytes={stored_bytes} "
          f"post_fault_first_ack_s={seconds(timelag)} "
          f"ack_gap_s={seconds(gap)} role_replacement_s={seconds(replacement - fault if replacement else None)} "
          f"active_while_absent={len(active)} data_while_absent={data_state(observed).get('name')} "
          f"replicas_while_absent={data_state(observed).get('min_replicas_remaining')} "
          f"terminal_failures={[exc_path(error) for _, error in failures]}",
          flush=True)

    rejoin = time.monotonic()
    target.start(release, cluster_file)
    healthy = wait_baseline(release, cluster_file, processes, minima)
    print(f"role={role} process_rejoined_s={time.monotonic() - rejoin:.3f} "
          f"post_restart_data={data_state(healthy).get('name')} "
          f"target_active_role={target.address in role_addresses(healthy, role)}", flush=True)
    return timelag


def verify_acks(db, acks):
    expected = {result.key: result.value for result in acks}
    assert len(acks) == len(expected), "duplicate successful operation ID"
    keys = sorted(expected)
    checked = 0
    for i in range(0, len(keys), 64):
        transaction = db.create_transaction()
        transaction.options.set_timeout(4_000)
        chunk = keys[i:i + 64]
        values = [transaction[key] for key in chunk]
        for key, value in zip(chunk, values, strict=True):
            assert value.value == expected[key], f"acknowledged write missing or modified: {key!r}"
            checked += 1
    print(f"verified_acknowledged_records={checked} "
          f"transparently_retried={sum(ack.attempts > 1 for ack in acks)} "
          f"max_attempts={max(ack.attempts for ack in acks)}", flush=True)


def exercise(release, selected):
    with tempfile.TemporaryDirectory(prefix="cryovault-fdb-roles-") as work, ExitStack() as cleanup:
        root = Path(work)
        # Test-class processes can host coordination without competing for
        # database roles. Leave the standard data-role topology intact.
        classes = (("test",) * 3 + CLASSES) if "coordinator" in selected else CLASSES
        addresses = loopback_addresses(len(classes))
        cluster_file = root / "fdb.cluster"
        cluster_file.write_text(f"cryovault:poc3roles@{','.join(addresses[:3])}\n")
        processes = [Process(address, cls, root / f"node-{i}", i)
                     for i, (address, cls) in enumerate(zip(addresses, classes, strict=True))]
        for process in processes:
            process.start(release, cluster_file)
            cleanup.callback(process.close)
        subprocess.run([str(release / "fdbcli.x86_64"), "-C", str(cluster_file),
                        "--exec", f"configure new triple {ENGINE}"],
                       check=True, timeout=35)
        minima = {"storage": 4, "log": 3, "commit_proxy": 3, "grv_proxy": 1}
        cluster = wait_baseline(release, cluster_file, processes, minima)
        print(f"processes={len(processes)} coordinators=3 storage_engine={ENGINE} "
              f"fault_tolerance={cluster.get('fault_tolerance')}", flush=True)
        db = fdb.open(str(cluster_file))
        results = {}
        with Workload(db) as traffic:
            assert traffic.wait_for(lambda acks: len(acks) >= 35, 20)
            for role in selected:
                results[role] = measure(release, cluster_file, processes, traffic, role, minima)
        acks, failures = traffic.snapshot()
        assert len(acks) >= 35
        verify_acks(db, acks)
        print(f"roles_over_five_second_read_write_target={[role for role, elapsed in results.items() if elapsed is None or elapsed > 5]}",
              flush=True)
        assert not failures, f"client retries exhausted: {failures}"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    parser.add_argument("--role", choices=(*ROLES, "coordinator", "resolver"), action="append")
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    fdb.api_version(740)
    exercise(args.release.resolve(), args.role or ROLES)


if __name__ == "__main__":
    main()
