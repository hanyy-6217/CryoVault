"""CV-006: observe Patroni strict synchronous behavior after standby loss."""

import argparse
from contextlib import contextmanager
from dataclasses import dataclass
import json
from pathlib import Path
import secrets
import subprocess
import tempfile
import time

from tests.poc_control.fixtures import wait_for
from tests.poc_control.replication_probe import POLICY_WRITE

IMAGE = "localhost/cryovault-patroni-poc:pg17"
ETCD_PORT = 23790
ETCD_PEER_PORT = 23800
LOOP_WAIT = 2
WRITER_NAME = "cryovault_patroni_writer"


@dataclass(frozen=True)
class Node:
    name: str
    pg_port: int
    api_port: int

    @property
    def config(self):
        return f"/tmp/{self.name}.json"

    @property
    def pid_file(self):
        return f"/tmp/{self.name}.pid"

    @property
    def log_file(self):
        return f"/tmp/{self.name}.log"

    def settings(self, etcd_members=1, *, rewind=False):
        pg_address = f"127.0.0.1:{self.pg_port}"
        api_address = f"127.0.0.1:{self.api_port}"
        return {
            "scope": "cryovault-poc",
            "namespace": "/service/",
            "name": self.name,
            "restapi": {"listen": api_address, "connect_address": api_address},
            "etcd3": {"hosts": [f"127.0.0.1:{ETCD_PORT + i}" for i in range(etcd_members)]},
            "bootstrap": {
                "dcs": {
                    "ttl": 20, "loop_wait": LOOP_WAIT, "retry_timeout": 5,
                    "synchronous_mode": True, "synchronous_mode_strict": True,
                    "synchronous_node_count": 1, "failsafe_mode": False,
                    "postgresql": {"use_pg_rewind": rewind, "parameters": {
                        "synchronous_commit": "remote_apply", "wal_log_hints": rewind,
                    }},
                },
                "initdb": [{"auth-host": "trust"}, {"auth-local": "trust"}],
                "pg_hba": [
                    "host replication probe_replica 127.0.0.1/32 trust",
                    "host all all 127.0.0.1/32 trust",
                ],
            },
            "postgresql": {
                "listen": pg_address,
                "connect_address": pg_address,
                "data_dir": f"/tmp/{self.name}-data",
                "bin_dir": "/usr/lib/postgresql/17/bin",
                "authentication": {
                    "superuser": {"username": "postgres"},
                    "replication": {"username": "probe_replica"},
                },
            },
        }


PRIMARY = Node("probe-primary", 5541, 18018)
STANDBY = Node("probe-standby", 5542, 18019)


class Lab:
    def __init__(self, name):
        self.name = name

    def run(self, *args, user="root", **kwargs):
        return subprocess.run(["podman", "exec", "-u", user, self.name, *args], text=True,
                              capture_output=True, check=True, timeout=10, **kwargs).stdout

    def start_etcd(self, index, count):
        assert 0 <= index < count
        cluster = ",".join(f"dcs-{i}=http://127.0.0.1:{ETCD_PEER_PORT + i}" for i in range(count))
        client = f"http://127.0.0.1:{ETCD_PORT + index}"
        peer = f"http://127.0.0.1:{ETCD_PEER_PORT + index}"
        subprocess.run(
            ["podman", "exec", "-d", self.name, "/bin/sh", "-c",
             'echo "$$" > "$1"; output="$2"; shift 2; exec /tmp/etcd-probe "$@" >> "$output" 2>&1',
             "dcs-probe", f"/tmp/dcs-{index}.pid", f"/tmp/dcs-{index}.log",
             "--name", f"dcs-{index}", "--data-dir", f"/tmp/dcs-{index}-data",
             "--listen-client-urls", client, "--advertise-client-urls", client,
             "--listen-peer-urls", peer, "--initial-advertise-peer-urls", peer,
             "--initial-cluster", cluster],
            check=True, timeout=10, stdout=subprocess.DEVNULL,
        )

    def stop_etcd(self, index):
        pid = int(self.run("cat", f"/tmp/dcs-{index}.pid").strip())
        command = self.run("cat", f"/proc/{pid}/cmdline").split("\0")
        assert command[0] == "/tmp/etcd-probe" and f"/tmp/dcs-{index}-data" in command
        self.run("kill", "-KILL", str(pid))

    def start(self, node):
        subprocess.run(
            ["podman", "exec", "-d", "-u", "postgres", self.name, "/bin/sh", "-c",
             'echo "$$" > "$1"; exec patroni "$2" >> "$3" 2>&1',
             "probe", node.pid_file, node.config, node.log_file],
            check=True, timeout=5, stdout=subprocess.DEVNULL,
        )

    def stop(self, node):
        pid = int(self.run("cat", node.pid_file).strip())
        command = self.run("cat", f"/proc/{pid}/cmdline").split("\0")
        assert command[-2] == node.config and any(Path(arg).name == "patroni" for arg in command)
        # Crash this test supervisor so it cannot release its DCS role
        # gracefully, then stop only the PostgreSQL instance it managed.
        self.run("kill", "-KILL", str(pid))
        self.run("pg_ctl", "-D", f"/tmp/{node.name}-data", "-w", "-t", "8", "-m", "fast", "stop",
                 user="postgres")

    def sql_args(self, node, statement):
        return ["psql", "-XqAt", "-F", "\t", "-h", "127.0.0.1", "-p", str(node.pg_port), "-U", "postgres",
                "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=verbose", "-c", statement]

    def sql(self, node, statement):
        return self.run(*self.sql_args(node, statement)).splitlines()

    def wait_sql(self, node, statement, expected):
        def check():
            try:
                return self.sql(node, statement) == expected
            except subprocess.CalledProcessError:
                return False

        wait_for(check, limit=35)


@contextmanager
def lab(etcd_binary, *, etcd_members=1, rewind=False):
    name = "cryovault-patroni-poc-" + secrets.token_hex(8)
    subprocess.run(["podman", "run", "-d", "--rm", "--init", "--pull=never", "--network=none", "--stop-signal=SIGTERM",
                    "--entrypoint", "/bin/sleep", "--name", name, IMAGE, "infinity"],
                   stdout=subprocess.DEVNULL, check=True, timeout=20)
    fixture = Lab(name)
    try:
        with tempfile.TemporaryDirectory(prefix="cryovault-patroni-config-") as directory:
            profiles = Path(directory)
            for node in (PRIMARY, STANDBY):
                src = profiles / (node.name + ".json")
                src.write_text(json.dumps(node.settings(etcd_members, rewind=rewind)))
                subprocess.run(["podman", "cp", str(src), name + ":" + node.config],
                               check=True, timeout=5)
        subprocess.run(["podman", "cp", str(etcd_binary), name + ":/tmp/etcd-probe"],
                       check=True, timeout=5)
        for index in range(etcd_members):
            fixture.start_etcd(index, etcd_members)
        fixture.start(PRIMARY)
        fixture.wait_sql(PRIMARY, "SELECT pg_is_in_recovery();", ["f"])
        fixture.start(STANDBY)
        yield fixture
    except Exception:
        for node in (PRIMARY, STANDBY):
            try:
                print(fixture.run("tail", "-25", node.log_file), end="", flush=True)
            except subprocess.CalledProcessError:
                pass
        for index in range(etcd_members):
            try:
                print(fixture.run("tail", "-10", f"/tmp/dcs-{index}.log"), end="", flush=True)
            except subprocess.CalledProcessError:
                pass
        raise
    finally:
        subprocess.run(["podman", "stop", "--time", "5", name], check=True, timeout=12,
                       stdout=subprocess.DEVNULL)


def exercise(fixture):
    synced = """
        SELECT count(*) FROM pg_stat_replication
        WHERE application_name='probe-standby' AND state='streaming' AND sync_state='sync';
    """
    fixture.wait_sql(PRIMARY, synced, ["1"])
    fixture.wait_sql(STANDBY, "SELECT pg_is_in_recovery();", ["t"])
    print(fixture.run("patroni", "--version").strip(), flush=True)
    print(fixture.sql(PRIMARY, "SHOW server_version;")[0], flush=True)
    fixture.sql(PRIMARY, """
        CREATE TABLE policy_receipt (operation TEXT PRIMARY KEY, fingerprint TEXT NOT NULL);
        CREATE TABLE policy_event (operation TEXT PRIMARY KEY REFERENCES policy_receipt(operation));
    """)
    fixture.stop(STANDBY)
    fixture.wait_sql(PRIMARY, "SELECT count(*) FROM pg_stat_replication;", ["0"])
    fixture.wait_sql(PRIMARY, "SHOW synchronous_standby_names;", ["*"])

    # Let the live primary run multiple HA loops while no standby is available.
    # A non-strict primary can clear synchronous_standby_names during this period.
    time.sleep(3 * LOOP_WAIT)
    remaining, = fixture.sql(PRIMARY, "SHOW synchronous_standby_names;")
    assert remaining == "*"
    command = ["podman", "exec", "--env", f"PGAPPNAME={WRITER_NAME}", fixture.name,
               *fixture.sql_args(PRIMARY, POLICY_WRITE)]
    with subprocess.Popen(command, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as writer:
        try:
            def waiting():
                if writer.poll() is not None:
                    raise AssertionError(f"strict-mode writer exited: {writer.communicate()}")
                return fixture.sql(PRIMARY, f"""
                    SELECT count(*) FROM pg_stat_activity
                    WHERE application_name='{WRITER_NAME}' AND wait_event='SyncRep';
                """) == ["1"]

            wait_for(waiting)
            assert writer.poll() is None
            print(f"Patroni strict: zero replicas, synchronous_standby_names={remaining!r}; "
                  "unacknowledged writer observed in SyncRep after HA loops", flush=True)
            fixture.start(STANDBY)
            fixture.wait_sql(PRIMARY, synced, ["1"])
            stdout, stderr = writer.communicate(timeout=10)
            assert writer.returncode == 0 and stdout.splitlines() == ["change-1"], (stdout, stderr)
        finally:
            if writer.poll() is None:
                writer.terminate()
                try:
                    writer.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    writer.kill()
                    writer.wait(timeout=5)

    result = """
        SELECT operation, fingerprint, (SELECT count(*) FROM policy_event) FROM policy_receipt;
    """
    expected = ["change-1\tpolicy-digest-a\t1"]
    assert fixture.sql(PRIMARY, POLICY_WRITE) == []
    assert fixture.sql(PRIMARY, result) == expected
    assert fixture.sql(STANDBY, result) == expected
    print("Patroni strict: standby restored; one receipt/event visible on both instances", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("etcd_binary", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    with lab(args.etcd_binary.resolve()) as fixture:
        exercise(fixture)


if __name__ == "__main__":
    main()
