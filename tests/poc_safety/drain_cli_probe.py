"""Apply and replay operator stops with the shipped CLI on private etcd."""

import argparse
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import socket
import subprocess
from threading import Thread

from tests.poc_control.fixtures import Etcd, etcd
from tests.poc_safety.stop_mirror_probe import cas, read

CLUSTER = "drain-cli"
STATE = f"/cryovault/safety/{CLUSTER}/state".encode()
RECEIPTS = f"/cryovault/safety/{CLUSTER}/commands/".encode()


def invoke(cli, service, *args, cluster=CLUSTER):
    return subprocess.run([str(cli), *args, "--endpoint", service.url, "--cluster", cluster],
                          capture_output=True, text=True, timeout=8)


def exercise(cli, service):
    before = {"Fence": {"Incarnation": "original", "Epoch": 0}, "Mode": "RUNNING"}
    assert cas(service, [(STATE, 0)], [(STATE, json.dumps(before).encode())])
    original, revision = read(service, STATE)
    command = ("safety", "drain", "--id", "maintenance-42", "--actor", "operator",
               "--reason", "scheduled inspection", "--incarnation", "original")
    missing_epoch = invoke(cli, service, *command)
    assert missing_epoch.returncode != 0 and "--epoch" in missing_epoch.stderr
    stale = invoke(cli, service, *command, "--epoch", "1")
    assert stale.returncode != 0 and not stale.stdout
    assert read(service, STATE) == (original, revision)
    assert read(service, RECEIPTS + b"maintenance-42") == (None, 0)

    args = (*command, "--epoch", "0")
    response = invoke(cli, service, *args)
    assert response.returncode == 0, response.stderr
    receipt = json.loads(response.stdout)
    expected = {"Fence": {"Incarnation": "original", "Epoch": 1}, "Mode": "DRAIN_SCHEDULING"}
    assert receipt["State"] == expected
    assert receipt["Command"] == {"ID": "maintenance-42", "Actor": "operator",
                                  "Reason": "scheduled inspection", "Fence": before["Fence"],
                                  "Target": "DRAIN_SCHEDULING"}
    raw, committed = read(service, STATE)
    persisted, receipt_revision = read(service, RECEIPTS + b"maintenance-42")
    assert json.loads(raw) == expected and json.loads(persisted) == receipt
    assert committed == receipt_revision > revision

    replay = invoke(cli, service, *args)
    assert replay.returncode == 0 and json.loads(replay.stdout) == receipt
    changed_args = list(args)
    changed_args[changed_args.index("--reason") + 1] = "different reason"
    changed = invoke(cli, service, *changed_args)
    assert changed.returncode != 0 and not changed.stdout
    assert read(service, STATE) == (raw, committed)
    assert read(service, RECEIPTS + b"maintenance-42") == (persisted, receipt_revision)

    status = invoke(cli, service, "safety", "status")
    assert status.returncode == 0 and json.loads(status.stdout)["state"] == expected
    print("C07 CLI: explicit fence required, epoch 0 drained to 1, same-revision receipt, "
          "exact replay unchanged, changed reason rejected, live status confirmed", flush=True)


@contextmanager
def lose_write_reply(service):
    class Proxy(BaseHTTPRequestHandler):
        def do_POST(self):
            assert self.path == "/v3/kv/txn"
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            result = service.request(self.path, request)
            if any("requestPut" in operation for operation in request.get("success", [])):
                assert result["succeeded"]
                self.connection.shutdown(socket.SHUT_RDWR)
                return
            body = json.dumps(result).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Proxy) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            yield Etcd(f"http://127.0.0.1:{server.server_port}")
        finally:
            server.shutdown()
            thread.join(timeout=5)
            assert not thread.is_alive()


def exercise_lost_reply(cli, service):
    cluster = "drain-reply-loss"
    prefix = f"/cryovault/safety/{cluster}/".encode()
    state_key, receipt_key = prefix + b"state", prefix + b"commands/lost-reply"
    before = {"Fence": {"Incarnation": "original", "Epoch": 21}, "Mode": "RUNNING"}
    assert cas(service, [(state_key, 0)], [(state_key, json.dumps(before).encode())])
    args = ("safety", "drain", "--id", "lost-reply", "--actor", "operator",
            "--reason", "scheduled inspection", "--incarnation", "original", "--epoch", "21")
    with lose_write_reply(service) as proxy:
        failure = invoke(cli, proxy, *args, cluster=cluster)
    assert failure.returncode != 0 and not failure.stdout
    assert "retry with the same command ID and arguments" in failure.stderr
    raw, revision = read(service, state_key)
    receipt, receipt_revision = read(service, receipt_key)
    assert revision == receipt_revision and json.loads(raw)["Fence"]["Epoch"] == 22
    replay = invoke(cli, service, *args, cluster=cluster)
    assert replay.returncode == 0 and json.loads(replay.stdout) == json.loads(receipt)
    assert read(service, state_key) == (raw, revision)
    print("C07 CLI: dropped the etcd response after a real commit; same-ID retry returned the original receipt", flush=True)


def exercise_halt_lost_reply(cli, service):
    cluster = "halt-reply-loss"
    prefix = f"/cryovault/safety/{cluster}/".encode()
    state_key, receipt_key = prefix + b"state", prefix + b"commands/lost-halt"
    registry_key, roster_key = prefix + b"worker-registry", prefix + b"halts/lost-halt/roster"
    fence = {"Incarnation": "halt-test", "Epoch": 40}
    runtime = {"Fence": fence, "Mode": "RUNNING"}
    worker = {"Node": "node-a", "Worker": "tape", "Session": "session-1"}
    registry = {"Incarnation": fence["Incarnation"], "Sessions": [worker]}
    assert cas(service, [(state_key, 0), (registry_key, 0)], [
        (state_key, json.dumps(runtime).encode()), (registry_key, json.dumps(registry).encode()),
    ])
    args = ("safety", "halt", "--id", "lost-halt", "--actor", "operator",
            "--reason", "isolate unknown receipt", "--incarnation", fence["Incarnation"], "--epoch", "40")
    with lose_write_reply(service) as proxy:
        failure = invoke(cli, proxy, *args, cluster=cluster)
    assert failure.returncode != 0 and not failure.stdout
    assert "retry with the same command ID and arguments" in failure.stderr

    state, stop_revision = read(service, state_key)
    receipt, receipt_revision = read(service, receipt_key)
    roster, roster_revision = read(service, roster_key)
    assert stop_revision == receipt_revision == roster_revision
    accepted = {"Fence": {**fence, "Epoch": 41}, "Mode": "HALT_IMMEDIATE"}
    assert json.loads(state) == accepted
    assert json.loads(roster) == {"CommandID": "lost-halt", "Fence": accepted["Fence"], "Workers": [worker]}
    replay = invoke(cli, service, *args, cluster=cluster)
    assert replay.returncode == 0 and json.loads(replay.stdout) == json.loads(receipt)
    assert read(service, state_key) == (state, stop_revision)
    assert read(service, roster_key) == (roster, roster_revision)
    print("C07 CLI: dropped the scoped halt commit reply; the original state, receipt and frozen roster survived replay",
          flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("etcd", type=Path)
    parser.add_argument("cli", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    with etcd(args.etcd.resolve()) as service:
        exercise(args.cli.resolve(), service)
        exercise_lost_reply(args.cli.resolve(), service)
        exercise_halt_lost_reply(args.cli.resolve(), service)


if __name__ == "__main__":
    main()
