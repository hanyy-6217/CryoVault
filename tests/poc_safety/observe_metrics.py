"""Check the read-only safety metrics CLI against a disposable etcd gateway."""

import argparse
import json
from pathlib import Path
import subprocess

from tests.poc_control.fixtures import b64, etcd


def exercise(binary, etcd_binary):
    with etcd(etcd_binary) as authority:
        cluster = "probe-safety-metrics"
        prefix = f"/cryovault/safety/{cluster}/"
        stop = "private-stop"
        origin = {"Incarnation": "private-incarnation", "Epoch": 7}
        fence = {**origin, "Epoch": 8}
        workers = [{"Node": f"private-node-{index}", "Worker": "tape", "Session": f"private-session-{index}"}
                   for index in range(4)]
        command = {"ID": stop, "Actor": "private-actor", "Reason": "private-reason", "Fence": origin,
                   "Target": "HALT_IMMEDIATE"}
        state = {"Fence": fence, "Mode": "HALT_IMMEDIATE"}

        def put(key, record):
            authority.request("/v3/kv/put", {"key": b64((prefix + key).encode()),
                                             "value": b64(json.dumps(record).encode())})

        def ack(index, *, drained=False, fenced=False):
            worker = workers[index]
            path = "/".join(worker[field] for field in ("Node", "Worker", "Session"))
            put(f"halts/{stop}/ack/{path}", {"Worker": worker, "Fence": fence,
                                             "QueueDrained": drained, "PhysicallyFenced": fenced})

        def read(*args):
            return subprocess.run([str(binary), "safety", "status", "--endpoint", authority.url,
                                   "--cluster", cluster, "--format", "prometheus", *args],
                                  capture_output=True, text=True, timeout=8)

        put("state", state)
        result = read()
        assert result.returncode == 0, result.stderr
        assert 'cryovault_safety_session_scope{source="uninitialized_registry"} 1' in result.stdout
        assert "cryovault_safety_stop_sessions" not in result.stdout
        put("worker-registry", {"Incarnation": origin["Incarnation"], "Sessions": workers})
        result = read()
        assert result.returncode == 0 and 'cryovault_safety_session_scope{source="registry"} 1' in result.stdout
        assert "cryovault_safety_stop_sessions" not in result.stdout

        put(f"commands/{stop}", {"Command": command, "State": state})
        put(f"halts/{stop}/roster", {"CommandID": stop, "Fence": fence, "Workers": workers})
        ack(1, drained=True)
        ack(2, fenced=True)
        ack(3, drained=True, fenced=True)
        result = read("--stop-id", stop)
        assert result.returncode == 0, result.stderr
        assert 'cryovault_safety_mode{mode="HALT_IMMEDIATE"} 1' in result.stdout
        for evidence in ("pending", "queue_drained", "physically_fenced", "drained_and_fenced"):
            assert f'cryovault_safety_stop_sessions{{evidence="{evidence}"}} 1\n' in result.stdout
        assert "private-" not in result.stdout

        put("state", {**state, "Mode": "HALTED"})
        result = read("--stop-id", stop)
        assert result.returncode == 1 and result.stdout == "", result
        ack(0, drained=True)
        result = read("--stop-id", stop)
        assert result.returncode == 0 and 'cryovault_safety_mode{mode="HALTED"} 1' in result.stdout
        assert 'cryovault_safety_stop_sessions{evidence="pending"} 0' in result.stdout
        result = read("--stop-id", "unknown-stop")
        assert result.returncode == 1 and result.stdout == "", result

    result = read("--stop-id", stop)
    assert result.returncode == 1 and result.stdout == "", result
    print("isolated etcd safety metrics: unknown registry, pending and complete stop, inconsistent HALTED and outage passed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cryovaultctl", type=Path)
    parser.add_argument("etcd", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    exercise(args.cryovaultctl.resolve(), args.etcd.resolve())


if __name__ == "__main__":
    main()
