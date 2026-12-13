"""Start private services for native Go safety integration tests."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import os
from pathlib import Path
import signal
import socket
import subprocess

import fdb

from tests.poc_safety.drain_cli_probe import lose_write_reply

from tests.poc4.fdb_probe import local_cluster
from tests.poc_control.fixtures import b64, etcd, wait_for


@contextmanager
def etcd_process_control(process):
    """Allow only pause/resume on the etcd child created by this launcher."""
    def relay(channel):
        paused = False
        try:
            with channel.makefile("rwb", buffering=0) as messages:
                while command := messages.readline(12):
                    if command == b"pause\n" and not paused:
                        process.send_signal(signal.SIGSTOP)
                        paused = True
                        status = Path(f"/proc/{process.pid}/status")
                        wait_for(lambda: "State:\tT" in status.read_text(), limit=3)
                    elif command == b"resume\n" and paused:
                        process.send_signal(signal.SIGCONT)
                        paused = False
                    else:
                        raise ValueError("invalid etcd fixture transition")
                    messages.write(b"ok\n")
        finally:
            if paused:
                process.send_signal(signal.SIGCONT)

    controller, child = socket.socketpair()
    with controller, child, ThreadPoolExecutor(max_workers=1) as executor:
        running = executor.submit(relay, controller)
        try:
            yield child.fileno()
        finally:
            controller.shutdown(socket.SHUT_RDWR)
            running.result(timeout=5)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fdb_release", type=Path)
    parser.add_argument("etcd_binary", type=Path)
    parser.add_argument("go_test_binary", type=Path)
    parser.add_argument("--worker-bin", type=Path, help="directory containing both C++ simulator workers")
    parser.add_argument("--additional-test", type=Path, help="second Go suite using the same isolated services")
    args = parser.parse_args()
    fdb.api_version(740)
    with etcd(args.etcd_binary.resolve(), with_process=True) as (service, coordinator), local_cluster(
            args.fdb_release.resolve(), with_process=True) as (_, process):
        scopes = (
            (("worker-integration", "scope-inc"), ("worker-drain-integration", "drain-inc"),
             ("disaster-site-integration", "source-inc"),
             ("worker-crash-integration", "worker-crash-inc"))
            if args.worker_bin else (("mirror-integration", "mirror-inc-a"),)
        )
        for cluster, incarnation in scopes:
            service.request("/v3/kv/put", {
                "key": b64(f"/cryovault/safety/{cluster}/state".encode()),
                "value": b64(json.dumps({
                    "Fence": {"Incarnation": incarnation, "Epoch": 4},
                    "Mode": "RUNNING",
                }).encode()),
            })
        env = dict(os.environ, CRYOVAULT_TEST_FDB_CLUSTER=process.args[process.args.index("-C") + 1],
                   CRYOVAULT_TEST_ETCD_URL=service.url)
        go_test = [str(args.go_test_binary.resolve()), "-test.v"]
        if args.worker_bin is None:
            subprocess.run(go_test, env=env, check=True, timeout=30)
        else:
            env["CRYOVAULT_TEST_WORKER_BIN"] = str(args.worker_bin.resolve())
            with (etcd_process_control(coordinator) as fd, etcd(args.etcd_binary.resolve()) as restored,
                  lose_write_reply(service) as lost_response,
                  local_cluster(args.fdb_release.resolve(), with_process=True) as (_, restored_fdb)):
                env["CRYOVAULT_TEST_ETCD_FAULT_FD"] = str(fd)
                env["CRYOVAULT_TEST_RESTORED_ETCD_URL"] = restored.url
                env["CRYOVAULT_TEST_ETCD_LOST_RESPONSE_URL"] = lost_response.url
                env["CRYOVAULT_TEST_RESTORED_FDB_CLUSTER"] = restored_fdb.args[
                    restored_fdb.args.index("-C") + 1]
                subprocess.run(go_test, env=env, pass_fds=(fd,), check=True, timeout=30)
        if args.additional_test:
            subprocess.run([str(args.additional_test.resolve()), "-test.v"],
                           env=env, check=True, timeout=30)


if __name__ == "__main__":
    main()
