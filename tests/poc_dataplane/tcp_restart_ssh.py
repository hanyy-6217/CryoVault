"""Run the synthetic CV-019 receiver restart on two hosts over a private SSH forward."""

import argparse
from contextlib import contextmanager
from functools import partial
import json
from pathlib import Path
import re
import shlex
import signal
import socket
import subprocess
import tempfile

from tests.poc_dataplane import tcp_restart

SSH = ["ssh", "-T", "-o", "BatchMode=yes", "-o", "PasswordAuthentication=no",
       "-o", "StrictHostKeyChecking=yes", "-o", "ConnectTimeout=5"]


class RemoteReceiver:
    def __init__(self, process, pid, host):
        self.process = process
        self.pid = pid
        self.host = host
        self.stdout = process.stdout

    def kill(self):
        subprocess.run([*SSH, self.host, f"kill -KILL {self.pid}"], check=True, timeout=8)

    def wait(self, timeout):
        status = tcp_restart.event(self.process)["receiver_exit_code"]
        tcp_restart.require_equal(self.process.wait(timeout=timeout), status)
        return -signal.SIGKILL if status == 137 else status


def forwarded_receiver(host, work, remote, mode, path):
    return forwarded_tcp(host, work, remote, mode, [
        "python3.11", "-m", "tests.poc_dataplane.tcp_restart", "--receiver", mode, path,
    ])


@contextmanager
def forwarded_tcp(host, work, remote, label, receiver):
    command = (f"cd {shlex.quote(remote)} && timeout --kill-after=2 35 {shlex.join(receiver)}; "
               "rc=$?; printf '{\"receiver_exit_code\":%s}\\n' \"$rc\"; exit \"$rc\"")
    control = str(work / f"ssh-{label}")
    with subprocess.Popen([*SSH, host, command], stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0) as process:
        ready = tcp_restart.event(process)
        service = RemoteReceiver(process, int(ready["pid"]), host)
        with socket.socket() as reservation:
            reservation.bind(("127.0.0.1", 0))
            local_port = reservation.getsockname()[1]
        forward = f"127.0.0.1:{local_port}:127.0.0.1:{int(ready['port'])}"
        try:
            subprocess.run([*SSH, "-o", "ExitOnForwardFailure=yes", "-M", "-S", control,
                            "-f", "-N", "-L", forward, host], timeout=8, check=True)
            yield service, local_port
        finally:
            if Path(control).exists():
                subprocess.run([*SSH, "-S", control, "-O", "exit", host], check=True, timeout=8)
            process.stdin.close()


def run(host, remote):
    with tempfile.TemporaryDirectory(prefix="cryo-xfer-") as directory:
        launch = partial(forwarded_receiver, host, Path(directory), remote)
        data, frames, prefix, final = tcp_restart.fixture()
        first = tcp_restart.interrupt("spool.db", *frames[:2], prefix, launch=launch)
        second = tcp_restart.resume("spool.db", frames, prefix, final, launch=launch)
        if first == second:
            raise AssertionError("receiver PID did not change after termination")
        tcp_restart.require_equal(read_remote_spool(host, remote, final), data)
        return {"remote_pids": [first, second], "resume": prefix, "final": final,
                "partial_payload_bytes": tcp_restart.PARTIAL_PAYLOAD, "transport": "SSH local forward"}


def read_remote_spool(host, remote, final):
    readback = f"""
import sqlite3
import sys
with sqlite3.connect('file:spool.db?mode=ro', uri=True) as db:
    db.execute('BEGIN')
    cursor = db.execute('SELECT next_seq,next_offset FROM checkpoint').fetchone()
    if cursor != {tuple(final['checkpoint'])!r}:
        raise RuntimeError(f'unexpected checkpoint: {{cursor}}')
    for payload, in db.execute('SELECT payload FROM segments ORDER BY seq'):
        sys.stdout.buffer.write(payload)
"""
    command = f"cd {shlex.quote(remote)} && python3.11 -c {shlex.quote(readback)}"
    return subprocess.check_output([*SSH, host, command], timeout=10)


def require_private_remote_directory(host, directory):
    if not re.fullmatch(r"(?:[a-zA-Z0-9_][a-zA-Z0-9_.-]*@)?[a-zA-Z0-9][a-zA-Z0-9_.-]*", host):
        raise ValueError("expected an SSH alias, hostname or user@host")
    if not re.fullmatch(r"/var/tmp/[A-Za-z0-9_-]+\.[A-Za-z0-9]+", directory):
        raise ValueError("expected a dedicated /var/tmp directory from mktemp")
    remote = shlex.quote(directory)
    private_check = (f"test ! -L {remote} && test -O {remote} && "
                     f'test "$(stat -c %a {remote})" = 700 && test ! -e {remote}/spool.db '
                     f'&& test ! -L {remote}/spool.db')
    subprocess.run([*SSH, host, private_check], check=True, timeout=8)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ssh_target", help="authorized SSH destination with verified host key")
    parser.add_argument("remote_directory", help="private /var/tmp directory containing the fixture modules")
    args = parser.parse_args()
    try:
        require_private_remote_directory(args.ssh_target, args.remote_directory)
    except ValueError as exc:
        parser.error(str(exc))
    print(json.dumps(run(args.ssh_target, args.remote_directory), sort_keys=True))


if __name__ == "__main__":
    main()
