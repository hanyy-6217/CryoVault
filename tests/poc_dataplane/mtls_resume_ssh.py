"""Exercise mTLS resume on two authorized hosts without sharing private keys."""

import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import json
from pathlib import Path
import shlex
import signal
import socket
import subprocess
import tempfile
import time

from tests.poc_dataplane import mtls_resume, tcp_restart
from tests.poc_dataplane.stream import HEADER
from tests.poc_dataplane.tcp_restart_ssh import SSH, forwarded_tcp, read_remote_spool, require_private_remote_directory

MAX_CLOCK_DIFFERENCE_SECONDS = 120
TLS_FIXTURE_DIR = "tls-fixture"


def ssh_output(host, command):
    return subprocess.check_output([*SSH, host, command], timeout=tcp_restart.TIMEOUT)


def clock_window(host):
    first = time.time()
    remote_host, timestamp = ssh_output(host, "hostname && date +%s").decode().splitlines()
    last = time.time()
    remote = int(timestamp)
    if not remote_host or remote_host == socket.gethostname():
        raise ValueError("expected two distinct test hosts")
    # The remote integer sample occurred somewhere inside the SSH round trip.
    # Bound both extremes without assuming a symmetric network path.
    offset = (remote - last, remote + 1 - first)
    if last < first or max(map(abs, offset)) > MAX_CLOCK_DIFFERENCE_SECONDS:
        raise ValueError("clock difference is not bounded within two minutes; TLS fixture not started")
    start, end = int(first) - 300, int(first) + 3600

    def openssl_utc(seconds):
        return datetime.fromtimestamp(seconds, timezone.utc).strftime("%Y%m%d%H%M%SZ")

    return remote_host, offset, ("-not_before", openssl_utc(start), "-not_after", openssl_utc(end))


@contextmanager
def provision_receiver(host, remote, local, validity):
    directory = shlex.quote(f"{remote}/{TLS_FIXTURE_DIR}")
    ssh_output(host, f"umask 077 && mkdir {directory}")
    try:
        command = ("umask 077 && openssl req -new -newkey ed25519 -nodes "
                   f"-subj {shlex.quote('/CN=' + mtls_resume.RECEIVER)} -keyout server.key")
        csr = ssh_output(host, f"cd {directory} && {command} 2>/dev/null")
        mtls_resume.create_certificates(local, validity=validity, remote_server_csr=csr)

        # Only public certificates are copied. The sender, CA and receiver
        # each keep the corresponding private key on their own host.
        command = f"cd {directory} && umask 077 && cat > server.pem"
        subprocess.run([*SSH, host, command], input=(local / "server.pem").read_bytes(),
                       check=True, timeout=tcp_restart.TIMEOUT)
        command = f"cd {directory} && umask 077 && cat > trusted.pem"
        subprocess.run([*SSH, host, command], input=(local / "trusted.pem").read_bytes(),
                       check=True, timeout=tcp_restart.TIMEOUT)
        yield
    finally:
        ssh_output(host, f"cd {directory} && rm -f -- server.key")


def tls_receiver(host, work, remote, label, mode):
    return forwarded_tcp(host, work, remote, label, [
        "python3.11", "-m", "tests.poc_dataplane.mtls_resume", mode, TLS_FIXTURE_DIR,
    ])


def interrupt(host, work, remote, local, first, second, prefix):
    with tls_receiver(host, work, remote, "tls-initial", "--interrupt-receiver") as (receiver, port):
        with mtls_resume.connect(port, mtls_resume.context(local, "client")) as (connection, reader):
            tcp_restart.require_equal(connection.version(), "TLSv1.3")
            tcp_restart.send_frame(connection, reader, first)
            connection.sendall(second.encode()[:HEADER.size + tcp_restart.PARTIAL_PAYLOAD])
            tcp_restart.require_equal(tcp_restart.event(receiver),
                                      {"partial_payload_bytes": tcp_restart.PARTIAL_PAYLOAD})
        # The authenticated socket closed mid-frame. The restarted receiver
        # must use the old durable cursor rather than accept an incomplete frame.
        tcp_restart.require_equal(tcp_restart.event(receiver), {"disconnected": True, "credits_used": 0, **prefix})
        receiver.kill()
        tcp_restart.require_equal(receiver.wait(timeout=tcp_restart.TIMEOUT), -signal.SIGKILL)
        return receiver.pid


def run(host, remote, *, inspect_spool=None):
    require_private_remote_directory(host, remote)
    remote_host, offset, validity = clock_window(host)
    with tempfile.TemporaryDirectory(prefix="cv-ssh-mtls-") as directory:
        local = Path(directory)
        data, frames, prefix, final = tcp_restart.fixture()
        with provision_receiver(host, remote, local, validity):
            original = interrupt(host, local, remote, local, *frames[:2], prefix)
            spool_dir = f"{remote}/{TLS_FIXTURE_DIR}"
            if inspect_spool is not None:
                inspect_spool(spool_dir, "interrupted")
            resumed, evidence = mtls_resume.resume_client(
                tls_receiver(host, local, remote, "tls-resume", "--receiver"), local, frames, prefix, final,
            )
            if resumed == original:
                raise AssertionError("receiver PID did not change after termination")
            if inspect_spool is not None:
                inspect_spool(spool_dir, "resumed")
            retrieved = read_remote_spool(host, spool_dir, final)
            tcp_restart.require_equal(retrieved, data)
    return {
        "transport": "TLSv1.3 over SSH local forwarding", "sender_host": socket.gethostname(),
        "receiver_host": remote_host, "receiver_processes": [original, resumed],
        "resume": evidence, "final": final, "partial_payload_bytes": tcp_restart.PARTIAL_PAYLOAD,
        "receiver_clock_offset_seconds": [round(bound, 3) for bound in offset],
        "certificate_validity_utc": {"not_before": validity[1], "not_after": validity[3]},
        "verified_bytes": len(retrieved), "private_keys_transferred": False,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ssh_target", help="authorized SSH destination with verified host key")
    parser.add_argument("remote_directory", help="unused private /var/tmp fixture directory")
    args = parser.parse_args()
    print(json.dumps(run(args.ssh_target, args.remote_directory), sort_keys=True))


if __name__ == "__main__":
    main()
