"""Disposable mutual TLS acceptance for the CV-019 loopback frame fixture."""

from contextlib import closing, contextmanager
import json
import os
from pathlib import Path
import socket
import ssl
import subprocess
import sys
import tempfile

from tests.poc_dataplane.stream import MAX_FRAME, Credits, Spool
from tests.poc_dataplane.tcp_restart import (
    IDENTITY, TIMEOUT, acknowledge, checkpoint, fixture, receiver_process,
    require_equal, send_frame, send_record, status,
)

RECEIVER = "receiver.cryo.test"
SENDER = "sender.cryo.test"


def create_certificates(root):
    def openssl(*args):
        subprocess.run(["openssl", *args], cwd=root, capture_output=True, check=True, timeout=TIMEOUT)

    for ca in ("trusted", "unrelated"):
        openssl("req", "-x509", "-newkey", "ed25519", "-nodes", "-days", "2",
                "-subj", f"/CN={ca}.cryo.test", "-addext", "basicConstraints=critical,CA:TRUE",
                "-addext", "keyUsage=critical,keyCertSign", "-keyout", f"{ca}.key", "-out", f"{ca}.pem")

    for role, hostname, use in (("server", RECEIVER, "serverAuth"), ("client", SENDER, "clientAuth")):
        openssl("req", "-new", "-newkey", "ed25519", "-nodes", "-subj", f"/CN={hostname}",
                "-keyout", f"{role}.key", "-out", f"{role}.csr")
        extensions = root / f"{role}.ext"
        extensions.write_text(f"basicConstraints=critical,CA:FALSE\n"
                              f"keyUsage=critical,digitalSignature\n"
                              f"extendedKeyUsage={use}\nsubjectAltName=DNS:{hostname}\n")
        serial = "10" if role == "server" else "11"
        openssl("x509", "-req", "-in", f"{role}.csr", "-days", "2",
                "-CA", "trusted.pem", "-CAkey", "trusted.key", "-set_serial", serial,
                "-extfile", extensions.name, "-out", f"{role}.pem")


def context(root, role, ca="trusted", *, certificate=True):
    server = role == "server"
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER if server else ssl.PROTOCOL_TLS_CLIENT)
    tls.minimum_version = ssl.TLSVersion.TLSv1_3
    tls.verify_mode = ssl.CERT_REQUIRED
    tls.load_verify_locations(root / f"{ca}.pem")
    if certificate:
        tls.load_cert_chain(root / f"{role}.pem", root / f"{role}.key")
    return tls


@contextmanager
def accept(listener, tls):
    raw, address = listener.accept()
    with raw:
        require_equal(address[0], "127.0.0.1")
        raw.settimeout(TIMEOUT)
        with tls.wrap_socket(raw, server_side=True) as connection:
            require_equal(connection.getpeercert()["subjectAltName"], (("DNS", SENDER),))
            yield connection


@contextmanager
def connect(port, tls):
    with (socket.create_connection(("127.0.0.1", port), TIMEOUT) as raw,
          tls.wrap_socket(raw, server_hostname=RECEIVER) as connection,
          connection.makefile("rb") as reader):
        yield connection, reader


def receive_resume(root):
    tls = context(root, "server")
    credits = Credits(MAX_FRAME)
    with closing(Spool(root / "spool.db", IDENTITY)) as spool, socket.socket() as listener:
        prefix = checkpoint(spool)
        listener.settimeout(TIMEOUT)
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        status(pid=os.getpid(), port=listener.getsockname()[1])

        denied = []
        for reason in ("PEER_DID_NOT_RETURN_A_CERTIFICATE", "TLSV1_ALERT_UNKNOWN_CA"):
            try:
                with accept(listener, tls):
                    raise AssertionError("unauthenticated sender reached the frame protocol")
            except ssl.SSLError as exc:
                require_equal(exc.reason, reason)
            require_equal(checkpoint(spool), prefix)
            require_equal((credits.used, credits.peak), (0, 0))
            denied.append(reason)

        with accept(listener, tls) as connection, connection.makefile("rb", buffering=0) as reader:
            send_record(connection, tls=connection.version(), sender=SENDER, denied=denied, **prefix)
            acknowledge(connection, reader, spool, credits)
            require_equal(checkpoint(spool), prefix)
            for _ in range(2):
                acknowledge(connection, reader, spool, credits)
            send_record(connection, credits_used=credits.used, credits_peak=credits.peak, **checkpoint(spool))


def run():
    with tempfile.TemporaryDirectory(prefix="cryo-mtls-") as path:
        root = Path(path)
        create_certificates(root)
        data, frames, prefix, final = fixture()
        with closing(Spool(root / "spool.db", IDENTITY)) as spool:
            spool.store(frames[0])

        command = [sys.executable, "-m", "tests.poc_dataplane.mtls_resume", "--receiver", str(root)]
        with receiver_process(command) as (receiver, port):
            try:
                with connect(port, context(root, "client", certificate=False)) as (_, reader):
                    reader.readline()  # TLS 1.3 may deliver the server alert after client handshake.
            except ssl.SSLError as exc:
                require_equal(exc.reason, "TLSV13_ALERT_CERTIFICATE_REQUIRED")
            else:
                raise AssertionError("expected server to require a client certificate")

            try:
                with connect(port, context(root, "client", ca="unrelated")):
                    raise AssertionError("sender accepted a receiver signed by the wrong CA")
            except ssl.SSLCertVerificationError as exc:
                require_equal(exc.reason, "CERTIFICATE_VERIFY_FAILED")

            with connect(port, context(root, "client")) as (connection, reader):
                require_equal(connection.getpeercert()["subjectAltName"], (("DNS", RECEIVER),))
                evidence = json.loads(reader.readline())
                require_equal(evidence, {"tls": "TLSv1.3", "sender": SENDER,
                                          "denied": ["PEER_DID_NOT_RETURN_A_CERTIFICATE",
                                                     "TLSV1_ALERT_UNKNOWN_CA"], **prefix})
                for frame in frames:
                    send_frame(connection, reader, frame)
                require_equal(json.loads(reader.readline()),
                              {"credits_used": 0, "credits_peak": MAX_FRAME, **final})
            require_equal(receiver.wait(timeout=TIMEOUT), 0)

        with closing(Spool(root / "spool.db", IDENTITY)) as spool:
            require_equal(checkpoint(spool), final)
            chunks = spool.db.execute("SELECT payload FROM segments ORDER BY seq").fetchall()
            require_equal(b"".join(chunk for chunk, in chunks), data)
        return {"sender_pid": os.getpid(), "receiver_pid": receiver.pid, "resume": evidence, "final": final}


if __name__ == "__main__":
    if len(sys.argv) == 1:
        print(json.dumps(run(), sort_keys=True))
    elif len(sys.argv) == 3 and sys.argv[1] == "--receiver":
        receive_resume(Path(sys.argv[2]))
    else:
        raise SystemExit("usage: python -m tests.poc_dataplane.mtls_resume")
