"""Run the CV-019 durable resume fixture between isolated loopback TCP processes."""

from contextlib import closing, contextmanager
from dataclasses import asdict, replace
from hashlib import sha256, shake_256
from pathlib import Path
import json
import os
import selectors
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile

from tests.poc_dataplane.stream import HEADER, MAX_FRAME, Ack, Credits, Frame, Rejected, Spool, receive

IDENTITY = (2, 3, 4, 5, 6, 7)
FRAME_SIZES = (4096, MAX_FRAME, 3113)
PARTIAL_PAYLOAD = 21321
TIMEOUT = 10


def send_record(connection, **fields):
    connection.sendall(json.dumps(fields).encode() + b"\n")


def require_equal(actual, expected):
    if actual != expected:
        raise AssertionError(f"expected {expected!r}, got {actual!r}")


def status(**fields):
    print(json.dumps(fields), flush=True)


class PartialReader:
    def __init__(self, reader):
        self.reader = reader
        self.consumed = 0

    def readinto(self, buffer):
        count = self.reader.readinto(buffer)
        self.consumed += count
        if count and self.consumed == HEADER.size + PARTIAL_PAYLOAD:
            status(partial_payload_bytes=PARTIAL_PAYLOAD)
        return count


@contextmanager
def accepted(listener):
    connection, address = listener.accept()
    with connection:
        require_equal(address[0], "127.0.0.1")
        connection.settimeout(TIMEOUT)
        with connection.makefile("rb", buffering=0) as reader:
            yield connection, reader


def acknowledge(connection, reader, spool, credits):
    with receive(reader, IDENTITY, credits) as (incoming, transport):
        send_record(connection, **asdict(transport))
        durable = spool.store(incoming)
    send_record(connection, **asdict(durable))


def checkpoint(spool):
    return {"checkpoint": list(spool.checkpoint()), "sha256": spool.digest().hex()}


def initial_receiver(listener, spool, credits, *, accept_connection=accepted):
    with accept_connection(listener) as (connection, reader):
        acknowledge(connection, reader, spool, credits)
        prefix = checkpoint(spool)
        try:
            with receive(PartialReader(reader), IDENTITY, credits):
                raise AssertionError("incomplete frame was admitted")
        except EOFError:
            require_equal(credits.used, 0)
            require_equal(checkpoint(spool), prefix)
    status(disconnected=True, credits_used=credits.used, **prefix)
    # Keep the spool open until the sender kills this process.
    sys.stdin.buffer.read(1)
    raise AssertionError("sender exited without killing the interrupted receiver")


def resumed_receiver(listener, spool, credits):
    prefix = checkpoint(spool)
    for expected_error in ("frame identity, order or size", "frame identity, order or size", "payload hash"):
        with accepted(listener) as (connection, reader):
            try:
                with receive(reader, IDENTITY, credits):
                    raise AssertionError("foreign or damaged frame was admitted")
            except Rejected as exc:
                require_equal(str(exc), expected_error)
                require_equal(credits.used, 0)
                require_equal(checkpoint(spool), prefix)
                send_record(connection, rejected=str(exc), **prefix)

    with accepted(listener) as (connection, reader):
        send_record(connection, **prefix)
        acknowledge(connection, reader, spool, credits)  # Exact retransmission of frame 0.
        require_equal(checkpoint(spool), prefix)
        acknowledge(connection, reader, spool, credits)
        acknowledge(connection, reader, spool, credits)
        require_equal(credits.used, 0)
        send_record(connection, credits_used=credits.used, **checkpoint(spool))


def receiver(mode, path):
    serve = {"initial": initial_receiver, "resumed": resumed_receiver}[mode]
    with closing(Spool(path, IDENTITY)) as spool, socket.socket() as listener:
        listener.settimeout(TIMEOUT)
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        status(port=listener.getsockname()[1], pid=os.getpid())
        serve(listener, spool, Credits(MAX_FRAME))


def event(process):
    with selectors.DefaultSelector() as watcher:
        watcher.register(process.stdout, selectors.EVENT_READ)
        if not watcher.select(TIMEOUT):
            raise TimeoutError("receiver status event timed out")
        line = process.stdout.readline()
        if not line:
            process.wait(timeout=TIMEOUT)
            raise RuntimeError(f"receiver exited before status event with code {process.returncode}")
        return json.loads(line)


def start_receiver(mode, path):
    return receiver_process([sys.executable, "-m", "tests.poc_dataplane.tcp_restart", "--receiver", mode, str(path)])


@contextmanager
def receiver_process(command):
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0) as process:
        try:
            ready = event(process)
            require_equal(ready["pid"], process.pid)
            yield process, ready["port"]
        finally:
            if process.poll() is None:
                process.kill()
            process.wait(timeout=TIMEOUT)


@contextmanager
def connect(port):
    with (socket.create_connection(("127.0.0.1", port), TIMEOUT) as connection,
          connection.makefile("rb") as reader):
        yield connection, reader


def send_frame(connection, reader, frame):
    connection.sendall(frame.encode())
    end = frame.offset + len(frame.payload)
    for level in ("TRANSPORT", "SPOOL_DURABLE"):
        require_equal(json.loads(reader.readline()), asdict(Ack(level, frame.seq, end)))


def interrupt(path, first, second, prefix, *, launch=start_receiver):
    with launch("initial", path) as (process, port):
        with connect(port) as (connection, reader):
            send_frame(connection, reader, first)
            connection.sendall(second.encode()[:HEADER.size + PARTIAL_PAYLOAD])
            require_equal(event(process), {"partial_payload_bytes": PARTIAL_PAYLOAD})
            connection.shutdown(socket.SHUT_WR)
            require_equal(reader.readline(), b"")
        require_equal(event(process), {"disconnected": True, "credits_used": 0, **prefix})
        process.kill()
        require_equal(process.wait(timeout=TIMEOUT), -signal.SIGKILL)
        return process.pid


def resume(path, frames, prefix, final, *, launch=start_receiver):
    with launch("resumed", path) as (process, port):
        second = frames[1]
        for field in (0, 1):
            wrong_binding = list(IDENTITY)
            wrong_binding[field] += 1
            wrong_header = replace(second, identity=tuple(wrong_binding)).encode()[:HEADER.size]
            with connect(port) as (connection, reader):
                # Leave the send half open. Rejection must arrive without the payload or EOF.
                connection.sendall(wrong_header)
                require_equal(json.loads(reader.readline()), {
                    "rejected": "frame identity, order or size", **prefix,
                })

        corrupted = bytes([second.payload[0] ^ 1]) + second.payload[1:]
        with connect(port) as (connection, reader):
            connection.sendall(replace(second, payload=corrupted).encode())
            require_equal(json.loads(reader.readline()), {"rejected": "payload hash", **prefix})

        with connect(port) as (connection, reader):
            require_equal(json.loads(reader.readline()), prefix)
            for frame in frames:  # Replay frame 0, then continue at the durable boundary.
                send_frame(connection, reader, frame)
            require_equal(json.loads(reader.readline()), {"credits_used": 0, **final})
        require_equal(process.wait(timeout=TIMEOUT), 0)
        return process.pid


def fixture():
    data = shake_256(b"CryoVault CV-019 TCP resume fixture").digest(sum(FRAME_SIZES))
    frames = []
    offset = 0
    for seq, size in enumerate(FRAME_SIZES):
        payload = data[offset:offset + size]
        frames.append(Frame(IDENTITY, seq, offset, payload, sha256(payload).digest()))
        offset += size
    prefix = {"checkpoint": [1, len(frames[0].payload)], "sha256": frames[0].digest.hex()}
    final = {"checkpoint": [len(frames), offset], "sha256": sha256(data).hexdigest()}
    return data, frames, prefix, final


def run():
    with tempfile.TemporaryDirectory(prefix="cryo-tcp-restart-") as root:
        source = Path(root) / "source"
        spool = Path(root) / "spool.db"
        data, frames, prefix, final = fixture()
        source.write_bytes(data)
        first, second, _ = frames
        old_pid = interrupt(spool, first, second, prefix)
        new_pid = resume(spool, frames, prefix, final)
        if old_pid == new_pid or os.getpid() in (old_pid, new_pid):
            raise AssertionError("expected three distinct sender and receiver process IDs")

        with closing(sqlite3.connect(spool.as_uri() + "?mode=ro", uri=True)) as db:
            rows = db.execute("SELECT seq, offset, payload, digest FROM segments ORDER BY seq").fetchall()
            require_equal(rows, [(f.seq, f.offset, f.payload, f.digest) for f in frames])
            require_equal(list(db.execute("SELECT next_seq, next_offset FROM checkpoint").fetchone()),
                          final["checkpoint"])
        require_equal(source.read_bytes(), b"".join(row[2] for row in rows))
        return {
            "sender_pid": os.getpid(),
            "previous_receiver_pid": old_pid,
            "resumed_receiver_pid": new_pid,
            "partial_payload_bytes": PARTIAL_PAYLOAD,
            "resume": prefix,
            "final": final,
            "rejected": ["wrong_session", "wrong_attempt", "corrupt_payload"],
        }


if __name__ == "__main__":
    if len(sys.argv) == 1:
        print(json.dumps(run(), sort_keys=True))
    elif len(sys.argv) == 4 and sys.argv[1] == "--receiver":
        receiver(sys.argv[2], Path(sys.argv[3]))
    else:
        raise SystemExit("usage: python -m tests.poc_dataplane.tcp_restart")
