"""AT-039 loopback TCP frame deadline and durable resume under uneven delivery."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from dataclasses import asdict
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep

from tests.poc_dataplane.stream import HEADER, MAX_FRAME, Ack, Credits, Spool, receive
from tests.poc_dataplane.tcp_backpressure import listen
from tests.poc_dataplane.tcp_restart import (
    IDENTITY, PARTIAL_PAYLOAD, TIMEOUT, accepted, checkpoint, connect, fixture, require_equal, send_record,
)

FRAME_SECONDS = 0.75


class DeadlineReader:
    def __init__(self, connection, deadline):
        self.connection = connection
        self.deadline = deadline
        self.bytes_read = 0

    def readinto(self, buffer):
        remaining = self.deadline - monotonic()
        if remaining <= 0:
            raise TimeoutError("frame deadline expired")
        self.connection.settimeout(remaining)
        try:
            count = self.connection.recv_into(buffer)
        except TimeoutError as error:
            raise TimeoutError("frame deadline expired") from error
        self.bytes_read += count
        if monotonic() >= self.deadline:
            raise TimeoutError("frame deadline expired")
        return count


@contextmanager
def receive_tcp(connection, reader, credits):
    original_timeout = connection.gettimeout()
    try:
        with receive(reader, IDENTITY, credits, credit_deadline=reader.deadline) as received:
            connection.settimeout(original_timeout)
            yield received
    finally:
        connection.settimeout(original_timeout)


def acknowledge(connection, spool, credits):
    reader = DeadlineReader(connection, monotonic() + TIMEOUT)
    with receive_tcp(connection, reader, credits) as (frame, transport):
        send_record(connection, **asdict(transport))
        durable = spool.store(frame)
    send_record(connection, **asdict(durable))


def serve(listener, path, credits, prefix, frame_count):
    with closing(Spool(path, IDENTITY)) as spool, accepted(listener) as (connection, _):
        acknowledge(connection, spool, credits)
        require_equal(checkpoint(spool), prefix)
        send_record(connection, start_partial=True)
        started = monotonic()
        reader = DeadlineReader(connection, started + FRAME_SECONDS)
        try:
            with receive_tcp(connection, reader, credits):
                raise AssertionError("partial frame unexpectedly received")
        except TimeoutError as error:
            require_equal(str(error), "frame deadline expired")
        elapsed = monotonic() - started
        require_equal(reader.bytes_read, HEADER.size + PARTIAL_PAYLOAD)
        require_equal(credits.used, 0)
        require_equal(checkpoint(spool), prefix)
        require_equal(connection.gettimeout(), TIMEOUT)
        send_record(connection, expired=True, partial_payload_bytes=PARTIAL_PAYLOAD, **checkpoint(spool))

    with closing(Spool(path, IDENTITY)) as spool, accepted(listener) as (connection, _):
        send_record(connection, **checkpoint(spool))
        for _ in range(frame_count):
            acknowledge(connection, spool, credits)
        return elapsed, checkpoint(spool)


def send_unevenly(connection, response, frame):
    encoded = frame.encode()
    start = 0
    for end, delay in ((17, 0.01), (HEADER.size + 61, 0.04), (len(encoded), 0.02)):
        connection.sendall(encoded[start:end])
        sleep(delay)
        start = end
    for level in ("TRANSPORT", "SPOOL_DURABLE"):
        require_equal(json.loads(response.readline()), asdict(Ack(level, frame.seq, frame.offset + len(frame.payload))))


def run():
    _, frames, prefix, final = fixture()
    credits = Credits(MAX_FRAME)
    with (TemporaryDirectory(prefix="cryo-frame-deadline-") as directory,
          closing(listen()) as listener, ThreadPoolExecutor(max_workers=1) as pool):
        port = listener.getsockname()[1]
        future = pool.submit(serve, listener, Path(directory) / "spool.sqlite", credits, prefix, len(frames))
        with connect(port) as (connection, response):
            send_unevenly(connection, response, frames[0])
            require_equal(json.loads(response.readline()), {"start_partial": True})
            partial = frames[1].encode()[:HEADER.size + PARTIAL_PAYLOAD]
            connection.sendall(partial[:HEADER.size + 83])
            sleep(0.30)
            connection.sendall(partial[HEADER.size + 83:HEADER.size + 201])
            sleep(0.20)
            connection.sendall(partial[HEADER.size + 201:])
            require_equal(json.loads(response.readline()), {
                "expired": True, "partial_payload_bytes": PARTIAL_PAYLOAD, **prefix,
            })
        with connect(port) as (connection, response):
            require_equal(json.loads(response.readline()), prefix)
            for frame in frames:
                send_unevenly(connection, response, frame)
        elapsed, durable = future.result(timeout=TIMEOUT)
        require_equal(durable, final)
        require_equal((credits.peak, credits.used), (MAX_FRAME, 0))
        if not FRAME_SECONDS <= elapsed < FRAME_SECONDS + 0.25:
            raise AssertionError(f"delivery gaps shifted the frame deadline: {elapsed:.3f}s")
        return {"frame_budget_ms": FRAME_SECONDS * 1000, "elapsed_ms": round(elapsed * 1000, 3),
                "partial_payload_bytes": PARTIAL_PAYLOAD, "resume": prefix, "durable": durable,
                "peak_credits": credits.peak, "remaining_credits": credits.used}


if __name__ == "__main__":
    print(json.dumps(run(), sort_keys=True))
