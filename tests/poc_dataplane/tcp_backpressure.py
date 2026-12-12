"""AT-039 two simultaneous TCP streams with a bounded credit wait."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import asdict
from hashlib import sha256, shake_256
import json
from pathlib import Path
import socket
import tempfile
from threading import Event
from time import monotonic

from tests.poc_dataplane.stream import HEADER, MAX_FRAME, Ack, Credits, Frame, Spool, receive
from tests.poc_dataplane.tcp_restart import TIMEOUT, accepted, connect, require_equal, send_frame, send_record

WAIT_SECONDS = 0.35
SLOW = (10, 1, 2, 3, 4, 5)
FAST = (20, 1, 2, 3, 4, 5)


class CountReads:
    def __init__(self, reader):
        self.reader = reader
        self.bytes_read = 0

    def readinto(self, buffer):
        count = self.reader.readinto(buffer)
        self.bytes_read += count
        return count


def listen():
    listener = socket.socket()
    listener.settimeout(TIMEOUT)
    listener.bind(("127.0.0.1", 0))
    listener.listen()
    return listener


def application_frame(identity, size):
    payload = shake_256(str(identity).encode()).digest(size)
    return Frame(identity, 0, 0, payload, sha256(payload).digest())


def slow_receiver(path, listener, credits, received, settle):
    with closing(Spool(path, SLOW)) as spool, accepted(listener) as (connection, reader):
        with receive(reader, SLOW, credits) as (frame, transport):
            received.set()
            assert settle.wait(TIMEOUT), "slow receiver never released"
            send_record(connection, **asdict(transport))
            durable = spool.store(frame)
        send_record(connection, **asdict(durable))
        return spool.checkpoint(), spool.digest()


def waiting_receiver(path, listener, credits, timeout_observed):
    with closing(Spool(path, FAST)) as spool:
        with accepted(listener) as (connection, reader):
            counting = CountReads(reader)
            started = monotonic()
            try:
                with receive(counting, FAST, credits, credit_deadline=started + WAIT_SECONDS):
                    raise AssertionError("fast stream bypassed the exhausted shared window")
            except TimeoutError as error:
                require_equal(str(error), "transport credit deadline expired")
            elapsed = monotonic() - started
            assert elapsed >= WAIT_SECONDS
            require_equal(counting.bytes_read, HEADER.size)
            require_equal(spool.checkpoint(), (0, 0))
            send_record(connection, backpressure=True, payload_bytes_read=0, checkpoint=[0, 0])
            assert timeout_observed.wait(TIMEOUT), "sender did not observe backpressure response"
        with accepted(listener) as (connection, reader):
            with receive(reader, FAST, credits, credit_deadline=monotonic() + TIMEOUT) as (frame, transport):
                send_record(connection, **asdict(transport))
                durable = spool.store(frame)
            send_record(connection, **asdict(durable))
            return spool.checkpoint(), spool.digest(), elapsed


def run():
    credits = Credits(MAX_FRAME)
    received, settle, timeout_observed = Event(), Event(), Event()
    slow, fast = application_frame(SLOW, MAX_FRAME), application_frame(FAST, 4096)
    with (tempfile.TemporaryDirectory(prefix="cryo-credit-") as directory,
          closing(listen()) as slow_listener, closing(listen()) as fast_listener,
          ThreadPoolExecutor(max_workers=2) as pool):
        root = Path(directory)
        slow_result = pool.submit(slow_receiver, root / "slow.sqlite", slow_listener, credits, received, settle)
        fast_result = pool.submit(waiting_receiver, root / "fast.sqlite", fast_listener, credits, timeout_observed)
        try:
            with connect(slow_listener.getsockname()[1]) as (slow_client, slow_reader):
                slow_client.sendall(slow.encode())
                assert received.wait(TIMEOUT), "slow stream never acquired credits"
                with connect(fast_listener.getsockname()[1]) as (fast_client, fast_reader):
                    fast_client.sendall(fast.encode())
                    assert credits.stalled.wait(TIMEOUT), "fast stream never waited for credits"
                    require_equal(json.loads(fast_reader.readline()),
                                  {"backpressure": True, "payload_bytes_read": 0, "checkpoint": [0, 0]})
                    timeout_observed.set()
                require_equal(credits.used, MAX_FRAME)
                settle.set()
                for level in ("TRANSPORT", "SPOOL_DURABLE"):
                    require_equal(json.loads(slow_reader.readline()), asdict(Ack(level, 0, len(slow.payload))))
            with connect(fast_listener.getsockname()[1]) as (fast_client, fast_reader):
                send_frame(fast_client, fast_reader, fast)
        finally:
            settle.set()
            timeout_observed.set()
        require_equal(slow_result.result(timeout=TIMEOUT), ((1, len(slow.payload)), slow.digest))
        checkpoint, digest, elapsed = fast_result.result(timeout=TIMEOUT)
        require_equal((checkpoint, digest), ((1, len(fast.payload)), fast.digest))
        require_equal((credits.used, credits.peak), (0, MAX_FRAME))
        return {"credit_limit": credits.limit, "peak_credits": credits.peak, "remaining_credits": credits.used,
                "expired_wait_ms": round(elapsed * 1000, 3), "payload_bytes_read_on_expiry": 0,
                "slow_durable_bytes": len(slow.payload), "retry_durable_bytes": len(fast.payload)}


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("assertions are required")
    print(json.dumps(run(), sort_keys=True))
