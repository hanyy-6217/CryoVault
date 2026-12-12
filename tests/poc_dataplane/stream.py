"""Disposable socket data-plane fixture for CV-019."""

from contextlib import contextmanager
from dataclasses import dataclass
from hashlib import sha256
from math import isfinite
import sqlite3
import struct
from threading import Condition, Event
from time import monotonic

# stream, attempt, copy, owner epoch, stop epoch, volume generation, seq, offset,
# payload bytes, payload digest
HEADER = struct.Struct("!8QI32s")
MAX_FRAME = 64 * 1024
MAX_OFFSET = (1 << 63) - 1


class Rejected(ValueError):
    pass


@dataclass(frozen=True)
class Frame:
    identity: tuple
    seq: int
    offset: int
    payload: bytes | bytearray
    digest: bytes

    def validate(self, identity):
        size = len(self.payload)
        if (self.identity != identity or not 0 < size <= MAX_FRAME or
                not 0 <= self.seq < MAX_OFFSET or not 0 <= self.offset <= MAX_OFFSET - size):
            raise Rejected("frame identity, order or size")
        if sha256(self.payload).digest() != self.digest:
            raise Rejected("payload hash")

    def encode(self):
        return HEADER.pack(*self.identity, self.seq, self.offset, len(self.payload), self.digest) + self.payload


@dataclass(frozen=True)
class Ack:
    level: str
    seq: int
    offset: int


class Credits:
    """Shared byte budget for transport buffers held by multiple streams."""

    def __init__(self, limit):
        if limit <= 0:
            raise ValueError("positive buffer limit required")
        self.limit = limit
        self.used = 0
        self.peak = 0
        self.stalled = Event()
        self.stopped = False
        self.changed = Condition()

    @contextmanager
    def reserve(self, size, *, deadline=None):
        if not 0 < size <= self.limit:
            raise Rejected("payload exceeds available credit window")
        if deadline is not None and not isfinite(deadline):
            raise ValueError("credit deadline must be finite")
        with self.changed:
            if self.used + size > self.limit:
                self.stalled.set()
            timeout = None if deadline is None else max(0, deadline - monotonic())
            ready = self.changed.wait_for(lambda: self.stopped or self.used + size <= self.limit, timeout)
            if self.stopped:
                raise InterruptedError("transport canceled")
            if not ready or (deadline is not None and monotonic() >= deadline):
                raise TimeoutError("transport credit deadline expired")
            self.used += size
            self.peak = max(self.peak, self.used)
        try:
            yield
        finally:
            with self.changed:
                self.used -= size
                self.changed.notify_all()

    def cancel(self):
        with self.changed:
            self.stopped = True
            self.changed.notify_all()


def read_exact(reader, size):
    data = bytearray(size)
    view = memoryview(data)
    while view:
        count = reader.readinto(view)
        if not count:
            raise EOFError("stream disconnected mid-frame")
        view = view[count:]
    return data


@contextmanager
def receive(reader, identity, credits, *, credit_deadline=None):
    fields = HEADER.unpack(read_exact(reader, HEADER.size))
    binding = fields[:6]
    seq, offset, size, digest = fields[6:]
    if (binding != identity or not 0 < size <= MAX_FRAME or
            seq >= MAX_OFFSET or offset > MAX_OFFSET - size):
        raise Rejected("frame identity, order or size")
    with credits.reserve(size, deadline=credit_deadline):
        frame = Frame(binding, seq, offset, read_exact(reader, size), digest)
        frame.validate(identity)
        yield frame, Ack("TRANSPORT", seq, offset + size)


class Spool:
    """Single-identity, durable local fixture. SQLite is confined to the PoC."""

    def __init__(self, path, identity):
        self.identity = identity
        encoded_identity = struct.pack("!6Q", *identity)
        self.db = sqlite3.connect(path)
        try:
            self.db.execute("PRAGMA synchronous=FULL")
            with self.db:
                self.db.execute("BEGIN IMMEDIATE")
                self.db.execute("""
                  CREATE TABLE IF NOT EXISTS checkpoint (
                    id INTEGER PRIMARY KEY CHECK(id=1),
                    identity BLOB NOT NULL,
                    next_seq INTEGER NOT NULL,
                    next_offset INTEGER NOT NULL
                  )
                """)
                self.db.execute("""
                  CREATE TABLE IF NOT EXISTS segments (
                    seq INTEGER PRIMARY KEY,
                    offset INTEGER NOT NULL,
                    payload BLOB NOT NULL,
                    digest BLOB NOT NULL
                  )
                """)
                self.db.execute("INSERT OR IGNORE INTO checkpoint VALUES(1, ?, 0, 0)", (encoded_identity,))
                actual, = self.db.execute("SELECT identity FROM checkpoint").fetchone()
                if actual != encoded_identity:
                    raise Rejected("spool identity does not match")
                # Do not expose a resume boundary before verifying the local
                # prefix it claims. Hold one database snapshot for the check.
                self._verify_checkpoint()
        except Exception:
            self.db.close()
            raise

    def checkpoint(self):
        return self.db.execute("SELECT next_seq, next_offset FROM checkpoint").fetchone()

    def store(self, frame, *, interrupted=False):
        frame.validate(self.identity)
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            seq, offset = self.checkpoint()
            if frame.seq < seq:
                row = self.db.execute("SELECT offset, payload, digest FROM segments WHERE seq=?",
                                      (frame.seq,)).fetchone()
                if row != (frame.offset, frame.payload, frame.digest):
                    raise Rejected("durable duplicate differs")
            else:
                if (seq, offset) != (frame.seq, frame.offset):
                    raise Rejected("frame is not at the durable boundary")
                self.db.execute("INSERT INTO segments VALUES(?, ?, ?, ?)",
                                (seq, offset, frame.payload, frame.digest))
                self.db.execute("UPDATE checkpoint SET next_seq=?, next_offset=?",
                                (seq + 1, offset + len(frame.payload)))
                if interrupted:
                    raise InterruptedError("injected before spool commit")
        return Ack("SPOOL_DURABLE", frame.seq, frame.offset + len(frame.payload))

    def digest(self):
        whole = sha256()
        with self.db:
            self.db.execute("BEGIN")
            self._verify_checkpoint(whole)
        return whole.digest()

    def _verify_checkpoint(self, whole=None):
        seq = offset = 0
        for actual_seq, actual_offset, data, digest in self.db.execute(
                """SELECT seq, offset,
                          CASE WHEN typeof(payload)='blob' AND length(payload) BETWEEN 1 AND ?
                               THEN payload END,
                          CASE WHEN typeof(digest)='blob' AND length(digest)=32 THEN digest END
                   FROM segments ORDER BY seq""", (MAX_FRAME,)):
            if (data is None or digest is None or seq >= MAX_OFFSET or len(data) > MAX_OFFSET - offset
                    or (seq, offset) != (actual_seq, actual_offset) or sha256(data).digest() != digest):
                raise Rejected("corrupt durable spool segment")
            if whole is not None:
                whole.update(data)
            seq += 1
            offset += len(data)
        if (seq, offset) != self.checkpoint():
            raise Rejected("durable checkpoint does not match segment range")

    def close(self):
        self.db.close()
