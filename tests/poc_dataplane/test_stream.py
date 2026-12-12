from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
from hashlib import sha256
from io import BytesIO
from pathlib import Path
import shutil
import socket
import tempfile
from threading import Event
from time import monotonic
import unittest

from tests.poc_dataplane.mtls_resume import run as run_mtls_resume
from tests.poc_dataplane.stream import HEADER, MAX_FRAME, Ack, Credits, Frame, Rejected, Spool, receive
from tests.poc_dataplane.tcp_backpressure import run as run_tcp_backpressure
from tests.poc_dataplane.tcp_frame_deadline import run as run_tcp_frame_deadline
from tests.poc_dataplane.tcp_restart import run as run_tcp_restart

IDENTITY = (2, 3, 4, 5, 6, 7)
FIRST = b"first payload"
SECOND = b"next payload"


def frame(seq, offset, data):
    return Frame(IDENTITY, seq, offset, data, sha256(data).digest())


def send_partial(payload):
    left, right = socket.socketpair()
    left.settimeout(5)
    right.settimeout(5)
    left.sendall(payload)
    return left, right


class StreamProbe(unittest.TestCase):
    @unittest.skipUnless(shutil.which("openssl"), "OpenSSL CLI required for disposable certificates")
    def test_mtls_peer_authentication_preserves_resume_boundary(self):
        result = run_mtls_resume()
        self.assertEqual(result["resume"]["tls"], "TLSv1.3")
        self.assertEqual(result["resume"]["checkpoint"], [1, 4096])
        self.assertEqual(result["final"]["checkpoint"], [3, 72745])
        self.assertNotEqual(result["sender_pid"], result["receiver_pid"])

    def test_tcp_midframe_restart_preserves_durable_spool(self):
        result = run_tcp_restart()
        self.assertEqual(result["resume"]["checkpoint"], [1, 4096])
        self.assertEqual(result["final"]["checkpoint"], [3, 72745])
        self.assertEqual(result["rejected"], ["wrong_session", "wrong_attempt", "corrupt_payload"])

    def test_resume_from_durable_boundary_with_duplicate_and_commit_interrupt(self):
        credits = Credits(MAX_FRAME)
        first = frame(0, 0, FIRST)
        second = frame(1, len(FIRST), SECOND)
        with tempfile.TemporaryDirectory(prefix="cryovault-stream-") as root:
            path = Path(root) / "spool.db"
            with closing(Spool(path, IDENTITY)) as spool:
                left, right = send_partial(first.encode() + second.encode()[:-1])
                with left, right, right.makefile("rb", buffering=0) as reader:
                    left.shutdown(socket.SHUT_WR)
                    with receive(reader, IDENTITY, credits) as (incoming, ack):
                        self.assertEqual(ack, Ack("TRANSPORT", 0, len(FIRST)))
                        self.assertEqual(spool.checkpoint(), (0, 0))
                        self.assertEqual(spool.store(incoming), Ack("SPOOL_DURABLE", 0, len(FIRST)))
                    with self.assertRaises(EOFError), receive(reader, IDENTITY, credits):
                        self.fail("incomplete frame admitted")
                self.assertEqual(credits.used, 0)
            with closing(Spool(path, IDENTITY)) as spool:
                self.assertEqual(spool.checkpoint(), (1, len(FIRST)))
                self.assertEqual(spool.digest(), sha256(FIRST).digest())
                self.assertEqual(spool.store(first), Ack("SPOOL_DURABLE", 0, len(FIRST)))
                self.assertEqual(spool.checkpoint(), (1, len(FIRST)))
                with self.assertRaisesRegex(Rejected, "duplicate differs"):
                    spool.store(frame(0, 0, b"another message"))
                with self.assertRaisesRegex(Rejected, "durable boundary"):
                    spool.store(frame(2, len(FIRST), SECOND))
                with receive(BytesIO(second.encode()), IDENTITY, credits) as (incoming, ack):
                    self.assertEqual(ack.level, "TRANSPORT")
                    with self.assertRaises(InterruptedError):
                        spool.store(incoming, interrupted=True)
                self.assertEqual(spool.checkpoint(), (1, len(FIRST)))
            with closing(Spool(path, IDENTITY)) as spool:
                self.assertEqual(spool.checkpoint(), (1, len(FIRST)))
                spool.store(second)
                self.assertEqual(spool.checkpoint(), (2, len(FIRST) + len(SECOND)))
                self.assertEqual(spool.digest(), sha256(FIRST + SECOND).digest())
                self.assertEqual(first.payload + second.payload, FIRST + SECOND)
            with self.assertRaisesRegex(Rejected, "spool identity"):
                Spool(path, (2, 4, 4, 5, 6, 7))

            with closing(Spool(path, IDENTITY)) as spool:
                with spool.db:
                    spool.db.execute("UPDATE segments SET payload=? WHERE seq=0", (b"corrupt",))
                with self.assertRaisesRegex(Rejected, "corrupt durable spool"):
                    spool.digest()

    def test_reject_wrong_binding_oversize_and_checksum(self):
        credits = Credits(MAX_FRAME)
        original = frame(0, 0, FIRST)
        for field in range(6):
            binding = list(IDENTITY)
            binding[field] += 1
            with self.subTest(field=field), self.assertRaisesRegex(Rejected, "identity"):
                with receive(BytesIO(replace(original, identity=tuple(binding)).encode()[:HEADER.size]),
                             IDENTITY, credits):
                    self.fail("foreign frame admitted")
        header = HEADER.pack(*IDENTITY, 0, 0, MAX_FRAME + 1, original.digest)
        with self.assertRaisesRegex(Rejected, "size"), receive(BytesIO(header), IDENTITY, credits):
            self.fail("oversized frame admitted")
        corrupted = replace(original, payload=b"\x00" * len(FIRST))
        with self.assertRaisesRegex(Rejected, "hash"), receive(BytesIO(corrupted.encode()), IDENTITY, credits):
            self.fail("corrupted frame admitted")
        self.assertEqual(credits.used, 0)

    def test_resume_rejects_unverified_durable_prefix(self):
        first = frame(0, 0, FIRST)
        second = frame(1, len(FIRST), SECOND)
        for name, sql, values, diagnostic in (
            ("damaged bytes", "UPDATE segments SET payload=?", (b"X" * len(FIRST),), "corrupt durable spool"),
            ("oversized frame", "UPDATE segments SET payload=zeroblob(?)", (MAX_FRAME + 1,), "corrupt durable spool"),
            ("unexpected SQLite type", "UPDATE segments SET payload=?", (FIRST.decode(),), "corrupt durable spool"),
            ("missing row", "DELETE FROM segments", (), "checkpoint does not match"),
            ("forged gap", "UPDATE checkpoint SET next_seq=2", (), "checkpoint does not match"),
        ):
            with self.subTest(name=name), tempfile.TemporaryDirectory(prefix="cryo-resume-") as root:
                path = Path(root) / "spool.db"
                with closing(Spool(path, IDENTITY)) as spool:
                    self.assertEqual(spool.store(first), Ack("SPOOL_DURABLE", 0, len(FIRST)))
                    with spool.db:
                        spool.db.execute(sql, values)
                # The constructor must reject the prefix before a sender can
                # learn a resume point or obtain an ACK for any further frame.
                with self.assertRaisesRegex(Rejected, diagnostic):
                    with closing(Spool(path, IDENTITY)) as spool:
                        spool.store(second)
                        self.fail("unverified resume could acknowledge a later frame")

    def test_digest_stays_on_one_snapshot_during_concurrent_append(self):
        first = frame(0, 0, FIRST)
        second = frame(1, len(FIRST), SECOND)
        at_checkpoint, resume, timed_out = Event(), Event(), Event()
        with tempfile.TemporaryDirectory(prefix="cryo-snapshot-") as root:
            path = Path(root) / "spool.db"
            with closing(Spool(path, IDENTITY)) as writer, ThreadPoolExecutor(max_workers=1) as pool:
                # WAL lets an actual append commit while the verifying snapshot
                # is held by another connection. This is a test topology only.
                self.assertEqual(writer.db.execute("PRAGMA journal_mode=WAL").fetchone(), ("wal",))
                writer.store(first)

                def verify_old_snapshot():
                    with closing(Spool(path, IDENTITY)) as reader:
                        def before_read(query):
                            if query.startswith("SELECT next_seq, next_offset FROM checkpoint"):
                                at_checkpoint.set()
                                if not resume.wait(5):
                                    timed_out.set()

                        reader.db.set_trace_callback(before_read)
                        return reader.digest()

                old = pool.submit(verify_old_snapshot)
                try:
                    self.assertTrue(at_checkpoint.wait(5), "verifier did not reach the checkpoint read")
                    self.assertEqual(writer.store(second), Ack("SPOOL_DURABLE", 1, len(FIRST) + len(SECOND)))
                finally:
                    resume.set()
                self.assertFalse(timed_out.is_set())
                self.assertEqual(old.result(timeout=5), sha256(FIRST).digest())
                self.assertEqual(writer.digest(), sha256(FIRST + SECOND).digest())

    def test_expired_credit_deadline_does_not_consume_available_window(self):
        credits = Credits(MAX_FRAME)
        with self.assertRaisesRegex(TimeoutError, "credit deadline expired"):
            with credits.reserve(1, deadline=monotonic() - 1):
                self.fail("expired reservation was admitted")
        self.assertEqual((credits.used, credits.peak), (0, 0))

    def test_tcp_backpressure_expires_only_the_waiting_flow(self):
        report = run_tcp_backpressure()
        self.assertEqual(report["peak_credits"], MAX_FRAME)
        self.assertEqual(report["payload_bytes_read_on_expiry"], 0)
        self.assertEqual(report["remaining_credits"], 0)
        self.assertEqual(report["retry_durable_bytes"], 4096)

    def test_tcp_frame_deadline_releases_partial_payload_credit(self):
        report = run_tcp_frame_deadline()
        self.assertEqual(report["resume"]["checkpoint"], [1, 4096])
        self.assertEqual(report["durable"]["checkpoint"], [3, 72745])
        self.assertEqual(report["peak_credits"], MAX_FRAME)
        self.assertEqual(report["remaining_credits"], 0)

    def test_slow_receiver_windows_and_cancellation(self):
        credits = Credits(MAX_FRAME)
        data = frame(0, 0, b"\x00" * MAX_FRAME).encode()
        def buffered(done):
            with receive(BytesIO(data), IDENTITY, credits) as (_, ack):
                self.assertEqual(ack.level, "TRANSPORT")
                done.set()

        with ThreadPoolExecutor(max_workers=1) as worker:
            done = Event()
            with receive(BytesIO(data), IDENTITY, credits):
                other = worker.submit(buffered, done)
                self.assertTrue(credits.stalled.wait(5))
                self.assertFalse(done.is_set())
                self.assertEqual(credits.used, MAX_FRAME)
            other.result(timeout=5)
            self.assertTrue(done.is_set())
            self.assertEqual(credits.peak, MAX_FRAME)
            self.assertEqual(credits.used, 0)

            credits.stalled.clear()
            done.clear()
            with receive(BytesIO(data), IDENTITY, credits):
                other = worker.submit(buffered, done)
                self.assertTrue(credits.stalled.wait(5))
                credits.cancel()
                with self.assertRaises(InterruptedError):
                    other.result(timeout=5)
                self.assertFalse(done.is_set())
            self.assertEqual(credits.used, 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
