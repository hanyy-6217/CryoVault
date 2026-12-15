import fcntl
import hashlib
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest

from tests.poc_s3.at007_corpus import (
    BLOCK_BYTES, Corpus, DEFAULT_SEED, MIXED_LARGE_BYTES, MIXED_STANDARD_BYTES, OBJECT_BYTES, TOTAL_BYTES, verify,
)


MODULE = [sys.executable, "-m", "tests.poc_s3.at007_corpus"]
OPTIONS = ["--total-bytes", "201", "--object-bytes", "80"]
READER = """
from pathlib import Path
import sys
path = Path(sys.argv[1]) / sys.argv[3]
body = path.read_bytes()
mode = sys.argv[2]
if path.name == '000000000002.bin':
    if mode == 'short':
        body = body[:-1]
    elif mode == 'long':
        body += b'x'
    elif mode == 'different':
        body = bytes([body[0] ^ 1]) + body[1:]
sys.stdout.buffer.write(body)
if mode == 'failure' and path.name == '000000000002.bin':
    sys.exit(7)
"""
RESTARTABLE_READER = """
from pathlib import Path
import sys
import time
root = Path(sys.argv[1])
path = root / sys.argv[2]
with (root / 'calls').open('a') as calls:
    calls.write(path.name + '\\n')
sys.stdout.buffer.write(path.read_bytes())
if path.name == '000000000001.bin':
    if (root / 'fail').exists():
        sys.exit(7)
    if (root / 'pause').exists():
        sys.stdout.buffer.flush()
        (root / 'pause-ready').touch()
        time.sleep(30)
"""


class CorpusTest(unittest.TestCase):
    def test_default_decimal_terabyte_and_larger_object_blocks(self):
        corpus = Corpus(TOTAL_BYTES, OBJECT_BYTES, DEFAULT_SEED)
        self.assertEqual((corpus.count - 1) * OBJECT_BYTES + corpus.length(corpus.count - 1), 10**12)
        self.assertLess(corpus.length(0), 32 << 20)
        self.assertNotEqual(corpus.key(255).split('/')[-2], corpus.key(256).split('/')[-2])
        large = Corpus(1 << 30, 1 << 30, DEFAULT_SEED)
        blocks = large.payload(0)
        first, second = next(blocks), next(blocks)
        self.assertEqual((len(first), len(second)), (BLOCK_BYTES, BLOCK_BYTES))
        self.assertNotEqual(first, second)

    def test_mixed_terabyte_metadata_includes_normative_sizes_and_tail(self):
        plan = subprocess.run([*MODULE, "plan", "--profile", "mixed"], capture_output=True, check=True)
        records = [json.loads(line) for line in plan.stdout.splitlines()]
        full_cycle = [*MIXED_STANDARD_BYTES, MIXED_LARGE_BYTES]
        self.assertEqual([record["length"] for record in records[:5]], full_cycle)
        self.assertEqual(sum(record["length"] for record in records), TOTAL_BYTES)
        self.assertEqual(len({record["object_id"] for record in records}), len(records))
        self.assertGreater(len({record["object_id"].count("/") for record in records[:5]}), 2)
        cycles, remainder = divmod(TOTAL_BYTES, sum(full_cycle))
        self.assertEqual(records[cycles * len(full_cycle)]["ordinal"], cycles * len(full_cycle))
        self.assertEqual(sum(record["length"] for record in records[cycles * len(full_cycle):]), remainder)
        first = subprocess.run([*MODULE, "emit", "--profile", "mixed", "0"], capture_output=True, check=True)
        self.assertEqual(len(first.stdout), 4 << 10)
        self.assertEqual(hashlib.sha256(first.stdout).hexdigest(),
                         "543da2b0a6b725ef74b7fdcfe6af8d6d095d9ec25f6604b45f1b7e22c986a17b")

    def test_mixed_custom_large_size_keeps_distinct_identity(self):
        sizes = [*MIXED_STANDARD_BYTES, 3 << 30]
        total = sum(sizes)
        plan = subprocess.run([*MODULE, "plan", "--profile", "mixed", "--large-object-bytes", str(sizes[-1]),
                               "--total-bytes", str(total)], capture_output=True, check=True)
        records = [json.loads(line) for line in plan.stdout.splitlines()]
        self.assertEqual([record["length"] for record in records], sizes)
        uniform = Corpus(total, OBJECT_BYTES, DEFAULT_SEED)
        self.assertNotEqual(records[0]["object_id"].split("/")[2], uniform.identity)
        for extra, diagnostic in [
            (["--total-bytes", "4096"], b"one full mixed cycle"),
            (["--large-object-bytes", str(1 << 30)], b"must exceed 1 GiB"),
            (["--object-bytes", "4096"], b"requires --profile uniform"),
        ]:
            invalid = subprocess.run([*MODULE, "plan", "--profile", "mixed", *extra], capture_output=True)
            self.assertEqual(invalid.returncode, 2)
            self.assertEqual(invalid.stdout, b"")
            self.assertIn(diagnostic, invalid.stderr)

    def test_small_mixed_readback_covers_every_object(self):
        corpus = Corpus(57, OBJECT_BYTES, DEFAULT_SEED, (4, 6, 8, 10, 13))
        self.assertEqual([corpus.length(i) for i in range(corpus.count)], [4, 6, 8, 10, 13, 4, 6, 6])
        with tempfile.TemporaryDirectory() as directory:
            for ordinal in range(corpus.count):
                path = Path(directory, corpus.key(ordinal))
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(b"".join(corpus.payload(ordinal)))
            command = [sys.executable, "-c", READER, directory]
            summary = verify(corpus, [*command, "complete"])
            self.assertEqual(summary["verified_bytes"], 57)
            self.assertEqual(summary["verified_objects"], 8)
            with self.assertRaisesRegex(ValueError, "readback SHA-256 mismatch"):
                verify(corpus, [*command, "different"])

    def test_small_cli_round_trip_rejects_partial_readback(self):
        plan = subprocess.run([*MODULE, "plan", *OPTIONS], capture_output=True, check=True)
        records = [json.loads(line) for line in plan.stdout.splitlines()]
        self.assertEqual([(record["ordinal"], record["length"]) for record in records], [(0, 80), (1, 80), (2, 41)])
        corpus_id = "b97af4e1c8e8c243340cb221dd3d9f88cf0a394c079fb66009fb8d398632ab85"
        self.assertEqual(records[0]['object_id'], f"at007/v1/{corpus_id}/0000000000/000000000000.bin")
        with tempfile.TemporaryDirectory() as directory:
            for record in records:
                path = Path(directory, record["object_id"])
                path.parent.mkdir(parents=True, exist_ok=True)
                with path.open("wb") as destination:
                    subprocess.run([*MODULE, "emit", *OPTIONS, str(record["ordinal"])], stdout=destination, check=True)
                self.assertEqual(path.stat().st_size, record["length"])
            first = Path(directory, records[0]["object_id"]).read_bytes()
            self.assertEqual(hashlib.sha256(first).hexdigest(),
                             "dcada32c22493938f92cda9516af6bc80f055eb1854d9c9df5407426ce8d5789")
            complete = self.run_verifier(directory, "complete")
            self.assertEqual(complete.returncode, 0, complete.stderr)
            summary = json.loads(complete.stdout)
            self.assertEqual(summary["corpus_id"], corpus_id)
            self.assertEqual(summary["verified_bytes"], 201)
            self.assertEqual(summary["verified_objects"], 3)
            self.assertEqual(summary["status"], "synthetic_corpus_bytes_verified")
            self.assertEqual(self.run_verifier(directory, "complete").stdout, complete.stdout)
            for mode, diagnostic in [("short", b"received 40"), ("long", b"exceeds expected 41"),
                                     ("different", b"SHA-256 mismatch"), ("failure", b"exited 7")]:
                with self.subTest(mode=mode):
                    result = self.run_verifier(directory, mode)
                    self.assertEqual(result.returncode, 1)
                    self.assertEqual(result.stdout, b"")
                    self.assertIn(diagnostic, result.stderr)
            Path(directory, records[-1]["object_id"]).unlink()
            missing = self.run_verifier(directory, "complete")
            self.assertEqual(missing.returncode, 1)
            self.assertEqual(missing.stdout, b"")

    def run_verifier(self, directory, mode):
        return subprocess.run([*MODULE, "verify", *OPTIONS, "--", sys.executable, "-c", READER,
                               directory, mode], capture_output=True, timeout=10)

    def test_checkpoint_resumes_only_successful_reader_exits(self):
        corpus = Corpus(201, 80, DEFAULT_SEED)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for ordinal in range(corpus.count):
                path = root / corpus.key(ordinal)
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(b"".join(corpus.payload(ordinal)))
            checkpoint = root / "readback.db"
            reader = [sys.executable, "-c", RESTARTABLE_READER, directory]
            command = [*MODULE, "verify", *OPTIONS, "--checkpoint", str(checkpoint), "--run-id", "test-01",
                       "--", *reader]
            (root / "fail").touch()
            failed = subprocess.run(command, capture_output=True, timeout=10)
            self.assertEqual(failed.returncode, 1, failed.stderr)
            self.assertFalse(failed.stdout)
            with sqlite3.connect(checkpoint) as database:
                self.assertEqual(database.execute("SELECT ordinal FROM readback").fetchall(), [(0,)])
            (root / "fail").unlink()
            (root / "pause").touch()
            with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True) as interrupted:
                try:
                    deadline = time.monotonic() + 8
                    while not (root / "pause-ready").exists() and time.monotonic() < deadline:
                        if interrupted.poll() is not None:
                            break
                        time.sleep(0.02)
                    self.assertTrue((root / "pause-ready").exists())
                    self.assertIsNone(interrupted.poll())
                finally:
                    if interrupted.poll() is None:
                        os.killpg(interrupted.pid, signal.SIGKILL)
                    output, _ = interrupted.communicate(timeout=5)
            self.assertEqual(interrupted.returncode, -signal.SIGKILL)
            self.assertFalse(output)
            with sqlite3.connect(checkpoint) as database:
                self.assertEqual(database.execute("SELECT ordinal FROM readback").fetchall(), [(0,)])
            (root / "pause").unlink()
            (root / "calls").unlink()
            completed = subprocess.run(command, capture_output=True, check=True, timeout=10)
            summary = json.loads(completed.stdout)
            self.assertEqual(summary.pop("acceptance_run_id"), "test-01")
            self.assertEqual(summary.pop("previously_verified_objects"), 1)
            self.assertEqual((root / "calls").read_text().splitlines(),
                             ["000000000001.bin", "000000000002.bin"])
            self.assertEqual(summary, verify(corpus, reader))

            with checkpoint.open("rb") as owner:
                fcntl.flock(owner, fcntl.LOCK_EX)
                denied = subprocess.run(command, capture_output=True, timeout=10)
                self.assertEqual(denied.returncode, 1, denied.stderr)
                self.assertIn(b"checkpoint is in use", denied.stderr)
                self.assertFalse(denied.stdout)

            for field, replacement in [("test-01", "test-02"), ("201", "202"), (directory, directory + "/.")]:
                other = [replacement if value == field else value for value in command]
                denied = subprocess.run(other, capture_output=True, timeout=10)
                self.assertEqual(denied.returncode, 1, denied.stderr)
                self.assertIn(b"checkpoint does not match", denied.stderr)
                self.assertFalse(denied.stdout)

            with sqlite3.connect(checkpoint) as database:
                database.execute("UPDATE readback SET sha256 = ? WHERE ordinal = 0", (bytes(32),))
            denied = subprocess.run(command, capture_output=True, timeout=10)
            self.assertEqual(denied.returncode, 1, denied.stderr)
            self.assertIn(b"does not match its prefix", denied.stderr)
            self.assertFalse(denied.stdout)

            with sqlite3.connect(checkpoint) as database:
                chain = hashlib.sha256(b"cryovault-at007-v1-readback:" + bytes.fromhex(corpus.identity))
                for ordinal, length, digest in database.execute(
                        "SELECT ordinal, length, sha256 FROM readback ORDER BY ordinal").fetchall():
                    chain.update(length.to_bytes(8, "big") + digest)
                    database.execute("UPDATE readback SET prefix_sha256 = ? WHERE ordinal = ?",
                                     (chain.digest(), ordinal))
            (root / "calls").unlink()
            denied = subprocess.run(command, capture_output=True, timeout=10)
            self.assertEqual(denied.returncode, 1, denied.stderr)
            self.assertIn(b"checkpoint SHA-256 differs from corpus at ordinal 0", denied.stderr)
            self.assertFalse(denied.stdout)
            self.assertFalse((root / "calls").exists())


if __name__ == "__main__":
    unittest.main()
