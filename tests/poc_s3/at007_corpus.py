"""Plan, emit and verify a bounded synthetic archive/recall corpus in the lab."""

import argparse
from contextlib import contextmanager
from dataclasses import dataclass
import fcntl
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import subprocess
import sys


TOTAL_BYTES = 1_000_000_000_000
OBJECT_BYTES = 30 << 20
BLOCK_BYTES = 1 << 20
MIXED_STANDARD_BYTES = (4 << 10, 1 << 20, 64 << 20, 1 << 30)
MIXED_LARGE_BYTES = 2 << 30
MIXED_DIRECTORIES = ("documents/small", "documents", "datasets/chunks", "datasets", "media/large/objects")
DEFAULT_SEED = "00" * 32


@dataclass(frozen=True)
class Corpus:
    total_bytes: int
    object_bytes: int
    seed: str
    mixed_sizes: tuple[int, ...] = ()

    @property
    def count(self):
        if not self.mixed_sizes:
            return (self.total_bytes + self.object_bytes - 1) // self.object_bytes
        cycles, remaining = divmod(self.total_bytes, sum(self.mixed_sizes))
        count = cycles * len(self.mixed_sizes)
        for size in self.mixed_sizes:
            if remaining == 0:
                break
            count += 1
            remaining -= min(remaining, size)
        return count

    @property
    def identity(self):
        profile = str(self.object_bytes)
        if self.mixed_sizes:
            profile = "mixed:" + ",".join(map(str, self.mixed_sizes))
        metadata = f"{self.seed}:{self.total_bytes}:{profile}".encode("ascii")
        return hashlib.sha256(b"cryovault-at007-v1:" + metadata).hexdigest()

    def length(self, ordinal):
        if not 0 <= ordinal < self.count:
            raise ValueError(f"object ordinal must be within 0 to {self.count - 1}")
        if not self.mixed_sizes:
            return min(self.object_bytes, self.total_bytes - ordinal * self.object_bytes)
        cycle, slot = divmod(ordinal, len(self.mixed_sizes))
        offset = cycle * sum(self.mixed_sizes) + sum(self.mixed_sizes[:slot])
        return min(self.mixed_sizes[slot], self.total_bytes - offset)

    def key(self, ordinal):
        prefix = f"at007/v1/{self.identity}"
        group = f"{ordinal // 256:010d}"
        if self.mixed_sizes:
            directory = MIXED_DIRECTORIES[ordinal % len(self.mixed_sizes)]
            group = f"{directory}/{group}"
        return f"{prefix}/{group}/{ordinal:012d}.bin"

    def payload(self, ordinal):
        prefix = bytes.fromhex(self.identity) + ordinal.to_bytes(8, "big")
        length = self.length(ordinal)
        for block, offset in enumerate(range(0, length, BLOCK_BYTES)):
            shake = hashlib.shake_256(prefix + block.to_bytes(4, "big"))
            yield shake.digest(min(BLOCK_BYTES, length - offset))

    def expected_digest(self, ordinal):
        digest = hashlib.sha256()
        for data in self.payload(ordinal):
            digest.update(data)
        return digest.digest()


def read_digest(reader, key, length):
    digest = hashlib.sha256()
    received = 0
    while received < length:
        block = reader.read(min(BLOCK_BYTES, length - received))
        if not block:
            raise ValueError(f"{key}: expected {length} bytes, received {received}")
        received += len(block)
        digest.update(block)
    if reader.read(1):
        raise ValueError(f"{key}: readback exceeds expected {length} bytes")
    return received, digest.digest()


@contextmanager
def open_checkpoint(path, corpus, command, run_id):
    command_hash = hashlib.sha256(json.dumps(command).encode("utf-8")).digest()
    identity = (run_id, corpus.identity, command_hash)
    # Lock the checkpoint for the complete readback session, even between
    # SQLite commits, so another runner cannot issue overlapping recalls.
    with path.open("ab") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise ValueError("checkpoint is in use by another verifier") from error
        database = sqlite3.connect(path)
        try:
            database.execute("PRAGMA synchronous = FULL")
            with database:
                database.execute("BEGIN IMMEDIATE")
                tables = database.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()
                if not tables:
                    database.execute("CREATE TABLE run (id TEXT, corpus TEXT, reader BLOB)")
                    database.execute("INSERT INTO run VALUES (?, ?, ?)", identity)
                    database.execute("""CREATE TABLE readback (
                        ordinal INTEGER PRIMARY KEY, length INTEGER NOT NULL,
                        sha256 BLOB NOT NULL, prefix_sha256 BLOB NOT NULL
                    )""")
                elif sorted(tables) != [("readback",), ("run",)] or database.execute(
                        "SELECT id, corpus, reader FROM run").fetchall() != [identity]:
                    raise ValueError("checkpoint does not match the acceptance run, corpus and readback command")
            yield database
        finally:
            database.close()


def verify(corpus, command, *, checkpoint_path=None, run_id=None):
    @contextmanager
    def open_readback(key):
        with subprocess.Popen([*command, key], stdout=subprocess.PIPE) as fetch:
            try:
                yield fetch.stdout
                status = fetch.wait()
                if status != 0:
                    raise ValueError(f"{key}: readback command exited {status}")
            finally:
                if fetch.poll() is None:
                    fetch.kill()

    if checkpoint_path is None:
        return verify_readbacks(corpus, open_readback)
    with open_checkpoint(checkpoint_path, corpus, command, run_id) as checkpoint:
        result = verify_readbacks(corpus, open_readback, checkpoint=checkpoint)
    return {**result, "acceptance_run_id": run_id}


def verify_readbacks(corpus, open_readback, *, checkpoint=None, record=None):
    aggregate = hashlib.sha256(b"cryovault-at007-v1-readback:" + bytes.fromhex(corpus.identity))
    verified_bytes = 0
    verified_objects = 0
    if checkpoint is not None:
        for ordinal, length, digest, prefix in checkpoint.execute(
                "SELECT ordinal, length, sha256, prefix_sha256 FROM readback ORDER BY ordinal"):
            if (ordinal != verified_objects or ordinal >= corpus.count or length != corpus.length(ordinal)
                    or not isinstance(digest, bytes) or len(digest) != aggregate.digest_size):
                raise ValueError("checkpoint contains an invalid or non-contiguous readback")
            aggregate.update(length.to_bytes(8, "big") + digest)
            if aggregate.digest() != prefix:
                raise ValueError("checkpoint readback digest does not match its prefix")
            if digest != corpus.expected_digest(ordinal):
                raise ValueError(f"checkpoint SHA-256 differs from corpus at ordinal {ordinal}")
            verified_bytes += length
            verified_objects += 1
    resumed_objects = verified_objects
    for ordinal in range(resumed_objects, corpus.count):
        key, length = corpus.key(ordinal), corpus.length(ordinal)
        with open_readback(key) as reader:
            received, digest = read_digest(reader, key, length)
            if digest != corpus.expected_digest(ordinal):
                raise ValueError(f"{key}: readback SHA-256 mismatch")
        aggregate.update(received.to_bytes(8, "big") + digest)
        if checkpoint is not None:
            with checkpoint:
                checkpoint.execute("INSERT INTO readback VALUES (?, ?, ?, ?)",
                                   (ordinal, received, digest, aggregate.digest()))
        if record is not None:
            record(ordinal, key, received, digest.hex())
        verified_bytes += received
        verified_objects += 1
        if verified_objects % 1024 == 0:
            print(f"verified {verified_objects}/{corpus.count} objects, {verified_bytes} bytes", file=sys.stderr)
    if verified_bytes != corpus.total_bytes or verified_objects != corpus.count:
        raise ValueError("readback did not cover the entire corpus")
    summary = {
        "status": "synthetic_corpus_bytes_verified",
        "corpus_id": corpus.identity,
        "verified_objects": verified_objects,
        "verified_bytes": verified_bytes,
        "ordered_readback_sha256": aggregate.hexdigest(),
    }
    if checkpoint is not None:
        summary["previously_verified_objects"] = resumed_objects
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    options = argparse.ArgumentParser(add_help=False)
    options.add_argument("--total-bytes", type=int, default=TOTAL_BYTES)
    options.add_argument("--profile", choices=("uniform", "mixed"), default="uniform")
    options.add_argument("--object-bytes", type=int, help="maximum object length for uniform profile (default: 30 MiB)")
    options.add_argument("--large-object-bytes", type=int,
                         help="largest object length for mixed profile (default: 2 GiB)")
    options.add_argument("--seed", default=DEFAULT_SEED, help="32-byte seed as lowercase hexadecimal")
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("plan", parents=[options], help="write object IDs and lengths as JSON lines")
    emit = commands.add_parser("emit", parents=[options], help="write one object's raw payload to stdout")
    emit.add_argument("ordinal", type=int)
    verify_command = commands.add_parser("verify", parents=[options], help="validate full readback from a command")
    verify_command.add_argument("--checkpoint", type=Path, help="persist completed readbacks in a private run database")
    verify_command.add_argument("--run-id", help="identifier of the acceptance run using the checkpoint")
    verify_command.add_argument("readback", nargs=argparse.REMAINDER, help="command that accepts an appended object ID")
    args = parser.parse_args(argv)
    if not 1 <= args.total_bytes <= TOTAL_BYTES:
        parser.error(f"--total-bytes must be within 1 to {TOTAL_BYTES}")
    mixed_sizes = ()
    object_bytes = OBJECT_BYTES if args.object_bytes is None else args.object_bytes
    if args.profile == "mixed":
        if args.object_bytes is not None:
            parser.error("--object-bytes requires --profile uniform")
        large_bytes = MIXED_LARGE_BYTES if args.large_object_bytes is None else args.large_object_bytes
        if not MIXED_STANDARD_BYTES[-1] < large_bytes <= TOTAL_BYTES:
            parser.error(f"--large-object-bytes must exceed 1 GiB and be at most {TOTAL_BYTES}")
        mixed_sizes = (*MIXED_STANDARD_BYTES, large_bytes)
        if args.total_bytes < sum(mixed_sizes):
            parser.error("--total-bytes must fit one full mixed cycle")
    elif args.large_object_bytes is not None:
        parser.error("--large-object-bytes requires --profile mixed")
    if not 1 <= object_bytes <= TOTAL_BYTES:
        parser.error(f"--object-bytes must be within 1 to {TOTAL_BYTES}")
    if not re.fullmatch("[0-9a-f]{64}", args.seed):
        parser.error("--seed must be exactly 64 lowercase hexadecimal characters")
    corpus = Corpus(args.total_bytes, object_bytes, args.seed, mixed_sizes)
    try:
        if args.action == "plan":
            for ordinal in range(corpus.count):
                print(json.dumps({"ordinal": ordinal, "object_id": corpus.key(ordinal), "length": corpus.length(ordinal)}))
        elif args.action == "emit":
            for data in corpus.payload(args.ordinal):
                sys.stdout.buffer.write(data)
            sys.stdout.buffer.flush()
        else:
            command = args.readback
            if command and command[0] == "--":
                command = command[1:]
            if not command:
                parser.error("verify requires a readback command after --")
            if (args.checkpoint is None and args.run_id is not None) or (
                    args.checkpoint is not None and not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", args.run_id or "")):
                parser.error("--checkpoint and a valid --run-id must be supplied together")
            print(json.dumps(verify(corpus, command, checkpoint_path=args.checkpoint, run_id=args.run_id)))
    except (OSError, ValueError, sqlite3.Error) as error:
        print(f"AT-007 corpus: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
