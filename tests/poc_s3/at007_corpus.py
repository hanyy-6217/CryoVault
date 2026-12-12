"""Plan, emit and verify a bounded synthetic archive/recall corpus in the lab."""

import argparse
from dataclasses import dataclass
import hashlib
import json
import re
import subprocess
import sys


TOTAL_BYTES = 1_000_000_000_000
OBJECT_BYTES = 30 << 20
BLOCK_BYTES = 1 << 20
DEFAULT_SEED = "00" * 32


@dataclass(frozen=True)
class Corpus:
    total_bytes: int
    object_bytes: int
    seed: str

    @property
    def count(self):
        return (self.total_bytes + self.object_bytes - 1) // self.object_bytes

    @property
    def identity(self):
        metadata = f"{self.seed}:{self.total_bytes}:{self.object_bytes}".encode("ascii")
        return hashlib.sha256(b"cryovault-at007-v1:" + metadata).hexdigest()

    def length(self, ordinal):
        if not 0 <= ordinal < self.count:
            raise ValueError(f"object ordinal must be within 0 to {self.count - 1}")
        return min(self.object_bytes, self.total_bytes - ordinal * self.object_bytes)

    def key(self, ordinal):
        return f"at007/v1/{self.identity}/{ordinal // 256:010d}/{ordinal:012d}.bin"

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


def verify(corpus, command):
    aggregate = hashlib.sha256(b"cryovault-at007-v1-readback:" + bytes.fromhex(corpus.identity))
    verified_bytes = 0
    verified_objects = 0
    for ordinal in range(corpus.count):
        key, length = corpus.key(ordinal), corpus.length(ordinal)
        with subprocess.Popen([*command, key], stdout=subprocess.PIPE) as fetch:
            try:
                received, digest = read_digest(fetch.stdout, key, length)
                status = fetch.wait()
                if status != 0:
                    raise ValueError(f"{key}: readback command exited {status}")
            finally:
                if fetch.poll() is None:
                    fetch.kill()
        if digest != corpus.expected_digest(ordinal):
            raise ValueError(f"{key}: readback SHA-256 mismatch")
        aggregate.update(received.to_bytes(8, "big") + digest)
        verified_bytes += received
        verified_objects += 1
        if verified_objects % 1024 == 0:
            print(f"verified {verified_objects}/{corpus.count} objects, {verified_bytes} bytes", file=sys.stderr)
    if verified_bytes != corpus.total_bytes or verified_objects != corpus.count:
        raise ValueError("readback did not cover the entire corpus")
    return {
        "status": "synthetic_corpus_bytes_verified",
        "corpus_id": corpus.identity,
        "verified_objects": verified_objects,
        "verified_bytes": verified_bytes,
        "ordered_readback_sha256": aggregate.hexdigest(),
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    options = argparse.ArgumentParser(add_help=False)
    options.add_argument("--total-bytes", type=int, default=TOTAL_BYTES)
    options.add_argument("--object-bytes", type=int, default=OBJECT_BYTES,
                         help="maximum object length (default: 30 MiB; larger profiles require a compatible endpoint)")
    options.add_argument("--seed", default=DEFAULT_SEED, help="32-byte seed as lowercase hexadecimal")
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("plan", parents=[options], help="write object IDs and lengths as JSON lines")
    emit = commands.add_parser("emit", parents=[options], help="write one object's raw payload to stdout")
    emit.add_argument("ordinal", type=int)
    verify_command = commands.add_parser("verify", parents=[options], help="validate full readback from a command")
    verify_command.add_argument("readback", nargs=argparse.REMAINDER, help="command that accepts an appended object ID")
    args = parser.parse_args(argv)
    if not 1 <= args.total_bytes <= TOTAL_BYTES:
        parser.error(f"--total-bytes must be within 1 to {TOTAL_BYTES}")
    if not 1 <= args.object_bytes <= TOTAL_BYTES:
        parser.error(f"--object-bytes must be within 1 to {TOTAL_BYTES}")
    if not re.fullmatch("[0-9a-f]{64}", args.seed):
        parser.error("--seed must be exactly 64 lowercase hexadecimal characters")
    corpus = Corpus(args.total_bytes, args.object_bytes, args.seed)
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
            print(json.dumps(verify(corpus, command)))
    except (OSError, ValueError) as error:
        print(f"AT-007 corpus: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
