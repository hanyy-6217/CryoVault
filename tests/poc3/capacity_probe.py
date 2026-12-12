"""Measure FDB encoded metadata and incremental data files on a disposable single-node SSD engine."""

import argparse
from collections import Counter
from hashlib import shake_256
from math import ceil
from pathlib import Path
from stat import S_ISREG
import time

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import commit, local_cluster

PREFIX = ("cryovault-capacity-poc",)
BATCH_SIZE = 40
READ_SAMPLES = 200
LIST_PAGE_SIZE = 100
VERSION_VALUES = (("ns_ver", 72), ("version", 144), ("rep", 112), ("bnd_obj", 64),
                  ("placement_ref", 40), ("slot", 40), ("idempotency", 80), ("event", 128),
                  ("q_arc", 48), ("q_rep", 48))
CHUNK_VALUES = (("chk", 80), ("t_idx", 48))
CURRENT_VALUE = ("ns_cur", 32)


def allocated_bytes(path):
    total = 0
    for entry in path.rglob("*"):
        try:
            info = entry.stat()
        except FileNotFoundError:
            # The engine may rotate a file while the directory is sampled.
            continue
        if S_ISREG(info.st_mode):
            total += info.st_blocks * 512
    return total


def metadata(object_id, versions, chunks):
    for version in range(versions):
        keys = [(kind, tuples.pack(PREFIX + (kind, object_id, version)), size)
                for kind, size in VERSION_VALUES]
        for chunk in range(chunks):
            keys.extend((kind, tuples.pack(PREFIX + (kind, object_id, version, chunk)), size)
                        for kind, size in CHUNK_VALUES)
        if version == versions - 1:
            kind, size = CURRENT_VALUE
            keys.append((kind, tuples.pack(PREFIX + (kind, object_id)), size))
        for family, key, size in keys:
            yield family, key, shake_256(key).digest(size)


def percentile_ms(samples, percentile):
    ordered = sorted(samples)
    return ordered[ceil(len(ordered) * percentile / 100) - 1] / 1e6


def print_latency(label, samples):
    print(f"{label} samples={len(samples)} p95_ms={percentile_ms(samples, 95):.3f} "
          f"p99_ms={percentile_ms(samples, 99):.3f}", flush=True)


def read_samples(db, count):
    point, listing = [], []
    namespace = tuples.range(PREFIX + ("ns_cur",))
    width = min(count, LIST_PAGE_SIZE)
    for step in range(READ_SAMPLES):
        first = step * (count - width) // (READ_SAMPLES - 1)
        key = tuples.pack(PREFIX + ("ns_cur", first))
        expected = shake_256(key).digest(32)
        start = time.monotonic_ns()
        assert db[key] == expected
        point.append(time.monotonic_ns() - start)
        start = time.monotonic_ns()
        rows = list(db.get_range(key, namespace.stop, limit=width))
        listing.append(time.monotonic_ns() - start)
        assert len(rows) == width
        for offset, row in enumerate(rows):
            expected_key = tuples.pack(PREFIX + ("ns_cur", first + offset))
            assert row.key == expected_key and row.value == shake_256(expected_key).digest(32)
    return point, listing


def measure(release, count, versions, chunks):
    with local_cluster(release, with_process=True, storage_engine="ssd") as (db, server):
        data_dir = Path(server.args[server.args.index("-d") + 1])
        before = allocated_bytes(data_dir)
        keys, bytes_by_family = Counter(), Counter()
        inserts = []
        start = time.monotonic()
        for first in range(0, count, BATCH_SIZE):
            tr = db.create_transaction()
            tr.options.set_timeout(4000)
            for object_id in range(first, min(first + BATCH_SIZE, count)):
                for family, key, value in metadata(object_id, versions, chunks):
                    tr[key] = value
                    keys[family] += 1
                    bytes_by_family[family] += len(key) + len(value)
            commit_start = time.monotonic_ns()
            commit(tr)
            inserts.append(time.monotonic_ns() - commit_start)
        elapsed = time.monotonic() - start
        tr = db.create_transaction()
        for object_id in (0, count // 2, count - 1):
            for _, key, value in metadata(object_id, versions, chunks):
                assert tr[key].value == value
        samples = []
        for _ in range(4):
            time.sleep(2)
            samples.append(allocated_bytes(data_dir) - before)
        print(f"objects={count} versions={versions} chunks={chunks} kv={keys.total()} "
              f"encoded_b_per_object={bytes_by_family.total() / count:.1f} "
              f"allocated_delta_samples={samples} load_seconds={elapsed:.2f}", flush=True)
        for family in sorted(keys):
            print(f"{family}: keys={keys[family]} encoded_bytes={bytes_by_family[family]}", flush=True)
        point, listing = read_samples(db, count)
        print_latency("bulk_insert_commit", inserts)
        print_latency("namespace_point_read", point)
        print_latency(f"namespace_range_read_{min(count, LIST_PAGE_SIZE)}", listing)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release_dir", type=Path)
    parser.add_argument("--objects", type=int, default=5000)
    args = parser.parse_args()
    if not __debug__ or not 1 <= args.objects <= 100000:
        parser.error("assertions and 1–100,000 objects are required")
    fdb.api_version(740)
    for versions, chunks in ((1, 1), (3, 4)):
        measure(args.release_dir.resolve(), args.objects, versions, chunks)


if __name__ == "__main__":
    main()
