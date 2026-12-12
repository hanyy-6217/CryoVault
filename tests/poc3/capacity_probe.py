"""Measure FDB encoded metadata and incremental data files on a disposable single-node SSD engine."""

import argparse
from hashlib import shake_256
from pathlib import Path
import time

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import commit, local_cluster

PREFIX = ("cryovault-capacity-poc",)


def allocated_bytes(path):
    return sum(entry.stat().st_blocks * 512 for entry in path.rglob("*") if entry.is_file())


def metadata(object_id, versions, chunks):
    for version in range(versions):
        spaces = [("ns_ver", 72), ("version", 144), ("rep", 112), ("bnd_obj", 64),
                  ("placement_ref", 40), ("idempotency", 80), ("event", 128), ("q_rep", 48)]
        keys = [(tuples.pack(PREFIX + (kind, object_id, version)), size) for kind, size in spaces]
        for chunk in range(chunks):
            keys.extend((tuples.pack(PREFIX + (kind, object_id, version, chunk)), size)
                        for kind, size in (("chk", 80), ("t_idx", 48)))
        if version == versions - 1:
            keys.append((tuples.pack(PREFIX + ("ns_cur", object_id)), 32))
        for key, size in keys:
            yield key, shake_256(key).digest(size)


def measure(release, count, versions, chunks):
    with local_cluster(release, with_process=True, storage_engine="ssd") as (db, server):
        data_dir = Path(server.args[server.args.index("-d") + 1])
        before = allocated_bytes(data_dir)
        key_count = encoded_bytes = 0
        start = time.monotonic()
        for first in range(0, count, 40):
            tr = db.create_transaction()
            tr.options.set_timeout(4000)
            for object_id in range(first, min(first + 40, count)):
                for key, value in metadata(object_id, versions, chunks):
                    tr[key] = value
                    key_count += 1
                    encoded_bytes += len(key) + len(value)
            commit(tr)
        elapsed = time.monotonic() - start
        tr = db.create_transaction()
        for object_id in (0, count // 2, count - 1):
            for key, value in metadata(object_id, versions, chunks):
                assert tr[key].value == value
        samples = []
        for _ in range(4):
            time.sleep(2)
            samples.append(allocated_bytes(data_dir) - before)
        print(f"objects={count} versions={versions} chunks={chunks} kv={key_count} "
              f"encoded_b_per_object={encoded_bytes / count:.1f} "
              f"allocated_delta_samples={samples} load_seconds={elapsed:.2f}", flush=True)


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
