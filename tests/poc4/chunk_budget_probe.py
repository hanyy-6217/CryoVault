"""P4-01/09 native FDB publication budgets with mixed Chunk and wide index records."""

import argparse
from dataclasses import dataclass, field
from hashlib import sha256
from itertools import islice
import json
import math
from pathlib import Path
from time import monotonic

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import Probe, SEALED, commit, local_cluster

PREPARING = b"PREPARING"
WRITE_LIMIT = 300
BYTE_LIMIT = 256 * 1024
PROFILES = ("single", "mixed", "wide")
WIDE_OBJECTS = 6


@dataclass
class PrewriteEvidence:
    committed_sizes: list = field(default_factory=list)
    committed_times: list = field(default_factory=list)
    committed_counts: list = field(default_factory=list)
    oversized_sizes: list = field(default_factory=list)


def chunks_in(profile, member):
    return 1 if profile == "single" else 1 + member % 7


def chunk_rows(probe, profile, member, chunk):
    wide = profile == "wide" and member < WIDE_OBJECTS and chunk == 0
    digest = sha256(tuples.pack((member, chunk))).digest()
    volume = (member + chunk) % len(probe.volumes)
    location = tuples.pack((volume, 1, member * 128 + chunk, 4096, b"V" * 90_000 if wide else b""))
    index = probe.key("rep", b"A", member, chunk, b"K" * 9_200 if wide else b"")
    return (probe.key("chk", b"A", member, chunk), digest), (index, location)


def candidate_rows(probe, profile, members):
    for member in range(members):
        chunks = chunks_in(profile, member)
        yield probe.key("loc", b"A", member), tuples.pack((chunks, member))
        for chunk in range(chunks):
            yield from chunk_rows(probe, profile, member, chunk)


def bounded_prewrite(probe, rows, evidence):
    assert 0 < len(rows) <= WRITE_LIMIT
    started = monotonic()
    transaction = probe.transaction()
    transaction.options.set_size_limit(BYTE_LIMIT)
    transaction.options.set_timeout(1000)
    for key, value in rows:
        transaction[key] = value
    size = transaction.get_approximate_size().wait()
    if size > BYTE_LIMIT:
        transaction.cancel()
        evidence.oversized_sizes.append(size)
        assert len(rows) > 1, f"record exceeds the prewrite budget: {size}"
        split = len(rows) // 2
        bounded_prewrite(probe, rows[:split], evidence)
        bounded_prewrite(probe, rows[split:], evidence)
        return
    commit(transaction)
    elapsed = (monotonic() - started) * 1000
    assert elapsed <= 1000
    evidence.committed_sizes.append(size)
    evidence.committed_times.append(elapsed)
    evidence.committed_counts.append(len(rows))


def snapshot(probe, transaction):
    span = tuples.range(probe.prefix)
    return {row.key: row.value for row in transaction.get_range(span.start, span.stop)}


def verify_positions(probe, transaction, profile, members, visible):
    selected = sorted({0, min(1, members - 1), min(WIDE_OBJECTS - 1, members - 1), members // 2, members - 1})
    positions = probe.locations_at(transaction, selected)
    if not visible:
        assert positions == [None] * len(selected)
        return
    for member, position in zip(selected, positions, strict=True):
        chunk_count, identity = tuples.unpack(position)
        assert chunk_count == chunks_in(profile, member) and identity == member
        for chunk in range(chunk_count):
            for key, expected in chunk_rows(probe, profile, member, chunk):
                assert transaction[key].value == expected


def latency_summary(samples):
    ordered = sorted(samples)
    return {name: round(ordered[math.ceil(len(ordered) * pct) - 1], 3)
            for name, pct in (("p50", 0.50), ("p95", 0.95), ("p99", 0.99), ("max", 1))}


def exercise(db, volumes, profile, members):
    probe = Probe(db, f"chunk-budget-{volumes:02d}-{PROFILES.index(profile)}", volumes)
    probe.begin_attempt()
    db[probe.key("bnd", b"A")] = PREPARING
    chunks = sum(chunks_in(profile, member) for member in range(members))
    expected = dict(candidate_rows(probe, profile, members))
    assert len(expected) == members + 2 * chunks
    evidence = PrewriteEvidence()
    rows = iter(expected.items())
    while batch := tuple(islice(rows, WRITE_LIMIT)):
        bounded_prewrite(probe, batch, evidence)
    assert sum(evidence.committed_counts) == len(expected)
    assert (profile == "wide") == bool(evidence.oversized_sizes)

    assert probe.prepared_publish(b"A", 1) is None
    staged = snapshot(probe, probe.transaction())
    candidate_spaces = {"loc", "chk", "rep"}
    stored_candidates = {key: value for key, value in staged.items()
                         if tuples.unpack(key)[len(probe.prefix)] in candidate_spaces}
    assert stored_candidates == expected
    verify_positions(probe, probe.transaction(), profile, members, False)

    seal = probe.transaction()
    assert seal[probe.key("bnd", b"A")].value == PREPARING
    seal[probe.key("bnd", b"A")] = SEALED
    commit(seal)
    staged[probe.key("bnd", b"A")] = SEALED
    old = probe.transaction()
    old_version = old.get_read_version().wait()
    verify_positions(probe, old, profile, members, False)

    started = monotonic()
    publish = probe.prepared_publish(b"A", 1)
    assert publish is not None
    budget = (32 if volumes == 1 else 128) * 1024
    publish.options.set_size_limit(budget)
    affected_bytes = publish.get_approximate_size().wait()
    assert affected_bytes <= budget
    commit(publish)
    publish_ms = (monotonic() - started) * 1000
    assert publish_ms <= 1000
    committed = publish.get_committed_version()
    assert old_version < committed
    verify_positions(probe, old, profile, members, False)
    fresh = probe.transaction()
    fresh_version = fresh.get_read_version().wait()
    assert fresh_version >= committed
    verify_positions(probe, fresh, profile, members, True)

    event, = probe.events()
    stamp = tuples.unpack(event.key)[-2]
    assert event.value == b"A" and int.from_bytes(stamp.tr_version[:8], "big") == committed
    published = snapshot(probe, fresh)
    changed = {key for key in staged.keys() | published.keys() if staged.get(key) != published.get(key)}
    assert changed == {probe.key("archive"), probe.key("bnd", b"A"), event.key}
    return {"volumes": volumes, "profile": profile, "objects": members, "chunks": chunks,
            "prewritten_keys": len(expected), "prewrite_commits": len(evidence.committed_sizes),
            "max_committed_batch_keys": max(evidence.committed_counts),
            "max_committed_batch_bytes": max(evidence.committed_sizes),
            "split_oversized_batches": len(evidence.oversized_sizes),
            "max_oversized_candidate_bytes": max(evidence.oversized_sizes, default=0),
            "prewrite_ms": latency_summary(evidence.committed_times), "publish_ms": round(publish_ms, 3),
            "publish_affected_bytes": affected_bytes, "changed_keys": sorted(tuples.unpack(key)[2] for key in changed),
            "pinned_read_version": old_version, "commit_version": committed, "fresh_read_version": fresh_version}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release_dir", type=Path)
    parser.add_argument("--members", type=int, default=1000)
    args = parser.parse_args()
    if not __debug__ or not WIDE_OBJECTS <= args.members <= 10_000:
        parser.error("enabled assertions and 6 to 10,000 members are required")
    fdb.api_version(740)
    with local_cluster(args.release_dir.resolve()) as db:
        for volumes in (1, 2, 16):
            results = [exercise(db, volumes, profile, args.members) for profile in PROFILES]
            assert len({case["publish_affected_bytes"] for case in results}) == 1, results
            for case in results:
                print(json.dumps(case, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
