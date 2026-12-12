"""P4-01: exercise real FDB readers during the 50,000-member Bundle publication."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier, Event

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import (
    COMMITTED, PENDING, PREWRITE_BATCH, SEALED, VOLUMES, Probe, commit, local_cluster,
)

MEMBERS = 50_000
PREPARING = b"PREPARING"
MIDPOINT = MEMBERS // 2
SAMPLES = (0, PREWRITE_BATCH - 1, PREWRITE_BATCH, MIDPOINT - 1, MIDPOINT, MEMBERS - 1)
STAGING = b"staging-reference"
HISTORY = b"older-version-location"
STAGES = ("empty", "partial", "midpoint", "prewritten", "sealed", "published")
WAIT = 20


class Publication(Probe):
    def __init__(self, db):
        super().__init__(db, "concurrent-count-50000", VOLUMES)
        self.history = Probe(db, "concurrent-committed-history")

    def init(self):
        self.history.begin_attempt()
        self.history.prewrite(1)
        self.db[self.history.key("loc", b"A", 0)] = HISTORY
        commit(self.history.prepared_publish(b"A", 1))
        self.begin_attempt()
        tr = self.transaction()
        tr[self.key("bnd", b"A")] = PREPARING
        tr[self.key("staging", SAMPLES[0])] = STAGING
        commit(tr)

    def stage(self, tr):
        # Collect the observations under a single actual native read version.
        version = tr.get_read_version().wait()
        raw = [tr[self.key("loc", b"A", member)] for member in SAMPLES]
        raw = [future.value for future in raw]
        archive = tr[self.key("archive")].value
        bundle = tr[self.key("bnd", b"A")].value
        candidates = self.locations_at(tr, SAMPLES)
        staged = tr[self.key("staging", SAMPLES[0])].value
        historical, = self.history.locations_at(tr, (0,))
        assert staged == STAGING and historical == HISTORY
        fallback = {0: staged, MIDPOINT - 1: historical}
        fallback_values = [fallback.get(member) for member in SAMPLES]
        resolved = [candidate if candidate is not None else fallback
                    for candidate, fallback in zip(candidates, fallback_values, strict=True)]
        span = tuples.range(self.prefix + ("event",))
        events = list(tr.get_range(span.start, span.stop, limit=2))
        if archive == tuples.pack((COMMITTED, b"A", 1)):
            assert bundle == COMMITTED
            assert raw == candidates == resolved == [b"member"] * len(SAMPLES)
            event, = events
            assert event.value == b"A"
            return version, "published"

        assert archive == tuples.pack((PENDING, b"A", 1))
        assert bundle in (PREPARING, SEALED)
        assert candidates == [None] * len(SAMPLES) and resolved == fallback_values
        assert not events
        written = raw.count(b"member")
        assert raw == [b"member"] * written + [None] * (len(raw) - written)
        if bundle == SEALED:
            assert written == len(SAMPLES)
            return version, "sealed"
        if written == len(SAMPLES):
            return version, "prewritten"
        if written == SAMPLES.index(MIDPOINT):
            return version, "midpoint"
        return version, "partial" if written else "empty"


def sample_continuously(probe, done, seen):
    observations = []
    while not done.is_set():
        sample = probe.stage(probe.transaction())
        observations.append(sample)
        seen[sample[1]].set()
    return observations


def sample_across_publish(probe, barrier):
    pinned = probe.transaction()
    before = probe.stage(pinned)
    assert before[1] == "sealed"
    barrier.wait()
    barrier.wait()
    assert probe.stage(pinned) == before
    current = probe.stage(probe.transaction())
    assert current[1] == "published" and current[0] > before[0]
    return before[0], current[0]


def wait_for(seen_by_reader, stage):
    assert all(stages[stage].wait(WAIT) for stages in seen_by_reader), stage


def exercise(db):
    probe = Publication(db)
    probe.init()
    seen = [{stage: Event() for stage in STAGES} for _ in range(2)]
    done = Event()
    barrier = Barrier(2, timeout=WAIT)
    with ThreadPoolExecutor(max_workers=3) as readers:
        pending = [readers.submit(sample_continuously, probe, done, stages) for stages in seen]
        try:
            wait_for(seen, "empty")
            for start in range(0, MEMBERS, PREWRITE_BATCH):
                commit(probe.prepare_prewrite(start, start + PREWRITE_BATCH))
                if start == 0:
                    wait_for(seen, "partial")
                if start == MIDPOINT - PREWRITE_BATCH:
                    wait_for(seen, "midpoint")
            wait_for(seen, "prewritten")
            seal = probe.transaction()
            assert seal[probe.key("bnd", b"A")].value == PREPARING
            seal[probe.key("bnd", b"A")] = SEALED
            commit(seal)
            wait_for(seen, "sealed")

            publish = probe.prepared_publish(b"A", 1)
            assert publish is not None
            affected_bytes = publish.get_approximate_size().wait()
            assert affected_bytes <= 128 * 1024
            anchor = readers.submit(sample_across_publish, probe, barrier)
            barrier.wait()
            commit(publish)
            committed = publish.get_committed_version()
            barrier.wait()
            anchored, fresh = anchor.result(timeout=WAIT)
            assert anchored < committed <= fresh
            wait_for(seen, "published")
        finally:
            done.set()
            barrier.abort()

    counters = Counter()
    sample_versions = set()
    for future in pending:
        observations = future.result()
        assert {stage for _, stage in observations} == set(STAGES)
        for version, stage in observations:
            assert (version >= committed) == (stage == "published")
            counters[stage] += 1
            sample_versions.add(version)
    assert len(sample_versions) >= len(STAGES)
    probe.verify_snapshot(probe.transaction(), MEMBERS, True)
    assert probe.prepared_publish(b"A", 1) == b"A"
    event, = probe.events()
    stamp = tuples.unpack(event.key)[-2]
    assert int.from_bytes(stamp.tr_version[:8], "big") == committed
    print(f"P4-01 concurrent 16 volumes/{MEMBERS} members: {MEMBERS // PREWRITE_BATCH} prewrite commits, "
          f"stage samples={dict(counters)}, distinct FDB read versions={len(sample_versions)}, "
          f"final bytes={affected_bytes}, pinned GRV={anchored}, commit={committed}, fresh GRV={fresh}",
          flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release_dir", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("the probe requires enabled assertions")
    fdb.api_version(740)
    with local_cluster(args.release_dir.resolve()) as db:
        exercise(db)


if __name__ == "__main__":
    main()
