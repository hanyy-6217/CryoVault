"""P4-07 native publication, drain and device identity races across sixteen volumes."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
from random import Random
from threading import Barrier, Event

import fdb
import fdb.tuple as tuples

from tests.poc4.fault_probe import (
    PLAN, PREPARING, bind_attempt_fences, expected_receipts, prepared_media_publish, seal, try_batch,
)
from tests.poc4.fdb_probe import (
    ABANDONED, ACTIVE, COMMITTED, CONFLICT, DRAINING, PENDING, SEALED, VOLUMES,
    Probe, commit, expect_conflict, local_cluster,
)

RUNS = 20
SEEDED_RUNS = 10


def identity(volume):
    return tuples.pack((f"uuid-{volume:02d}", 7, 1))


def changed_identity(current, index):
    fields = list(tuples.unpack(current))
    fields[index] = "other-uuid" if index == 0 else fields[index] + 1
    return tuples.pack(tuple(fields))


class GuardedBundle(Probe):
    def __init__(self, db, name):
        super().__init__(db, name, VOLUMES)
        self.begin_attempt()
        tr = self.transaction()
        tr[self.key("bnd", b"A")] = PREPARING
        for volume in self.volumes:
            tr[self.key("fence", volume)] = identity(volume)
        bind_attempt_fences(self, tr, b"A")
        commit(tr)
        for index, row in enumerate(PLAN):
            commit(try_batch(self, b"A", 1, index, row))
        commit(seal(self, b"A", 1, expected_receipts(self.transaction(), self, b"A", 1)))

    def prepare_drain(self, volume, media):
        tr = self.transaction()
        guard = self.key("guard", volume)
        if tr[guard].value != ACTIVE or tr[self.key("fence", volume)].value != media:
            return None
        tr[guard] = DRAINING
        tr[self.key("drain", volume)] = media
        return tr

    def drain_bound(self, tr, volume, media):
        return (tr[self.key("guard", volume)].value == DRAINING and
                tr[self.key("drain", volume)].value == media and
                tr[self.key("fence", volume)].value == media)

    def prepare_format_intent(self, volume, media):
        tr = self.transaction()
        intent = self.key("format-intent", volume)
        if (not self.drain_bound(tr, volume, media) or
                tr[self.key("worker-isolation", volume)].value != media or tr[intent].value is not None):
            return None
        for kind in ("vol_ref", "read-pin", "unknown-io"):
            span = tuples.range(self.prefix + (kind, volume))
            if list(tr.get_range(span.start, span.stop, limit=1)):
                return None
        tr[intent] = media
        return tr

    def release_failed_reference(self, volume, media):
        # Fixture settlement of a known-abandoned write after the simulated
        # worker has been isolated. No physical release is performed here.
        tr = self.transaction()
        assert self.drain_bound(tr, volume, media)
        assert tr[self.key("archive")].value == tuples.pack((PENDING, b"A", 1))
        assert tr[self.key("worker-isolation", volume)].value == media
        for kind in ("read-pin", "unknown-io"):
            span = tuples.range(self.prefix + (kind, volume))
            assert not list(tr.get_range(span.start, span.stop, limit=1))
        tr[self.key("bnd", b"A")] = ABANDONED
        del tr[self.key("vol_ref", volume, b"A")]
        commit(tr)

    def references(self):
        tr = self.transaction()
        return [tr[self.key("vol_ref", volume, b"A")].value for volume in self.volumes]

    def intents(self):
        span = tuples.range(self.prefix + ("format-intent",))
        return {row.key: row.value for row in self.db.get_range(span.start, span.stop)}


def publish_first(probe, target):
    media = identity(target)
    drain = probe.prepare_drain(target, media)
    publish = prepared_media_publish(probe, b"A", 1)
    commit(publish)
    already = publish.get_committed_version()
    commit(drain)
    assert already < drain.get_committed_version()
    assert probe.references() == [b"media-01"] * VOLUMES
    assert [event.value for event in probe.events()] == [b"A"]
    assert prepared_media_publish(probe, b"A", 1) == b"A"
    assert probe.prepare_format_intent(target, media) is None
    probe.db[probe.key("worker-isolation", target)] = media
    assert probe.prepare_format_intent(target, media) is None
    assert not probe.intents()
    return already, drain.get_committed_version()


def drain_first(probe, target):
    media = identity(target)
    publish = prepared_media_publish(probe, b"A", 1)
    drain = probe.prepare_drain(target, media)
    commit(drain)
    expect_conflict(publish)
    assert prepared_media_publish(probe, b"A", 1) is None
    assert not probe.events() and not probe.intents()
    assert probe.prepare_format_intent(target, media) is None
    probe.db[probe.key("worker-isolation", target)] = media
    assert probe.prepare_format_intent(target, media) is None

    probe.release_failed_reference(target, media)
    refs = probe.references()
    assert refs[target] is None and refs.count(b"media-01") == VOLUMES - 1
    for bad_field in (0, 1, 2):
        assert probe.prepare_format_intent(target, changed_identity(media, bad_field)) is None
    isolation = probe.key("worker-isolation", target)
    probe.db[isolation] = changed_identity(media, 2)
    assert probe.prepare_format_intent(target, media) is None
    probe.db[isolation] = media
    for kind in ("read-pin", "unknown-io"):
        prepared = probe.prepare_format_intent(target, media)
        blocker = probe.key(kind, target, b"late-evidence")
        probe.db[blocker] = media
        expect_conflict(prepared)
        assert probe.prepare_format_intent(target, media) is None
        assert not probe.intents()
        del probe.db[blocker]

    intent = probe.prepare_format_intent(target, media)
    commit(intent)
    assert probe.intents() == {probe.key("format-intent", target): media}
    assert probe.prepare_format_intent(target, media) is None
    assert probe.references() == refs and not probe.events()
    return drain.get_committed_version(), intent.get_committed_version()


def identity_race(probe, target, field):
    old = identity(target)
    publish = prepared_media_publish(probe, b"A", 1)
    tr = probe.transaction()
    tr[probe.key("fence", target)] = changed_identity(old, field)
    commit(tr)
    expect_conflict(publish)
    assert prepared_media_publish(probe, b"A", 1) is None
    assert probe.prepare_drain(target, old) is None
    assert not probe.events() and not probe.intents()
    assert probe.references() == [b"media-01"] * VOLUMES
    return tr.get_committed_version()


def seeded_race(db, seed, *, lead=None):
    randomizer = Random(seed)
    probe = GuardedBundle(db, f"guard-three-way-{seed:02d}-{lead or 'simultaneous'}")
    target = randomizer.randrange(VOLUMES)
    media = identity(target)
    prepares = {
        "publish": lambda: prepared_media_publish(probe, b"A", 1),
        "takeover": probe.prepared_takeover,
        "drain": lambda: probe.prepare_drain(target, media),
    }
    order = list(prepares)
    randomizer.shuffle(order)
    ready = Barrier(len(order), timeout=5)
    lead_finished = Event()

    def contender(name):
        try:
            tr = prepares[name]()
            assert tr is not None
        except BaseException:
            ready.abort()
            raise
        ready.wait()
        if lead is not None and name != lead:
            assert lead_finished.wait(5)
        try:
            commit(tr)
        except fdb.FDBError as error:
            assert error.code == CONFLICT
            return {"error": error.code}
        finally:
            if name == lead:
                lead_finished.set()
        return {"commit_version": tr.get_committed_version()}

    with ThreadPoolExecutor(max_workers=len(order)) as workers:
        outcomes = dict(zip(order, workers.map(contender, order), strict=True))

    published = "commit_version" in outcomes["publish"]
    changed_attempt = "commit_version" in outcomes["takeover"]
    drained = "commit_version" in outcomes["drain"]
    assert not (published and changed_attempt)
    if lead is not None:
        assert "commit_version" in outcomes[lead]
    if published:
        expected = COMMITTED, b"A", 1
        assert probe.db[probe.key("bnd", b"A")] == COMMITTED
    elif changed_attempt:
        expected = PENDING, b"B", 2
        assert probe.db[probe.key("bnd", b"A")] == ABANDONED
        assert probe.db[probe.key("bnd", b"B")] == SEALED
    else:
        assert drained
        expected = PENDING, b"A", 1
        assert probe.db[probe.key("bnd", b"A")] == SEALED
    assert tuples.unpack(probe.db[probe.key("archive")]) == expected
    assert [event.value for event in probe.events()] == ([b"A"] if published else [])
    assert probe.references() == [b"media-01"] * VOLUMES
    for volume in probe.volumes:
        assert probe.db[probe.key("vol_ref", volume, b"B")] == (b"media-01" if changed_attempt else None)
        assert probe.db[probe.key("guard", volume)] == (DRAINING if drained and volume == target else ACTIVE)
    probe.db[probe.key("worker-isolation", target)] = media
    assert probe.prepare_format_intent(target, media) is None
    assert not probe.intents()
    print(json.dumps({"seed": seed, "volume": target, "submission_order": order, "controlled_lead": lead,
                      "outcomes": outcomes,
                      "retained_attempt_a_refs": VOLUMES, "simulated_format_intents": 0},
                     sort_keys=True), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("the probe requires enabled assertions")
    fdb.api_version(740)
    with local_cluster(args.release.resolve()) as db:
        for run in range(RUNS):
            target = run % VOLUMES
            p, pd = publish_first(GuardedBundle(db, f"guard-publish-first-{run:02d}"), target)
            d, intent = drain_first(GuardedBundle(db, f"guard-drain-first-{run:02d}"), target)
            field = run % 3
            update = identity_race(GuardedBundle(db, f"guard-identity-race-{run:02d}"), target, field)
            assert p < pd < d < intent < update
            print(json.dumps({"run": run, "volume": target, "identity_field": ("uuid", "generation", "epoch")[field],
                              "published_version": p, "post_publish_drain_version": pd,
                              "drain_first_version": d, "format_intent_version": intent,
                              "identity_update_version": update}, sort_keys=True), flush=True)
        for seed in range(SEEDED_RUNS):
            seeded_race(db, seed)
        for seed, lead in enumerate(("publish", "takeover", "drain")):
            seeded_race(db, seed, lead=lead)


if __name__ == "__main__":
    main()
