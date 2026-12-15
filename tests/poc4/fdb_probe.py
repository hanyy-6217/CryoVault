"""Isolated CR4-001 transaction probe. HAL and physical I/O are deliberately absent."""

import argparse
from contextlib import contextmanager
from pathlib import Path
import socket
import subprocess
import tempfile
import time

import fdb
import fdb.tuple as tuples

ACTIVE = b"ACTIVE"
DRAINING = b"DRAINING"
PENDING = b"PENDING"
COMMITTED = b"COMMITTED"
SEALED = b"SEALED"
ABANDONED = b"ABANDONED"
REAPING = b"REAPING"
HELD = b"HELD"
RUNNING = b"RUNNING"
CONFLICT = 1020
VOLUMES = 16
PREWRITE_BATCH = 50


@contextmanager
def local_cluster(release, *, with_process=False, storage_engine="memory", wrap_command=None, scratch_dir=None):
    def command(args):
        return wrap_command(args) if wrap_command is not None else args

    with tempfile.TemporaryDirectory(prefix="cryovault-fdb-", dir=scratch_dir) as run:
        path = Path(run)
        with socket.socket() as reservation:
            reservation.bind(("127.0.0.1", 0))
            address = f"127.0.0.1:{reservation.getsockname()[1]}"
        config = path / "fdb.cluster"
        config.write_text(f"cryovault:poc4@{address}\n")
        for directory in ("data", "logs"):
            (path / directory).mkdir()
        server = subprocess.Popen(
            command([
                str(release / "fdbserver.x86_64"),
                "-p", address, "-l", address, "-C", str(config),
                "-d", str(path / "data"), "-L", str(path / "logs"),
            ]),
            stdout=subprocess.DEVNULL,
        )
        try:
            subprocess.run(
                command([str(release / "fdbcli.x86_64"), "-C", str(config),
                         "--exec", f"configure new single {storage_engine}"]),
                check=True, timeout=25,
            )
            db = fdb.open(str(config))
            yield (db, server) if with_process else db
        finally:
            if server.poll() is None:
                server.terminate()
                try:
                    server.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    server.kill()
                    server.wait(timeout=10)


class Probe:
    def __init__(self, db, case, volumes=1):
        if not 1 <= volumes <= VOLUMES:
            raise ValueError("volume count outside the probe limit")
        self.db = db
        self.prefix = ("cryovault-poc4", case)
        self.volumes = range(volumes)

    def key(self, *suffix):
        return tuples.pack(self.prefix + suffix)

    def transaction(self):
        tr = self.db.create_transaction()
        tr.options.set_timeout(4000)
        return tr

    def begin_attempt(self):
        tr = self.transaction()
        tr[self.key("archive")] = tuples.pack((PENDING, b"A", 1))
        tr[self.key("bnd", b"A")] = SEALED
        for vol in self.volumes:
            tr[self.key("guard", vol)] = ACTIVE
            tr[self.key("vol_ref", vol, b"A")] = b"media-01"
        tr.commit().wait()

    def prepare_prewrite(self, start, stop):
        # Six writes per object; limit each test batch to 300 keys.
        assert 0 <= start < stop <= start + PREWRITE_BATCH
        tr = self.transaction()
        spaces = ("loc", "chk", "t_idx", "bnd_obj", "placement_ref", "attempt_gc")
        for member in range(start, stop):
            for space in spaces:
                tr[self.key(space, b"A", member)] = b"member"
        return tr

    def prewrite(self, members):
        for start in range(0, members, PREWRITE_BATCH):
            commit(self.prepare_prewrite(start, min(members, start + PREWRITE_BATCH)))

    def prepared_publish(self, attempt, epoch):
        tr = self.transaction()
        status, winner, current_epoch = tuples.unpack(tr[self.key("archive")].value)
        if status == COMMITTED and tr[self.key("bnd", winner)].value == COMMITTED:
            return winner
        if (status, winner, current_epoch) != (PENDING, attempt, epoch):
            return None
        if tr[self.key("bnd", attempt)].value != SEALED:
            return None
        for vol in self.volumes:
            if tr[self.key("guard", vol)].value != ACTIVE:
                return None
            if tr[self.key("vol_ref", vol, attempt)].value != b"media-01":
                return None
        tr[self.key("bnd", attempt)] = COMMITTED
        tr[self.key("archive")] = tuples.pack((COMMITTED, attempt, epoch))
        event = tuples.pack_with_versionstamp(self.prefix + ("event", tuples.Versionstamp.incomplete(), b"archive"))
        tr.set_versionstamped_key(event, attempt)
        return tr

    def locations(self, members):
        return self.locations_at(self.transaction(), members)

    def locations_at(self, tr, members):
        status, winner, _ = tuples.unpack(tr[self.key("archive")].value)
        if status != COMMITTED or tr[self.key("bnd", winner)].value != COMMITTED:
            return [None] * len(members)
        reads = [tr[self.key("loc", winner, member)] for member in members]
        return [value.value for value in reads]

    def verify_snapshot(self, tr, count, visible):
        key_range = tuples.range(self.prefix + ("loc", b"A"))
        status, winner, _ = tuples.unpack(tr[self.key("archive")].value)
        committed = tr[self.key("bnd", winner)].value == COMMITTED
        assert (status == COMMITTED and committed) == visible
        if visible:
            rows = tr.get_range(key_range.start, key_range.stop)
            for index, row in zip(range(count), rows, strict=True):
                assert (row.key, row.value) == (self.key("loc", b"A", index), b"member")

    def events(self):
        key_range = tuples.range(self.prefix + ("event",))
        return list(self.db.get_range(key_range.start, key_range.stop))

    def close_admission(self, vol=0):
        tr = self.transaction()
        assert tr[self.key("guard", vol)].value == ACTIVE
        tr[self.key("guard", vol)] = DRAINING
        tr.commit().wait()

    def prepared_takeover(self):
        tr = self.transaction()
        if tuples.unpack(tr[self.key("archive")].value) != (PENDING, b"A", 1):
            return None
        assert tr[self.key("bnd", b"A")].value == SEALED
        tr[self.key("archive")] = tuples.pack((PENDING, b"B", 2))
        tr[self.key("bnd", b"A")] = ABANDONED
        tr[self.key("bnd", b"B")] = SEALED
        for vol in self.volumes:
            tr[self.key("vol_ref", vol, b"B")] = b"media-01"
        return tr


def commit(tr):
    tr.commit().wait()


def expect_conflict(tr):
    try:
        tr.commit().wait()
    except fdb.FDBError as err:
        if err.code == CONFLICT:
            return
        raise
    raise AssertionError("expected conflict but transaction committed")


def sizes_and_visibility(db):
    sizes = {}
    for volumes in (1, 2, 16):
        sizes[volumes] = []
        for count in (1, 1000, 10000, 50000):
            probe = Probe(db, f"volume-{volumes:04d}-count-{count:05d}", volumes)
            probe.begin_attempt()
            probe.prewrite(count)
            before = probe.transaction()
            before_version = before.get_read_version().wait()
            probe.verify_snapshot(before, count, False)
            key_range = tuples.range(probe.prefix)
            if count == 1:
                before_keys = {row.key: row.value for row in before.get_range(key_range.start, key_range.stop)}
            start = time.monotonic()
            publish = probe.prepared_publish(b"A", 1)
            size = publish.get_approximate_size().wait()
            publish.commit().wait()
            elapsed = time.monotonic() - start
            assert elapsed <= 1
            assert size <= (32 * 1024 if volumes == 1 else 128 * 1024)
            assert publish.get_committed_version() > before_version
            after = probe.transaction()
            probe.verify_snapshot(after, count, True)
            probe.verify_snapshot(before, count, False)
            events = probe.events()
            assert len(events) == 1
            if count == 1:
                after_keys = {row.key: row.value for row in after.get_range(key_range.start, key_range.stop)}
                delta = {key for key in before_keys.keys() | after_keys.keys()
                         if before_keys.get(key) != after_keys.get(key)}
                assert delta == {probe.key("archive"), probe.key("bnd", b"A"), events[0].key}
            sizes[volumes].append(size)
            print(f"P4-01/09: volumes={volumes} members_verified={count} bytes={size} "
                  f"snapshot_before={before_version} commit={publish.get_committed_version()} "
                  f"publish_ms={elapsed * 1000:.1f}", flush=True)
        assert len(set(sizes[volumes])) == 1, sizes
    try:
        Probe(db, "too-many-volumes", VOLUMES + 1)
    except ValueError:
        return
    raise AssertionError("accepted 17 volumes")


def exercise_races(db):
    for run in range(20):
        lost_reply = Probe(db, f"lost-reply-{run}")
        lost_reply.begin_attempt()
        commit(lost_reply.prepared_publish(b"A", 1))
        # Simulate the application losing an already successful response.
        assert lost_reply.prepared_publish(b"B", 2) == b"A"
        assert lost_reply.prepared_takeover() is None
        assert len(lost_reply.events()) == 1

        retry = Probe(db, f"takeover-first-{run}")
        retry.begin_attempt()
        old_publish = retry.prepared_publish(b"A", 1)
        commit(retry.prepared_takeover())
        expect_conflict(old_publish)
        assert retry.prepared_publish(b"A", 1) is None
        commit(retry.prepared_publish(b"B", 2))
        assert [event.value for event in retry.events()] == [b"B"]

        publish_first = Probe(db, f"publish-first-{run}")
        publish_first.begin_attempt()
        takeover = publish_first.prepared_takeover()
        commit(publish_first.prepared_publish(b"A", 1))
        expect_conflict(takeover)

        drain_first = Probe(db, f"drain-first-{run}", 2)
        drain_first.begin_attempt()
        publish = drain_first.prepared_publish(b"A", 1)
        drain_first.close_admission(vol=1)
        expect_conflict(publish)
        assert drain_first.prepared_publish(b"A", 1) is None
        assert not drain_first.events()

        live_reference = Probe(db, f"live-reference-{run}", 2)
        live_reference.begin_attempt()
        commit(live_reference.prepared_publish(b"A", 1))
        live_reference.close_admission(vol=1)
        assert live_reference.db[live_reference.key("vol_ref", 1, b"A")] == b"media-01"
        assert len(live_reference.events()) == 1

    print("P4-03/04/06/07 subset: 20 repetitions per ordering passed", flush=True)


def claim_gc(probe, owner, epoch):
    tr = probe.transaction()
    status, winner, _ = tuples.unpack(tr[probe.key("archive")].value)
    assert status == COMMITTED and winner == b"B"
    assert tr[probe.key("bnd", b"A")].value in (ABANDONED, REAPING)
    previous = tr[probe.key("gc", b"A")].value
    if previous is not None:
        assert tuples.unpack(previous)[1] + 1 == epoch
    tr[probe.key("bnd", b"A")] = REAPING
    tr[probe.key("gc", b"A")] = tuples.pack((owner, epoch))
    tr.commit().wait()


def prepare_gc_batch(probe, owner, epoch, item=0):
    tr = probe.transaction()
    status, winner, _ = tuples.unpack(tr[probe.key("archive")].value)
    if status != COMMITTED or winner != b"B" or tr[probe.key("bnd", b"A")].value != REAPING:
        return None
    if tr[probe.key("gc", b"A")].value != tuples.pack((owner, epoch)):
        return None
    if tr[probe.key("gc-isolated", b"A")].value is not None:
        return None
    entry_key = probe.key("directory", b"A", item)
    recorded = tr[entry_key].value
    if recorded is None:
        return None
    if recorded != probe.key("loc", b"A", item):
        tr[probe.key("gc-isolated", b"A")] = entry_key
        return tr
    del tr[recorded]
    del tr[entry_key]
    tr[probe.key("gc-done", b"A", item)] = b"done"
    return tr


def exercise_gc_handoff(db):
    for run in range(20):
        probe = Probe(db, f"gc-handoff-{run}")
        probe.begin_attempt()
        commit(probe.prepared_takeover())
        tr = probe.transaction()
        for attempt in (b"A", b"B"):
            tr[probe.key("loc", attempt, 0)] = attempt
            tr[probe.key("directory", attempt, 0)] = probe.key("loc", attempt, 0)
        tr.commit().wait()
        commit(probe.prepared_publish(b"B", 2))
        claim_gc(probe, b"old", 1)
        interrupted = prepare_gc_batch(probe, b"old", 1)
        interrupted.cancel()
        assert probe.db[probe.key("loc", b"A", 0)] == b"A"
        assert probe.db[probe.key("gc-done", b"A", 0)] is None
        old_batch = prepare_gc_batch(probe, b"old", 1)
        claim_gc(probe, b"new", 2)
        expect_conflict(old_batch)
        assert prepare_gc_batch(probe, b"old", 1) is None
        commit(prepare_gc_batch(probe, b"new", 2))
        assert prepare_gc_batch(probe, b"new", 2) is None
        assert probe.db[probe.key("loc", b"A", 0)] is None
        assert probe.db[probe.key("gc-done", b"A", 0)] == b"done"
        assert probe.locations([0]) == [b"B"]
        foreign = probe.key("directory", b"A", 1)
        probe.db[foreign] = probe.key("loc", b"B", 0)
        commit(prepare_gc_batch(probe, b"new", 2, item=1))
        assert probe.db[probe.key("gc-isolated", b"A")] == foreign
        assert probe.db[probe.key("gc-done", b"A", 1)] is None
        assert probe.locations([0]) == [b"B"]
    print("P4-06: 20 pre-commit interruptions and handoffs preserved the winner; "
          "atomic batch progress and foreign directory quarantine passed", flush=True)


def prepared_read_start(probe):
    tr = probe.transaction()
    if tr[probe.key("guard", 0)].value != ACTIVE or tr[probe.key("read-pin", 0)].value != HELD:
        return None
    tr[probe.key("read-pin", 0)] = RUNNING
    return tr


def exercise_read_drain(db):
    for run in range(20):
        for read_first in (False, True):
            probe = Probe(db, f"read-drain-{read_first}-{run}")
            probe.begin_attempt()
            commit(probe.prepared_publish(b"A", 1))
            tr = probe.transaction()
            assert tr[probe.key("guard", 0)].value == ACTIVE
            tr[probe.key("read-pin", 0)] = HELD
            tr.commit().wait()

            start = prepared_read_start(probe)
            if read_first:
                commit(start)
            probe.close_admission()
            if not read_first:
                expect_conflict(start)
                assert prepared_read_start(probe) is None
            # Represent Reclaim switching away from this volume without releasing the reader.
            tr = probe.transaction()
            del tr[probe.key("vol_ref", 0, b"A")]
            tr.commit().wait()
            assert probe.db[probe.key("read-pin", 0)] == (RUNNING if read_first else HELD)
    print("P4-11 subset: 20 repetitions per HELD-to-RUNNING/close ordering passed", flush=True)


def exercise_checkpoint_boundary(db):
    prefix = ("cryovault-poc4", "checkpoint")
    early_application = db.create_transaction()
    later_application = db.create_transaction()
    early_key = tuples.pack_with_versionstamp(prefix + (tuples.Versionstamp.incomplete(), b"A"))
    later_key = tuples.pack_with_versionstamp(prefix + (tuples.Versionstamp.incomplete(), b"B"))
    early_application.set_versionstamped_key(early_key, b"A")
    later_application.set_versionstamped_key(later_key, b"B")
    commit(later_application)
    checkpoint_tr = db.create_transaction()
    checkpoint = checkpoint_tr.get_read_version().wait()
    commit(early_application)

    key_range = tuples.range(prefix)
    events = list(db.get_range(key_range.start, key_range.stop))
    assert [event.value for event in events] == [b"B", b"A"]
    versions = [int.from_bytes(tuples.unpack(event.key)[-2].tr_version[:8], "big") for event in events]
    assert versions[0] <= checkpoint < versions[1]
    print("P4-13/14 subset: commit-order events respect the snapshot boundary", flush=True)


class WindowGap(Exception):
    """A checkpoint reinitialization is required before further delivery."""


class EventWindow(Probe):
    def __init__(self, db, case):
        super().__init__(db, case)
        self.scope = tuples.range(self.prefix + ("event",))
        self.cursor = self.key("cursor")
        self.active = self.key("window")
        self.stream = self.key("stream")
        self.floor = self.key("trim-floor")

    def seed(self):
        tr = self.transaction()
        tr[self.stream] = b"source-v1"
        tr[self.floor] = self.scope.start
        tr[self.cursor] = tuples.pack((b"source-v1", self.scope.start))
        commit(tr)

    def publish(self, *labels):
        tr = self.transaction()
        for sequence, label in enumerate(labels):
            future_key = tuples.pack_with_versionstamp(
                self.prefix + ("event", tuples.Versionstamp.incomplete(sequence), label))
            tr.set_versionstamped_key(future_key, label)
        commit(tr)

    def verified_cursor(self, tr):
        stream, last = tuples.unpack(tr[self.cursor].value)
        if tr[self.stream].value != stream:
            raise WindowGap("stream identity changed")
        if last < tr[self.floor].value:
            raise WindowGap("cursor precedes trim floor")
        return stream, last

    def open(self):
        tr = self.transaction()
        stream, _ = self.verified_cursor(tr)
        assert tr[self.active].value is None
        upper = tr.get_read_version().wait()
        tr[self.active] = tuples.pack((stream, upper))
        commit(tr)
        return upper

    def step(self):
        tr = self.transaction()
        stream, last = self.verified_cursor(tr)
        recorded_stream, upper = tuples.unpack(tr[self.active].value)
        assert recorded_stream == stream
        # Read at the new transaction's version. Bound the event keys by the
        # frozen source version, including every user version at that edge.
        first_excluded = tuples.Versionstamp((upper + 1).to_bytes(8, "big") + bytes(2), 0)
        stop = self.key("event", first_excluded)
        first = fdb.KeySelector.first_greater_than(last)
        rows = list(tr.get_range(first, stop, limit=1))
        if not rows:
            del tr[self.active]
            commit(tr)
            return None
        row, = rows
        tr[self.cursor] = tuples.pack((stream, row.key))
        tr[self.key("delivered", row.key)] = row.value
        commit(tr)
        return row

    def delivered(self):
        span = tuples.range(self.prefix + ("delivered",))
        return [row.value for row in self.db.get_range(span.start, span.stop)]


def expire_source_read(window, upper, first_event):
    started = time.monotonic()
    deadline = started + 16
    while time.monotonic() < deadline:
        window.db[window.key("clock-progress")] = tuples.pack((time.monotonic_ns(),))
        stale = window.transaction()
        stale.set_read_version(upper)
        try:
            assert stale[first_event.key].value == first_event.value
        except fdb.FDBError as error:
            if error.code != 1007:
                raise
            return time.monotonic() - started
        time.sleep(0.2)
    raise AssertionError("the isolated source did not expire the pinned FDB read version")


def expect_window_gap(step, reason):
    try:
        step()
    except WindowGap as error:
        assert str(error) == reason
    else:
        raise AssertionError("an invalid source window advanced")


def exercise_read_version_window(db):
    case = "event-window"
    window = EventWindow(db, case)
    window.seed()
    window.publish(b"batch-first", b"batch-second")
    upper = window.open()
    first = window.step()
    assert first.value == b"batch-first"
    window.publish(b"new-window")
    lag = expire_source_read(window, upper, first)

    # The stored boundary and full cursor key survive consumer reconstruction.
    resumed = EventWindow(db, case)
    assert db[resumed.active] == tuples.pack((b"source-v1", upper))
    second = resumed.step()
    stamps = [tuples.unpack(row.key)[-2] for row in (first, second)]
    assert stamps[0].tr_version == stamps[1].tr_version
    assert [stamp.user_version for stamp in stamps] == [0, 1]
    assert second.value == b"batch-second"
    assert resumed.step() is None
    assert resumed.delivered() == [b"batch-first", b"batch-second"]

    # Once the window is complete, its last delivered key may become the
    # trim floor. The persisted full cursor remains valid at equality.
    trim = resumed.transaction()
    trim[resumed.floor] = second.key
    del trim[first.key]
    del trim[second.key]
    commit(trim)
    assert resumed.open() > upper
    later = resumed.step()
    assert later.value == b"new-window"
    assert int.from_bytes(tuples.unpack(later.key)[-2].tr_version[:8], "big") > upper
    assert resumed.step() is None

    resumed.publish(b"invalidly-trimmed")
    resumed.open()
    before = (db[resumed.cursor], db[resumed.active])
    db[resumed.stream] = b"replacement-source"
    expect_window_gap(resumed.step, "stream identity changed")
    assert (db[resumed.cursor], db[resumed.active]) == before
    db[resumed.stream] = b"source-v1"
    _, forced_floor = db.get_range(resumed.scope.start, resumed.scope.stop)
    assert forced_floor.value == b"invalidly-trimmed"
    trim = resumed.transaction()
    trim[resumed.floor] = forced_floor.key
    del trim[later.key]
    del trim[forced_floor.key]
    commit(trim)
    expect_window_gap(resumed.step, "cursor precedes trim floor")
    assert (db[resumed.cursor], db[resumed.active]) == before
    assert resumed.delivered() == [b"batch-first", b"batch-second", b"new-window"]
    print(f"P4-13 source window: native 1007 after {lag:.2f}s; fresh page transactions kept "
          "the frozen bound, resumed between same-commit events, and refused "
          "changed stream/trim gap without cursor advance", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release_dir", type=Path, help="directory containing fdbserver.x86_64 and fdbcli.x86_64")
    parser.add_argument("--races-only", action="store_true", help="skip the large bundle samples")
    args = parser.parse_args()
    if not __debug__:
        parser.error("the probe requires enabled assertions")
    fdb.api_version(740)
    with local_cluster(args.release_dir.resolve()) as db:
        if not args.races_only:
            sizes_and_visibility(db)
        exercise_races(db)
        exercise_gc_handoff(db)
        exercise_read_drain(db)
        exercise_checkpoint_boundary(db)
        exercise_read_version_window(db)


if __name__ == "__main__":
    main()
