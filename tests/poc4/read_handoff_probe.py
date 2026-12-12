"""AT-034: native FDB read replay and queue ownership at replica handoff."""

from dataclasses import dataclass, replace
import json
from pathlib import Path
import re
import subprocess
import sys

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import ACTIVE, DRAINING, HELD, RUNNING, Probe, commit, expect_conflict

UNKNOWN = 1021
TRIALS = 160
MAX_BATCHES = 4
RETIRED = b"RETIRED"


@dataclass(frozen=True)
class Read:
    id: bytes
    slot_generation: int
    location: bytes
    attempt: bytes
    volume: tuple
    worker: bytes
    device_epoch: int

    def slot(self):
        return tuples.pack((self.slot_generation, self.location, self.attempt, self.volume))

    def device(self, admission):
        return tuples.pack((admission, self.volume, self.worker, self.device_epoch))

    def pin(self, state):
        return tuples.pack((state, self.id, self.slot(), self.device(ACTIVE)))


OLD = Read(b"read-old", 8, b"vol-a/4096", b"bundle-a", (b"uuid-a", 5), b"worker-a", 12)
NEW = Read(b"read-new", 9, b"vol-b/8192", b"bundle-b", (b"uuid-b", 1), b"worker-b", 13)


class Handoff(Probe):
    def __init__(self, db, case):
        super().__init__(db, f"read-handoff-{case}")
        self.slot = self.key("current-slot")
        self.selected = self.key("selected-read")
        self.isolation = self.key("old-queue-proof")

    def guard(self, reader):
        return self.key("guard", *reader.volume)

    def pin(self, reader):
        return self.key("read-pin", *reader.volume, reader.id)

    def seed(self):
        tr = self.transaction()
        tr[self.slot] = OLD.slot()
        tr[self.guard(OLD)] = OLD.device(ACTIVE)
        tr[self.selected] = OLD.id
        tr[self.pin(OLD)] = OLD.pin(HELD)
        commit(tr)

    def current(self, tr, reader):
        return (tr[self.slot].value == reader.slot() and
                tr[self.guard(reader)].value == reader.device(ACTIVE))

    def allocate(self, reader):
        tr = self.transaction()
        if (not self.current(tr, reader) or tr[self.selected].value is not None
                or tr[self.key("read-history", reader.id)].value is not None):
            return None
        tr[self.selected] = reader.id
        tr[self.pin(reader)] = reader.pin(HELD)
        return tr

    def start(self, reader):
        tr = self.transaction()
        if (not self.current(tr, reader) or tr[self.selected].value != reader.id
                or tr[self.pin(reader)].value != reader.pin(HELD)):
            return None
        tr[self.pin(reader)] = reader.pin(RUNNING)
        return tr

    def deliver(self, reader):
        tr = self.transaction()
        if (not self.current(tr, reader) or tr[self.selected].value != reader.id
                or tr[self.pin(reader)].value != reader.pin(RUNNING)):
            return None
        command = self.key("simulated-command", reader.id)
        if tr[command].value is not None:
            return None
        tr[command] = tuples.pack((reader.location, reader.volume, reader.worker, reader.device_epoch))
        return tr

    def take_over(self):
        tr = self.transaction()
        assert self.current(tr, OLD)
        tr[self.slot] = NEW.slot()
        tr[self.guard(OLD)] = OLD.device(DRAINING)
        tr[self.guard(NEW)] = NEW.device(DRAINING)
        commit(tr)

    def release_old(self):
        tr = self.transaction()
        if (tr[self.slot].value != NEW.slot() or tr[self.selected].value != OLD.id
                or tr[self.guard(OLD)].value != OLD.device(DRAINING)
                or tr[self.guard(NEW)].value != NEW.device(DRAINING)
                or tr[self.isolation].value != isolation_proof(OLD)):
            return None
        old_pin = tr[self.pin(OLD)].value
        assert old_pin in (OLD.pin(HELD), OLD.pin(RUNNING))
        del tr[self.pin(OLD)]
        del tr[self.selected]
        tr[self.key("read-history", OLD.id)] = tuples.pack((RETIRED, old_pin))
        tr[self.guard(NEW)] = NEW.device(ACTIVE)
        return tr

    def commands(self):
        span = tuples.range(self.prefix + ("simulated-command",))
        return [row.value for row in self.db.get_range(span.start, span.stop)]


def isolation_proof(reader, disposition=b"QUEUE_ISOLATED"):
    return tuples.pack((reader.id, reader.volume, reader.worker, reader.device_epoch, disposition))


def recover(fixture, old_state):
    assert fixture.db[fixture.pin(OLD)] == OLD.pin(old_state)
    assert fixture.start(OLD) is None and fixture.deliver(OLD) is None
    assert fixture.allocate(NEW) is None
    assert fixture.release_old() is None and not fixture.commands()
    for proof in (isolation_proof(OLD, b"TIMEOUT_UNKNOWN"),
                  isolation_proof(replace(OLD, worker=NEW.worker, device_epoch=NEW.device_epoch))):
        fixture.db[fixture.isolation] = proof
        assert fixture.release_old() is None and fixture.db[fixture.pin(OLD)] == OLD.pin(old_state)

    fixture.db[fixture.isolation] = isolation_proof(OLD)
    commit(fixture.release_old())
    assert fixture.db[fixture.pin(OLD)] is None
    assert fixture.db[fixture.key("read-history", OLD.id)] == tuples.pack((RETIRED, OLD.pin(old_state)))
    assert fixture.allocate(replace(NEW, id=OLD.id)) is None
    commit(fixture.allocate(NEW))
    assert fixture.release_old() is None
    assert fixture.db[fixture.pin(NEW)] == NEW.pin(HELD) and fixture.deliver(NEW) is None
    assert fixture.start(replace(NEW, worker=OLD.worker)) is None
    assert fixture.start(replace(NEW, device_epoch=OLD.device_epoch)) is None
    commit(fixture.start(NEW))
    commit(fixture.deliver(NEW))
    assert fixture.deliver(NEW) is None and fixture.deliver(OLD) is None
    assert fixture.commands() == [tuples.pack((NEW.location, NEW.volume, NEW.worker, NEW.device_epoch))]


def deterministic(db):
    slot_only = Handoff(db, "slot-changed-before-drain")
    slot_only.seed()
    pending = slot_only.start(OLD)
    assert pending is not None
    slot_only.db[slot_only.slot] = NEW.slot()
    expect_conflict(pending)
    assert slot_only.db[slot_only.guard(OLD)] == OLD.device(ACTIVE)
    assert slot_only.start(OLD) is None and not slot_only.commands()

    for admission_first in (False, True):
        case = f"commit-order-{admission_first}"
        fixture = Handoff(db, case)
        fixture.seed()
        admission = fixture.start(OLD)
        if admission_first:
            commit(admission)
            pending = fixture.deliver(OLD)
        else:
            pending = admission
        assert pending is not None
        fixture.take_over()
        expect_conflict(pending)
        recovered = Handoff(db, case)
        recover(recovered, RUNNING if admission_first else HELD)
    print("AT-034: native 1020 blocked slot-only change and old admission/delivery at takeover; "
          "old pin survived unknown/wrong isolation proof; one new-slot command with a fresh read ID",
          flush=True)


def native_client(cluster_file, first):
    if not re.fullmatch(r"cryovault:poc4@127\.0\.0\.1:\d+\n", Path(cluster_file).read_text()):
        raise ValueError("expected a disposable loopback cluster")
    fdb.api_version(740)
    fdb.options.set_client_buggify_section_activated_probability(100)
    fdb.options.set_client_buggify_section_fired_probability(25)
    fdb.options.set_client_buggify_enable()
    db = fdb.open(cluster_file)
    errors = {}
    for index in range(first, first + TRIALS):
        try:
            tr = Handoff(db, f"native-{index}").start(OLD)
        except fdb.FDBError:
            continue
        try:
            commit(tr)
        except fdb.FDBError as error:
            errors[index] = error.code
    print(json.dumps(errors))


def exercise(db, server):
    deterministic(db)
    cluster_file = server.args[server.args.index("-C") + 1]
    observed = {"committed": 0, "uncommitted": 0}
    for batch in range(MAX_BATCHES):
        first = batch * TRIALS
        for index in range(first, first + TRIALS):
            Handoff(db, f"native-{index}").seed()
        replies = subprocess.check_output(
            [sys.executable, "-m", __spec__.name, cluster_file, str(first)], text=True, timeout=90)
        for index, error in json.loads(replies).items():
            if error != UNKNOWN:
                continue
            fixture = Handoff(db, f"native-{index}")
            assert not fixture.commands()
            # Close the old admission read set before classifying its durable
            # result. Any unresolved late commit must now conflict with takeover.
            fixture.take_over()
            pin = fixture.db[fixture.pin(OLD)]
            assert pin in (OLD.pin(HELD), OLD.pin(RUNNING))
            state = RUNNING if pin == OLD.pin(RUNNING) else HELD
            observed["committed" if state == RUNNING else "uncommitted"] += 1
            recover(fixture, state)
        if all(observed.values()):
            break
    assert all(observed.values()), f"native read admission fault coverage incomplete: {observed}"
    print(f"AT-034 native {UNKNOWN} read admission: {observed} in {batch + 1} batches of {TRIALS}; "
          "zero old-slot duplicate commands after handoff", flush=True)


if __name__ == "__main__":
    if not __debug__ or len(sys.argv) != 3:
        raise SystemExit("expected disposable cluster and native start index")
    native_client(sys.argv[1], int(sys.argv[2]))
