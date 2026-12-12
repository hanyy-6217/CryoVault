"""P4-13 local manifest validation and crash recovery on disposable FoundationDB."""

from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess
import sys

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import Probe, commit, expect_conflict

UNKNOWN = 1021
NATIVE_CASES = 120
NATIVE_ROUNDS = 3
FIRST = (b"v1", 1, 4)
SECOND = (b"v2", 2, 4)
SUPERSEDED = (b"v3", 1, 4)
LATER = (b"v4", 1, 4)
PAGES = ((FIRST,), (SECOND, SUPERSEDED))
MODES = ("first-member", "event-completion")


def manifest(pages):
    bodies = tuple(tuples.pack(page) for page in pages)
    digests = tuple(sha256(body).digest() for body in bodies)
    root = sha256(tuples.pack(digests)).digest()
    return tuples.pack((root, len(digests), sum(map(len, pages)), digests)), tuple(zip(digests, bodies))


class Consumer(Probe):
    # The tiny fixture revalidates every page in each transaction.
    # This probe measures fault semantics, without establishing large-manifest validation bounds.

    def __init__(self, db, case):
        super().__init__(db, case)
        self.events = tuples.range(self.prefix + ("event",))
        self.cursor = self.key("finished-event")
        self.progress = self.key("member-progress")

    def seed(self):
        tr = self.transaction()
        for sequence, pages in enumerate((PAGES, ((LATER,),))):
            header, bodies = manifest(pages)
            event_key = tuples.pack_with_versionstamp(
                self.prefix + ("event", tuples.Versionstamp.incomplete(sequence))
            )
            tr.set_versionstamped_key(event_key, header)
            for digest, body in bodies:
                tr[self.key("page", digest)] = body
        for version, _, generation in (FIRST, SECOND, SUPERSEDED, LATER):
            current = generation + (version == SUPERSEDED[0])
            tr[self.key("generation", version)] = tuples.pack((current,))
        commit(tr)

    def source_events(self):
        return list(self.db.get_range(self.events.start, self.events.stop))

    def verified_pages(self, tr, header):
        root, page_count, member_count, digests = tuples.unpack(header)
        if page_count != len(digests) or root != sha256(tuples.pack(digests)).digest():
            return None
        pages = []
        for digest in digests:
            body = tr[self.key("page", digest)].value
            if body is None or sha256(body).digest() != digest:
                return None
            page = tuples.unpack(body)
            if not page:
                return None
            pages.append(page)
        if not pages or sum(map(len, pages)) != member_count:
            return None
        return pages

    def prepare_member(self, event_key):
        tr = self.transaction()
        cursor = tr[self.cursor].value or self.events.start
        first = fdb.KeySelector.first_greater_than(cursor)
        next_events = list(tr.get_range(first, self.events.stop, limit=1))
        if not next_events or next_events[0].key != event_key:
            return None
        pages = self.verified_pages(tr, next_events[0].value)
        if pages is None:
            return None
        saved = tr[self.progress].value
        pending, page_index, member_index = tuples.unpack(saved) if saved else (event_key, 0, 0)
        assert pending == event_key
        member = pages[page_index][member_index]
        version, _, generation = member
        if tr[self.key("generation", version)].value == tuples.pack((generation,)):
            task = self.key("replicate", *member)
            if tr[task].value is None:
                created = tuples.pack_with_versionstamp((event_key, tuples.Versionstamp.incomplete()))
                tr.set_versionstamped_value(task, created)
        else:
            tr[self.key("obsolete", *member)] = event_key

        member_index += 1
        if member_index == len(pages[page_index]):
            page_index, member_index = page_index + 1, 0
        if page_index == len(pages):
            del tr[self.progress]
            tr[self.cursor] = event_key
        else:
            tr[self.progress] = tuples.pack((event_key, page_index, member_index))
        return tr

    def state(self):
        progress = self.db[self.progress]
        return self.db[self.cursor], tuples.unpack(progress) if progress else None

    def tasks(self, event):
        task_range = tuples.range(self.prefix + ("replicate",))
        values = {}
        for record in self.db.get_range(task_range.start, task_range.stop):
            owner, creation_version = tuples.unpack(record.value)
            assert creation_version.is_complete()
            if owner == event:
                values[tuples.unpack(record.key)[-3:]] = record.value
        return values

    def obsolete(self):
        return self.db[self.key("obsolete", *SUPERSEDED)]


def exercise_manifest_recovery(db):
    consumer = Consumer(db, "multi-page-members")
    consumer.seed()
    event, later = consumer.source_events()
    _, bodies = manifest(PAGES)
    digest, body = bodies[1]
    second_page = consumer.key("page", digest)
    for invalid_page in (None, b"corrupt"):
        if invalid_page is None:
            del db[second_page]
        else:
            db[second_page] = invalid_page
        assert consumer.prepare_member(event.key) is None
        assert consumer.prepare_member(later.key) is None
        assert consumer.state() == (None, None)
        assert consumer.tasks(event.key) == {} and consumer.obsolete() is None
    db[second_page] = body

    root, page_count, member_count, digests = tuples.unpack(event.value)
    for header in ((bytes(32), page_count, member_count, digests),
                   (root, page_count + 1, member_count, digests),
                   (root, page_count, member_count + 1, digests)):
        db[event.key] = tuples.pack(header)
        assert consumer.prepare_member(event.key) is None
        assert consumer.state() == (None, None) and consumer.tasks(event.key) == {}
    db[event.key] = event.value

    interrupted = consumer.prepare_member(event.key)
    interrupted.cancel()
    assert consumer.state() == (None, None) and not consumer.tasks(event.key)
    competing = consumer.prepare_member(event.key)
    commit(consumer.prepare_member(event.key))
    expect_conflict(competing)
    first_task = consumer.tasks(event.key)
    assert set(first_task) == {FIRST}
    assert consumer.state() == (None, (event.key, 1, 0))

    resumed = Consumer(db, "multi-page-members")
    assert resumed.prepare_member(later.key) is None
    commit(resumed.prepare_member(event.key))
    assert resumed.state() == (None, (event.key, 1, 1))
    assert resumed.tasks(event.key)[FIRST] == first_task[FIRST]
    assert resumed.prepare_member(later.key) is None and resumed.obsolete() is None
    finish(resumed, event.key, later.key)
    print("P4-13 two pages/three members: missing or corrupt second page and bad root/counts "
          "left zero tasks/progress; native 1020 fenced concurrent page commit; partial page "
          "survived reopening consumer without cursor advance; obsolete verdict durable", flush=True)


def finish(consumer, event, later):
    before = consumer.tasks(event)
    for _ in range(sum(map(len, PAGES))):
        if consumer.state()[0] == event:
            break
        assert consumer.prepare_member(later) is None and consumer.obsolete() is None
        commit(consumer.prepare_member(event))
    assert consumer.state() == (event, None) and consumer.obsolete() == event
    tasks = consumer.tasks(event)
    assert set(tasks) == {FIRST, SECOND}
    assert all(tasks[key] == value for key, value in before.items())
    assert consumer.prepare_member(event) is None
    commit(consumer.prepare_member(later))
    assert consumer.state() == (later, None)
    assert set(consumer.tasks(later)) == {LATER} and consumer.tasks(event) == tasks
    task_range = tuples.range(consumer.prefix + ("replicate",))
    task_rows = list(consumer.db.get_range(task_range.start, task_range.stop))
    assert len(task_rows) == 3


def native_client(cluster_file, start, modes):
    if not re.fullmatch(r"cryovault:poc4@127\.0\.0\.1:\d+\n", Path(cluster_file).read_text()):
        raise ValueError("expected a disposable loopback cluster")
    fdb.api_version(740)
    fdb.options.set_client_buggify_section_activated_probability(100)
    fdb.options.set_client_buggify_section_fired_probability(25)
    fdb.options.set_client_buggify_enable()
    db = fdb.open(cluster_file)
    errors = {}
    for mode in modes:
        for index in range(start, start + NATIVE_CASES):
            case = f"native-{mode}-{index}"
            consumer = Consumer(db, case)
            try:
                event, _ = consumer.source_events()
                tr = consumer.prepare_member(event.key)
            except fdb.FDBError:
                continue
            try:
                commit(tr)
            except fdb.FDBError as error:
                errors[case] = error.code
    print(json.dumps(errors))


def sample_unknown(db, cluster_file, evidence, start, modes):
    samples = []
    for mode in modes:
        for index in range(start, start + NATIVE_CASES):
            case = f"native-{mode}-{index}"
            consumer = Consumer(db, case)
            consumer.seed()
            event, _ = consumer.source_events()
            if mode == "event-completion":
                for _ in range(2):
                    commit(consumer.prepare_member(event.key))
            samples.append((mode, case, consumer.tasks(event.key)))

    output = subprocess.check_output([sys.executable, "-m", __spec__.name, cluster_file, str(start), *modes],
                                     text=True, timeout=120)
    errors = json.loads(output)
    for mode, case, original_tasks in samples:
        # The faulting process has exited. Resolve unknown outcomes from FDB.
        resumed = Consumer(db, case)
        event, later = resumed.source_events()
        tasks = resumed.tasks(event.key)
        if mode == "first-member":
            advanced = FIRST in tasks
            assert set(tasks) == ({FIRST} if advanced else set())
            assert resumed.state() == (None, (event.key, 1, 0) if advanced else None)
            assert resumed.obsolete() is None
        else:
            advanced = resumed.obsolete() is not None
            assert resumed.state() == ((event.key, None) if advanced else (None, (event.key, 1, 1)))
            assert tasks == original_tasks and set(tasks) == {FIRST, SECOND}
        if errors.get(case) == UNKNOWN:
            evidence[mode]["committed" if advanced else "uncommitted"] += 1
        finish(resumed, event.key, later.key)


def exercise_unknown(db, server):
    cluster_file = server.args[server.args.index("-C") + 1]
    evidence = {mode: {"committed": 0, "uncommitted": 0} for mode in MODES}
    attempts = dict.fromkeys(MODES, 0)
    for round_number in range(NATIVE_ROUNDS):
        missing = [mode for mode, outcomes in evidence.items() if not all(outcomes.values())]
        if not missing:
            break
        for mode in missing:
            attempts[mode] += NATIVE_CASES
        sample_unknown(db, cluster_file, evidence, round_number * NATIVE_CASES, missing)
    assert all(all(outcomes.values()) for outcomes in evidence.values()), (attempts, evidence)
    print(f"P4-13 native {UNKNOWN}, attempts per phase={attempts}: {evidence}; "
          "all resumed with two stable task records and cursor fenced until completion", flush=True)


if __name__ == "__main__":
    if not __debug__ or len(sys.argv) not in (4, 5):
        raise SystemExit("expected the lifecycle harness's disposable fault-client invocation")
    cluster_file, offset, *modes = sys.argv[1:]
    if any(mode not in MODES for mode in modes) or len(set(modes)) != len(modes):
        raise SystemExit("invalid fault-client phases")
    start = int(offset)
    if start not in range(0, NATIVE_CASES * NATIVE_ROUNDS, NATIVE_CASES):
        raise SystemExit("invalid fault-client offset")
    native_client(cluster_file, start, modes)
