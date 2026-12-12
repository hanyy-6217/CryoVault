"""CR4-003: exercise a real native unknown result on a replay transaction."""

import argparse
from dataclasses import replace
import json
from pathlib import Path
import re
import signal
import subprocess
import sys

import fdb
import fdb.tuple as tuples

from tests.poc4.fault_probe import TIMED_OUT, UNKNOWN, equal_fdb_error
from tests.poc4.fdb_probe import Probe, commit, expect_conflict, local_cluster
from tests.poc_recovery.disaster_probe import (
    CHECKPOINT, READONLY, READY, ReplayRejected, confirm_events, outcome, prepare_apply,
    replay_identity, source_batch,
)
from tests.poc_recovery.format_completion_probe import exercise as exercise_format_completion
from tests.poc_recovery.replay_probe import Event, confirmed_prefix, digest

NATIVE_TRIALS = 160
MAX_NATIVE_BATCHES = 5
RETIRE_DATA = b"permanent"
ARCHIVE_DATA = b"stale-candidate"
RETIRED = Event(11, "retire", "old", digest(RETIRE_DATA))
ARCHIVED = Event(12, "archive", "old", digest(ARCHIVE_DATA))
PAGES = {RETIRED.page_digest: RETIRE_DATA, ARCHIVED.page_digest: ARCHIVE_DATA}


def seed(fixture):
    tr = fixture.transaction()
    tr[fixture.key("cursor")] = tuples.pack((CHECKPOINT,))
    tr[fixture.key("mode")] = READONLY
    tr[fixture.key("version", "old")] = b"LIVE"
    tr[fixture.key("location", "old")] = b"old/1"
    tr[fixture.key("version", "different")] = b"LIVE"
    commit(tr)


def rejected(thunk):
    try:
        thunk()
    except ReplayRejected:
        return
    raise AssertionError("expected replay to be rejected")


def read_receipt(fixture, timeout=4000):
    tr = fixture.transaction()
    tr.options.set_timeout(timeout)
    return outcome(fixture, tr, RETIRED, CHECKPOINT)


def snapshot(fixture, tr=None):
    tr = fixture.transaction() if tr is None else tr
    keys = (("cursor",), ("mode",), ("applied", RETIRED.sequence), ("applied", ARCHIVED.sequence),
            ("version", "old"), ("location", "old"), ("version", "different"))
    return [tr[fixture.key(*key)].value for key in keys]


def recover(fixture):
    # After a timeout, an original transaction may still finish. Observe the
    # receipt, cursor and business state at one FDB read version before retrying.
    read = fixture.transaction()
    committed = outcome(fixture, read, RETIRED, CHECKPOINT)
    before = snapshot(fixture, read)
    assert before[1] == READONLY and before[3] is None and before[-1] == b"LIVE"
    assert before[0] == tuples.pack((RETIRED.sequence if committed else CHECKPOINT,))
    assert before[4:6] == ([b"RETIRED", None] if committed else [b"LIVE", b"old/1"])
    retry = prepare_apply(fixture, RETIRED, CHECKPOINT, PAGES)
    if committed:
        assert retry is None and snapshot(fixture) == before
    else:
        assert before[2] is None
        if retry is not None:
            try:
                commit(retry)
            except fdb.FDBError as error:
                assert error.code == 1020 and read_receipt(fixture)
    assert read_receipt(fixture)
    assert prepare_apply(fixture, RETIRED, CHECKPOINT, PAGES) is None
    assert snapshot(fixture)[2] == replay_identity(RETIRED, CHECKPOINT)
    commit(prepare_apply(fixture, ARCHIVED, RETIRED.sequence, PAGES))
    assert snapshot(fixture) == [
        tuples.pack((ARCHIVED.sequence,)), READONLY,
        replay_identity(RETIRED, CHECKPOINT), replay_identity(ARCHIVED, RETIRED.sequence),
        b"RETIRED", None, b"LIVE",
    ]
    return "committed" if committed else "uncommitted"


def gate_cases(source_db, target, events):
    assert events == [RETIRED, ARCHIVED]
    fixture = Probe(target, "native-replay-gates")
    seed(fixture)
    before = snapshot(fixture)
    rejected(lambda: prepare_apply(fixture, RETIRED, CHECKPOINT, PAGES))
    assert snapshot(fixture) == before
    confirm_events(fixture, events, ARCHIVED.sequence)
    rejected(lambda: prepare_apply(fixture, ARCHIVED, RETIRED.sequence, PAGES))
    rejected(lambda: prepare_apply(fixture, RETIRED, CHECKPOINT, {}))
    corrupt = {**PAGES, RETIRED.page_digest: b"not the confirmed payload"}
    rejected(lambda: prepare_apply(fixture, RETIRED, CHECKPOINT, corrupt))
    rejected(lambda: prepare_apply(fixture, replace(RETIRED, version="different"), CHECKPOINT, PAGES))
    assert snapshot(fixture) == before

    fixture.db[fixture.key("mode")] = READY
    rejected(lambda: prepare_apply(fixture, RETIRED, CHECKPOINT, PAGES))
    fixture.db[fixture.key("mode")] = READONLY
    assert recover(fixture) == "uncommitted"
    complete = snapshot(fixture)
    for wrong in (replace(RETIRED, version="different"), replace(RETIRED, operation="archive")):
        rejected(lambda: prepare_apply(fixture, wrong, CHECKPOINT, PAGES))
    rejected(lambda: prepare_apply(fixture, RETIRED, CHECKPOINT + 1, PAGES))
    rejected(lambda: confirm_events(fixture, [ARCHIVED], ARCHIVED.sequence))
    assert snapshot(fixture) == complete
    fixture.db[fixture.key("cursor")] = tuples.pack((CHECKPOINT,))
    rejected(lambda: read_receipt(fixture))
    fixture.db[fixture.key("cursor")] = complete[0]
    assert snapshot(fixture) == complete

    race = Probe(target, "native-replay-late-race")
    seed(race)
    confirm_events(race, events, ARCHIVED.sequence)
    first = prepare_apply(race, RETIRED, CHECKPOINT, PAGES)
    assert not read_receipt(race)
    retry = prepare_apply(race, RETIRED, CHECKPOINT, PAGES)
    commit(first)
    expect_conflict(retry)
    assert recover(race) == "committed"
    # The separately committed source journal was never altered by recovery.
    source = Probe(source_db, "native-replay-source")
    assert source_db[source.key("version", "old")] == b"RETIRED"
    assert source_db[source.key("location", "old")] is None
    print("CR4-003: missing/corrupt/unconfirmed page, wrong mode or cursor/receipt mismatch refused; "
          "cross-object, action and predecessor reuse rejected; late original fenced retry", flush=True)


def outage(target, server, events):
    fixture = Probe(target, "native-replay-outage")
    seed(fixture)
    confirm_events(fixture, events, ARCHIVED.sequence)
    pending = prepare_apply(fixture, RETIRED, CHECKPOINT, PAGES)
    pending.options.set_timeout(700)
    server.send_signal(signal.SIGSTOP)
    try:
        equal_fdb_error(pending.commit(), TIMED_OUT)
        try:
            read_receipt(fixture, 200)
        except fdb.FDBError as error:
            assert error.code == TIMED_OUT
        else:
            raise AssertionError("unavailable authority must not acknowledge replay success")
    finally:
        server.send_signal(signal.SIGCONT)
    result = recover(fixture)
    print(f"CR4-003: replay commit and independent authority read both timed out; "
          f"after recovery durable result={result}, scope stayed readonly", flush=True)


def native_client(cluster_file, first):
    if not re.fullmatch(r"cryovault:poc4@127\.0\.0\.1:\d+\n", Path(cluster_file).read_text()):
        raise ValueError("expected a disposable loopback cluster")
    fdb.api_version(740)
    fdb.options.set_client_buggify_section_activated_probability(100)
    fdb.options.set_client_buggify_section_fired_probability(25)
    fdb.options.set_client_buggify_enable()
    db = fdb.open(cluster_file)
    failures = {}
    for index in range(first, first + NATIVE_TRIALS):
        fixture = Probe(db, f"native-replay-trial-{index}")
        try:
            prepared = prepare_apply(fixture, RETIRED, CHECKPOINT, PAGES)
        except fdb.FDBError:
            continue
        try:
            commit(prepared)
        except fdb.FDBError as error:
            failures[index] = error.code
    print(json.dumps(failures))


def native_faults(target, server, events):
    cluster_file = server.args[server.args.index("-C") + 1]
    measured = {"committed": 0, "uncommitted": 0}
    for batch in range(MAX_NATIVE_BATCHES):
        first = batch * NATIVE_TRIALS
        for index in range(first, first + NATIVE_TRIALS):
            fixture = Probe(target, f"native-replay-trial-{index}")
            seed(fixture)
            confirm_events(fixture, events, ARCHIVED.sequence)
        output = subprocess.check_output(
            [sys.executable, "-m", "tests.poc_recovery.native_replay_probe",
             "--native-client", str(first), cluster_file],
            text=True, timeout=90,
        )
        for index, code in json.loads(output).items():
            if code == UNKNOWN:
                fixture = Probe(target, f"native-replay-trial-{index}")
                measured[recover(fixture)] += 1
        print(f"CR4-003 native {UNKNOWN} replay outcomes after batch {batch + 1}: {measured}",
              flush=True)
        if all(measured.values()):
            break

    assert all(measured.values()), f"native replay outcomes incomplete after {MAX_NATIVE_BATCHES} batches: {measured}"
    print("CR4-003 native replay: exactly one full receipt/cursor transition per event, "
          "zero resurrection or writable transitions", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    parser.add_argument("--native-client", type=int, metavar="FIRST", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    if args.native_client is not None:
        native_client(str(args.release), args.native_client)
        return
    fdb.api_version(740)
    release = args.release.resolve()
    with local_cluster(release) as primary, local_cluster(release, with_process=True) as (target, server):
        source = Probe(primary, "native-replay-source")
        seed(source)
        batches = (
            source_batch(source, CHECKPOINT, RETIRED.sequence, RETIRED.operation, RETIRED.version, RETIRE_DATA),
            source_batch(source, RETIRED.sequence, ARCHIVED.sequence, ARCHIVED.operation, ARCHIVED.version, ARCHIVE_DATA),
        )
        pages = {event.page_digest: primary[source.key("page", event.page_digest)]
                 for batch in batches for event in batch.events}
        end, events = confirmed_prefix(CHECKPOINT, batches, pages)
        assert end == ARCHIVED.sequence and pages == PAGES
        gate_cases(primary, target, events)
        outage(target, server, events)
        native_faults(target, server, events)
        exercise_format_completion(target, server)


if __name__ == "__main__":
    main()
