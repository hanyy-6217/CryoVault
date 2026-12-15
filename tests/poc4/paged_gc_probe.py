"""P4-06 multi-row GC pages and native unknown commits on isolated FoundationDB."""

import argparse
from dataclasses import dataclass
import json
from pathlib import Path
import re
import subprocess
import sys

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import (
    COMMITTED, REAPING, Probe, claim_gc, commit, expect_conflict, local_cluster,
)

PAGE_SIZE = 40
NATIVE_CASES = 160
NATIVE_ROUNDS = 5
UNKNOWN = 1021
REAPED = b"REAPED"


class Rejected(Exception):
    pass


@dataclass(frozen=True)
class Ticket:
    owner: bytes
    epoch: int
    start: int
    stop: int

    def receipt(self):
        return tuples.pack((self.owner, self.epoch, self.start, self.stop))


class Reaper(Probe):
    def __init__(self, db, name, count, volumes=1):
        super().__init__(db, name, volumes)
        self.count = count

    def location_keys(self, attempt, member):
        # A and B deliberately reuse volume, generation, LBA and member.
        volume = f"volume-{member % len(self.volumes) + 1}".encode()
        return (
            self.key("loc", attempt, member),
            self.key("chk", attempt, member, 0),
            self.key("t_idx", volume, 7, member * 16, attempt, member, 0),
            self.key("bnd_obj", member, attempt),
            self.key("placement_ref", attempt, member),
        )

    def directory(self, attempt, member):
        return self.key("directory", attempt, member)

    def receipt_key(self, ticket):
        return self.key("gc-receipt", b"A", ticket.owner, ticket.epoch, ticket.start)

    def member_value(self, attempt, member):
        return tuples.pack((attempt, member, b"v1"))

    def seed(self, *, revoke=True):
        self.begin_attempt()
        if revoke:
            commit(self.prepared_takeover())
        self.seed_rows()
        if revoke:
            commit(self.prepared_publish(b"B", 2))
            claim_gc(self, b"old-worker", 1)
        else:
            commit(self.prepared_publish(b"A", 1))

    def seed_rows(self, attempts=(b"A", b"B")):
        for first in range(0, self.count, 20):
            tr = self.transaction()
            for member in range(first, min(first + 20, self.count)):
                tr[self.key("shared", member)] = b"unchanged"
                for attempt in attempts:
                    keys = self.location_keys(attempt, member)
                    for key in keys:
                        tr[key] = self.member_value(attempt, member)
                    tr[self.directory(attempt, member)] = tuples.pack(keys)
            commit(tr)
        tr = self.transaction()
        tr[self.key("gc-shape", b"A")] = tuples.pack((self.count,))
        tr[self.key("gc-cursor", b"A")] = tuples.pack((0,))
        commit(tr)

    def authority(self, tr, owner, epoch):
        archive = tuples.unpack(tr[self.key("archive")].value)
        if (archive[:2] != (COMMITTED, b"B") or
                tr[self.key("bnd", b"B")].value != COMMITTED or
                tr[self.key("bnd", b"A")].value != REAPING or
                tr[self.key("gc", b"A")].value != tuples.pack((owner, epoch)) or
                tr[self.key("gc-isolated", b"A")].value is not None):
            raise Rejected("wrong owner or non-reapable Attempt")
        if any(tr[self.key("vol_ref", volume, b"B")].value != b"media-01" for volume in self.volumes):
            raise Rejected("winning Attempt volume reference is unresolved")

    def prepare_page(self, ticket):
        tr = self.transaction()
        self.authority(tr, ticket.owner, ticket.epoch)
        span = tuples.unpack(tr[self.key("gc-shape", b"A")].value)[0]
        if not 0 <= ticket.start < ticket.stop <= span or ticket.stop - ticket.start > PAGE_SIZE:
            raise Rejected("page outside candidate bounds")
        receipt_key = self.receipt_key(ticket)
        previous = tr[receipt_key].value
        if previous is not None:
            if previous != ticket.receipt():
                raise Rejected("page identity reused with different extent")
            return None
        cursor = tr[self.key("gc-cursor", b"A")]
        if cursor.value != tuples.pack((ticket.start,)):
            raise Rejected("unconfirmed preceding page")
        cleared = []
        for member in range(ticket.start, ticket.stop):
            directory = self.directory(b"A", member)
            keys = self.location_keys(b"A", member)
            expected = self.member_value(b"A", member)
            if (tr[directory].value != tuples.pack(keys) or
                    any(tr[key].value not in (None, expected) for key in keys)):
                tr[self.key("gc-isolated", b"A")] = tuples.pack((member,))
                return tr
            cleared += [directory, *keys]
        for key in cleared:
            del tr[key]
        tr[self.key("gc-cursor", b"A")] = tuples.pack((ticket.stop,))
        tr[receipt_key] = ticket.receipt()
        return tr

    def confirmed(self, ticket):
        # Independent commit-result query. A durable past receipt can be
        # observed after handoff without granting the old owner new authority.
        tr = self.transaction()
        return (tr[self.receipt_key(ticket)].value == ticket.receipt() and
                tuples.unpack(tr[self.key("gc-cursor", b"A")].value)[0] >= ticket.stop)

    def prepare_finish(self, owner, epoch):
        tr = self.transaction()
        self.authority(tr, owner, epoch)
        if tr[self.key("gc-cursor", b"A")].value != tr[self.key("gc-shape", b"A")].value:
            raise Rejected("page cursor has not reached the declared bound")
        pending = tuples.range(self.prefix + ("directory", b"A"))
        if list(tr.get_range(pending.start, pending.stop, limit=1)):
            raise Rejected("directory entries remain")
        for kind in ("pin", "unknown-io"):
            scoped = tuples.range(self.prefix + (kind, b"A"))
            # A stale or unknown volume identity is itself a reason to
            # retain the Attempt's volume references. Read the full prefix
            # with a one-row limit, including an empty-range conflict.
            if (tr[self.key(kind, b"A")].value is not None or
                    list(tr.get_range(scoped.start, scoped.stop, limit=1))):
                raise Rejected("unresolved I/O or active read pin")
        tr[self.key("bnd", b"A")] = REAPED
        for volume in self.volumes:
            del tr[self.key("vol_ref", volume, b"A")]
        return tr

    def snapshot(self):
        interval = tuples.range(self.prefix)
        return {row.key: row.value for row in self.db.get_range(interval.start, interval.stop)}


def rejected(op):
    try:
        op()
    except Rejected:
        return
    raise AssertionError("expected reaper operation to be rejected")


def changed(before, after):
    return {key for key in before.keys() | after.keys() if before.get(key) != after.get(key)}


def check_page(probe, ticket, before, after):
    expected = {key for index in range(ticket.start, ticket.stop)
                for key in (probe.directory(b"A", index), *probe.location_keys(b"A", index))
                if key in before}
    assert changed(before, after) == expected | {
        probe.key("gc-cursor", b"A"), probe.receipt_key(ticket)}
    assert probe.confirmed(ticket)


def multi_page(db):
    max_bytes = max_mutations = 0
    for run in range(20):
        probe = Reaper(db, f"paged-gc-{run}", 125)
        probe.seed()
        first = Ticket(b"old-worker", 1, 0, PAGE_SIZE)
        premature = Ticket(b"old-worker", 1, PAGE_SIZE, 2 * PAGE_SIZE)
        rejected(lambda: probe.prepare_page(premature))
        assert not probe.confirmed(premature)
        rejected(lambda: probe.prepare_finish(b"old-worker", 1))
        initial = probe.snapshot()
        interrupted = probe.prepare_page(first)
        interrupted.cancel()
        assert probe.snapshot() == initial and not probe.confirmed(first)
        stale = probe.prepare_page(first)
        claim_gc(probe, b"new-worker", 2)
        expect_conflict(stale)
        rejected(lambda: probe.prepare_page(first))
        assert not probe.confirmed(first)

        owner, epoch = b"new-worker", 2
        for start in range(0, probe.count, PAGE_SIZE):
            ticket = Ticket(owner, epoch, start, min(start + PAGE_SIZE, probe.count))
            before = probe.snapshot()
            page = probe.prepare_page(ticket)
            max_bytes = max(max_bytes, page.get_approximate_size().wait())
            commit(page)
            after = probe.snapshot()
            if start == 0:
                # The page committed, but this reaper lost its response and
                # was replaced before observing the durable receipt.
                next_page = Ticket(owner, epoch, PAGE_SIZE, 2 * PAGE_SIZE)
                late = probe.prepare_page(next_page)
                claim_gc(probe, b"recovery-worker", 3)
                expect_conflict(late)
                rejected(lambda: probe.prepare_page(next_page))
                assert not probe.confirmed(next_page)
                assert changed(after, probe.snapshot()) == {probe.key("gc", b"A")}
                owner, epoch = b"recovery-worker", 3
            # No call-site receipt is used. A fresh transaction reconciles commit.
            max_mutations = max(max_mutations, len(changed(before, after)))
            check_page(probe, ticket, before, after)
            if start != 0:
                assert probe.prepare_page(ticket) is None
                if ticket.stop > start + 1:
                    rejected(lambda: probe.prepare_page(Ticket(owner, epoch, start, ticket.stop - 1)))
                assert probe.snapshot() == after

        assert probe.locations(list(range(probe.count))) == [probe.member_value(b"B", i)
                                                               for i in range(probe.count)]
        preserved = probe.snapshot()
        for member in range(probe.count):
            assert preserved[probe.key("shared", member)] == b"unchanged"
            assert preserved[probe.directory(b"B", member)] == tuples.pack(probe.location_keys(b"B", member))
            for key in probe.location_keys(b"B", member):
                assert preserved[key] == probe.member_value(b"B", member)
        assert [event.value for event in probe.events()] == [b"B"]
        residual = probe.directory(b"A", probe.count)
        probe.db[residual] = b"injected stray directory entry"
        rejected(lambda: probe.prepare_finish(owner, epoch))
        del probe.db[residual]
        for blocker in ("pin", "unknown-io"):
            probe.db[probe.key(blocker, b"A")] = b"active"
            rejected(lambda: probe.prepare_finish(owner, epoch))
            assert probe.db[probe.key("vol_ref", 0, b"A")] == b"media-01"
            del probe.db[probe.key(blocker, b"A")]
        before = probe.snapshot()
        commit(probe.prepare_finish(owner, epoch))
        after = probe.snapshot()
        assert changed(before, after) == {probe.key("bnd", b"A"), probe.key("vol_ref", 0, b"A")}
        assert probe.db[probe.key("bnd", b"A")] == REAPED
        rejected(lambda: probe.prepare_page(Ticket(owner, epoch, 0, PAGE_SIZE)))

    assert max_bytes <= 256 * 1024 and max_mutations <= 300
    print(f"P4-06 paged: 20 x 125 candidates; 80 reaper commits, max {max_mutations} "
          f"changed keys and {max_bytes} bytes; pre/post-commit handoffs, zero winning/shared "
          "key changes; residual directory, pin and I/O blocked finalization")


def corrupt_cases(db):
    committed = Reaper(db, "fully-published-gc", 4)
    committed.seed(revoke=False)
    snapshot = committed.snapshot()
    ticket = Ticket(b"old-worker", 1, 0, 4)
    rejected(lambda: committed.prepare_page(ticket))
    assert committed.snapshot() == snapshot and not committed.confirmed(ticket)
    partial_winner = Reaper(db, "winner-commit-marker-missing", 4)
    partial_winner.seed()
    del partial_winner.db[partial_winner.key("bnd", b"B")]
    snapshot = partial_winner.snapshot()
    rejected(lambda: partial_winner.prepare_page(ticket))
    assert partial_winner.snapshot() == snapshot and not partial_winner.confirmed(ticket)
    for scenario in ("foreign-directory", "foreign-value"):
        probe = Reaper(db, scenario, 4)
        probe.seed()
        if scenario == "foreign-directory":
            key = probe.directory(b"A", 3)
            probe.db[key] = tuples.pack(probe.location_keys(b"B", 3))
        else:
            key = probe.location_keys(b"A", 3)[0]
            probe.db[key] = probe.member_value(b"B", 3)
        baseline = probe.snapshot()
        commit(probe.prepare_page(ticket))
        assert changed(baseline, probe.snapshot()) == {probe.key("gc-isolated", b"A")}
        assert not probe.confirmed(ticket)
        rejected(lambda: probe.prepare_page(ticket))
    print("P4-06: published A and ambiguous winner refused GC; late foreign directory/value "
          "caused quarantine and zero deletions")


def native_client(cluster_file, start):
    if start not in range(0, NATIVE_CASES * NATIVE_ROUNDS, NATIVE_CASES):
        raise ValueError("invalid native sample offset")
    if not re.fullmatch(r"cryovault:poc4@127\.0\.0\.1:\d+\n", Path(cluster_file).read_text()):
        raise ValueError("expected a disposable loopback cluster")
    fdb.api_version(740)
    fdb.options.set_client_buggify_section_activated_probability(100)
    fdb.options.set_client_buggify_section_fired_probability(25)
    fdb.options.set_client_buggify_enable()
    db = fdb.open(cluster_file)
    ticket = Ticket(b"old-worker", 1, 0, 4)
    results = {}
    for index in range(start, start + NATIVE_CASES):
        probe = Reaper(db, f"native-paged-gc-{index}", 4)
        try:
            tr = probe.prepare_page(ticket)
        except fdb.FDBError:
            continue
        try:
            commit(tr)
        except fdb.FDBError as error:
            results[index] = error.code
    print(json.dumps(results))


def sample_unknown(db, cluster_file, noted, start):
    ticket = Ticket(b"old-worker", 1, 0, 4)
    for index in range(start, start + NATIVE_CASES):
        Reaper(db, f"native-paged-gc-{index}", 4).seed()
    output = subprocess.check_output(
        [sys.executable, "-m", "tests.poc4.paged_gc_probe", "--native-client", cluster_file,
         "--sample-start", str(start)],
        text=True, timeout=90,
    )
    for index, code in json.loads(output).items():
        if code != UNKNOWN:
            continue
        probe = Reaper(db, f"native-paged-gc-{index}", 4)
        if probe.confirmed(ticket):
            noted["committed"] += 1
            assert probe.prepare_page(ticket) is None
        else:
            noted["uncommitted"] += 1
            assert all(probe.db[key] == probe.member_value(b"A", i)
                       for i in range(4) for key in probe.location_keys(b"A", i))
            before = probe.snapshot()
            commit(probe.prepare_page(ticket))
            check_page(probe, ticket, before, probe.snapshot())
        assert all(probe.db[key] is None for i in range(4) for key in probe.location_keys(b"A", i))
        assert all(probe.db[key] == probe.member_value(b"B", i)
                   for i in range(4) for key in probe.location_keys(b"B", i))
        assert probe.confirmed(ticket)
        assert [event.value for event in probe.events()] == [b"B"]


def native_unknown(db, server):
    cluster_file = server.args[server.args.index("-C") + 1]
    noted = {"committed": 0, "uncommitted": 0}
    attempts = 0
    while attempts < NATIVE_CASES * NATIVE_ROUNDS and not all(noted.values()):
        sample_unknown(db, cluster_file, noted, attempts)
        attempts += NATIVE_CASES
    assert all(noted.values()), {"attempts": attempts, **noted}
    print(f"P4-06 native {UNKNOWN} reaper page outcomes in {attempts} attempts: {noted}; receipts reconciled, "
          "no false acknowledgment or extra deletions")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    parser.add_argument("--native-client", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--sample-start", type=int, default=0, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    if args.native_client:
        native_client(str(args.release), args.sample_start)
        return
    fdb.api_version(740)
    with local_cluster(args.release.resolve(), with_process=True) as (db, server):
        multi_page(db)
        corrupt_cases(db)
        native_unknown(db, server)


if __name__ == "__main__":
    main()
