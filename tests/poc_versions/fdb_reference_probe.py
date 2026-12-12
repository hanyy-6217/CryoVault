"""CR4-002 subset: version references and exclusive GC claim in isolated FDB."""

import argparse
from pathlib import Path

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import commit, expect_conflict, local_cluster


class ReferenceCase:
    def __init__(self, db, name, source):
        self.db = db
        self.prefix = ("cryovault-version-poc", name, source)

    def key(self, *suffix):
        return tuples.pack(self.prefix + suffix)

    def tr(self):
        transaction = self.db.create_transaction()
        transaction.options.set_timeout(4_000)
        return transaction

    def versions_and_marker(self):
        tr = self.tr()
        tr[self.key("source")] = b"ACTIVE"
        tr[self.key("version", "v1")] = b"LIVE"
        tr[self.key("version", "v2")] = b"LIVE"
        tr[self.key("reference", "v1")] = b"content"
        tr[self.key("reference", "v2")] = b"content"
        tr[self.key("head")] = b"v1"
        commit(tr)
        tr = self.tr()
        assert tr[self.key("head")].value == b"v1"
        tr[self.key("head")] = b"v2"
        commit(tr)
        assert self.prepare_claim() is None
        tr = self.tr()
        assert tr[self.key("head")].value == b"v2"
        tr[self.key("version", "marker")] = b"DELETE_MARKER"
        tr[self.key("head")] = b"marker"
        commit(tr)

    def retire(self, version):
        tr = self.tr()
        assert tr[self.key("version", version)].value == b"LIVE"
        if tr[self.key("hold", version)].value is not None:
            return False
        tr[self.key("version", version)] = b"RETIRED"
        tr[self.key("retired_event", version)] = b"once"
        del tr[self.key("reference", version)]
        commit(tr)
        return True

    def prepare_claim(self):
        tr = self.tr()
        if tr[self.key("source")].value != b"ACTIVE":
            return None
        for kind in ("reference", "pin"):
            span = tuples.range(self.prefix + (kind,))
            if list(tr.get_range(span.start, span.stop, limit=1)):
                return None
        tr[self.key("source")] = b"GC_CLAIMED"
        return tr

    def prepare_pin(self):
        tr = self.tr()
        if tr[self.key("source")].value != b"ACTIVE":
            return None
        tr[self.key("pin", "late-reader")] = b"HELD"
        return tr


def exercise(db, source):
    for race in ("pin-first", "gc-first"):
        for run in range(20):
            case = ReferenceCase(db, f"{race}-{run}", source)
            case.versions_and_marker()
            assert case.db[case.key("head")] == b"marker"
            for version in ("v1", "v2"):
                assert case.db[case.key("version", version)] == b"LIVE"
            assert case.prepare_claim() is None
            assert case.retire("v1")
            assert case.prepare_claim() is None
            case.db[case.key("hold", "v2")] = b"legal"
            assert not case.retire("v2")
            assert case.prepare_claim() is None
            del case.db[case.key("hold", "v2")]
            assert case.retire("v2")

            claim, pin = case.prepare_claim(), case.prepare_pin()
            if race == "pin-first":
                commit(pin)
                expect_conflict(claim)
                assert case.prepare_claim() is None
                assert case.db[case.key("source")] == b"ACTIVE"
            else:
                commit(claim)
                expect_conflict(pin)
                assert case.prepare_pin() is None
                assert case.db[case.key("source")] == b"GC_CLAIMED"
    print(f"{source}: marker, shared refs, hold and 20 iterations per claim/pin ordering passed", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release_dir", type=Path)
    args = parser.parse_args()
    fdb.api_version(740)
    with local_cluster(args.release_dir.resolve()) as db:
        for source in ("staging", "tape"):
            exercise(db, source)


if __name__ == "__main__":
    main()
