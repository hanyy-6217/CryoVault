"""Segmented single-drive replica PoC on two directory-backed test volumes."""

import argparse
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
import tempfile

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import Probe, commit, local_cluster
from tests.poc_s3.s3_flow import save_exclusive

SEGMENT_BYTES = 128 * 1024


class Drive:
    def __init__(self, root):
        self.root = root
        self.mounted = None
        self.history = []

    @contextmanager
    def mount(self, label):
        assert self.mounted is None
        self.mounted = label
        self.history.append(label)
        try:
            yield self.root / label
        finally:
            self.mounted = None


class Replica:
    def __init__(self, probe, root, drive, expected):
        self.probe = probe
        self.root = root
        self.drive = drive
        self.expected = expected

    def transfer(self, number, fault=None):
        key = self.probe.key("segment", number)
        expected = self.expected[number]
        if self.probe.db[key] == expected:
            return
        file_name = f"segment-{number:02d}"
        data = self.stage_segment(number, file_name, expected)
        assert sha256(data).digest() == expected
        with self.drive.mount("destination") as destination:
            candidate = destination / file_name
            if not candidate.exists():
                save_exclusive(candidate, data, durable=True)
            if sha256(candidate.read_bytes()).digest() != expected:
                raise RuntimeError("destination checksum mismatch")
        if fault == "before-metadata":
            raise InterruptedError("injected after durable segment write")
        tr = self.probe.transaction()
        assert tr[key].value in (None, expected)
        tr[key] = expected
        commit(tr)
        if fault == "after-metadata":
            raise InterruptedError("injected after segment commit")
        self.finish_segment(file_name)

    def stage_segment(self, number, file_name, expected):
        staging = self.root / "staging" / file_name
        if any(path != staging for path in staging.parent.iterdir()):
            raise RuntimeError("single-segment staging reservation in use")
        if not staging.exists():
            save_exclusive(staging, self.read_source(file_name, expected), durable=True)
        return staging.read_bytes()

    def read_source(self, file_name, expected):
        with self.drive.mount("source") as source:
            data = (source / file_name).read_bytes()
        assert len(data) <= SEGMENT_BYTES and sha256(data).digest() == expected
        return data

    def finish_segment(self, file_name):
        (self.root / "staging" / file_name).unlink()

    def reconcile_staging(self, number):
        staging = self.root / "staging" / f"segment-{number:02d}"
        if self.probe.db[self.probe.key("segment", number)] == self.expected[number] and staging.exists():
            assert sha256(staging.read_bytes()).digest() == self.expected[number]
            staging.unlink()

    def publish(self, final_digest):
        tr = self.probe.transaction()
        for number, expected in enumerate(self.expected):
            if tr[self.probe.key("segment", number)].value != expected:
                return False
        tr[self.probe.key("replica")] = final_digest
        commit(tr)
        return True


def exercise(db, root):
    probe = Probe(db, "poc5")
    for directory in ("source", "destination", "staging"):
        (root / directory).mkdir()
    data = [bytes([i + 1]) * SEGMENT_BYTES for i in range(5)]
    for i, payload in enumerate(data):
        save_exclusive(root / "source" / f"segment-{i:02d}", payload, durable=True)
    digest = sha256(b"".join(data)).digest()
    expected = [sha256(payload).digest() for payload in data]
    drive = Drive(root)
    replica = Replica(probe, root, drive, expected)

    for i, injected in enumerate(("before-metadata", "after-metadata")):
        try:
            replica.transfer(i, injected)
        except InterruptedError:
            pass
        else:
            raise AssertionError("fault was not reached")
        assert not replica.publish(digest)
        try:
            replica.transfer(i + 1)
        except RuntimeError as error:
            assert str(error) == "single-segment staging reservation in use"
        else:
            raise AssertionError("staging must retain the pending segment's reservation")
        replica = Replica(probe, root, drive, expected)
        replica.transfer(i)
        replica.reconcile_staging(i)
        assert not list((root / "staging").iterdir())

    invalid = root / "destination" / "segment-02"
    save_exclusive(invalid, b"corrupt", durable=True)
    try:
        replica.transfer(2)
    except RuntimeError as error:
        assert str(error) == "destination checksum mismatch"
    else:
        raise AssertionError("corrupt destination must not publish")
    assert not replica.publish(digest)
    # Remove deliberately corrupted fixture bytes before a clean retry of this test segment.
    invalid.unlink()
    for i in range(2, len(data)):
        replica.transfer(i)
    with drive.mount("destination") as destination:
        result = b"".join((destination / f"segment-{i:02d}").read_bytes() for i in range(len(data)))
    assert len(result) == SEGMENT_BYTES * len(data) and sha256(result).digest() == digest
    assert replica.publish(digest)
    assert db[probe.key("replica")] == digest
    segment_range = tuples.range(probe.prefix + ("segment",))
    assert len(list(db.get_range(segment_range.start, segment_range.stop))) == len(data)
    assert drive.mounted is None
    assert set(drive.history) == {"source", "destination"}
    print(f"POC-5 mock volumes: {len(data)} segments, one mount at a time, "
          f"restart before/after commit, corrupt segment rejected, final SHA-256 {digest.hex()}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release_dir", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("the probe requires enabled assertions")
    fdb.api_version(740)
    with tempfile.TemporaryDirectory(prefix="cryovault-poc5-") as work:
        with local_cluster(args.release_dir.resolve()) as db:
            exercise(db, Path(work))


if __name__ == "__main__":
    main()
