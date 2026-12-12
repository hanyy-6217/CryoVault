"""AT-054 segmented replica admission with the Go durable Staging budget."""

import argparse
from hashlib import sha256
import json
from pathlib import Path
import tempfile

import fdb

from tests.poc4.fdb_probe import Probe, local_cluster
from tests.poc5.replica_probe import Drive, Replica
from tests.poc_s3.s3_flow import S3Error, save_exclusive
from tests.poc_s3.staging_pressure import RECOVERY, REPLICA, bridge


class BudgetedReplica(Replica):
    def __init__(self, probe, root, drive, expected, sizes, budget):
        super().__init__(probe, root, drive, expected)
        self.sizes = sizes
        self.budget = budget

    def stage_segment(self, number, file_name, expected):
        reservation = f"replica-attempt-1/segment-{number}"
        size = self.sizes[number]
        self.budget.require("reserve", reservation, kind=REPLICA, size=size)
        blob = self.root / "budget" / expected.hex()
        if blob.exists():
            data = blob.read_bytes()
            if len(data) != size or sha256(data).digest() != expected:
                raise RuntimeError("retained staging receipt does not match its bytes")
        else:
            try:
                data = self.read_source(file_name, expected)
                assert len(data) == size
            except (OSError, AssertionError):
                self.budget.require("cancel", reservation)
                raise
        self.budget.require("stage", reservation, data=data)
        return data

    def finish_segment(self, file_name):
        # Keep the staged copy and charge through the isolated acceptance run.
        # Physical reclamation requires the separate reference and GC gates.
        pass


def charges(budget):
    classes = budget.require("observe")["classes"]
    return tuple(classes[kind]["charged_bytes"] for kind in (REPLICA, RECOVERY))


def interrupt(replica, number, fault):
    try:
        replica.transfer(number, fault)
    except InterruptedError:
        return
    raise AssertionError(f"fault was not reached: {fault}")


def exercise(db, root, executable):
    for name in ("source", "destination"):
        (root / name).mkdir()
    payloads = (bytes(range(21)), bytes(range(100, 123)))
    lengths = tuple(map(len, payloads))
    expected = tuple(sha256(data).digest() for data in payloads)
    digest = sha256(b"".join(payloads)).digest()
    for index, data in enumerate(payloads):
        save_exclusive(root / "source" / f"segment-{index:02d}", data, durable=True)

    probe = Probe(db, "replica-pressure")
    drive = Drive(root)
    budget_directory = root / "budget"
    with bridge(executable, budget_directory) as budget:
        replica = BudgetedReplica(probe, root, drive, expected, lengths, budget)
        budget.require("reserve", "replica-hold", kind=REPLICA, size=50)
        budget.require("reserve", "rescue", tenant="rescue", kind=RECOVERY, size=20)
        try:
            replica.transfer(0)
        except S3Error as error:
            assert (error.status, error.code) == (503, "SlowDown")
        else:
            raise AssertionError("the replica mounted the source without capacity")
        assert not drive.history and not list((root / "destination").iterdir())
        assert db[probe.key("segment", 0)] is None and db[probe.key("replica")] is None
        assert charges(budget) == (50, 20)

        budget.require("cancel", "replica-hold")
        interrupt(replica, 0, "before-metadata")
        assert db[probe.key("segment", 0)] is None and not replica.publish(digest)
        assert charges(budget) == (21, 20) and drive.history == ["source", "destination"]
        assert (root / "destination" / "segment-00").read_bytes() == payloads[0]

    with bridge(executable, budget_directory, reopen=True) as budget:
        replica = BudgetedReplica(probe, root, drive, expected, lengths, budget)
        assert charges(budget) == (21, 20)
        blob = budget_directory / expected[0].hex()
        blob.write_bytes(b"x" * lengths[0])
        try:
            replica.transfer(0)
        except RuntimeError as error:
            assert str(error) == "retained staging receipt does not match its bytes"
        else:
            raise AssertionError("damaged stage entered the replica checkpoint")
        assert len(drive.history) == 2 and db[probe.key("segment", 0)] is None
        assert charges(budget) == (21, 20)
        blob.write_bytes(payloads[0])
        replica.transfer(0)
        assert drive.history == ["source", "destination", "destination"]
        assert db[probe.key("segment", 0)] == expected[0] and charges(budget) == (21, 20)

        interrupt(replica, 1, "after-metadata")
        assert db[probe.key("segment", 1)] == expected[1]
        assert db[probe.key("replica")] is None and charges(budget) == (44, 20)
        assert drive.history[-2:] == ["source", "destination"]

    with bridge(executable, budget_directory, reopen=True) as budget:
        replica = BudgetedReplica(probe, root, drive, expected, lengths, budget)
        history_before = tuple(drive.history)
        assert charges(budget) == (44, 20)
        for number, data in enumerate(payloads):
            replica.transfer(number)
            assert (root / "source" / f"segment-{number:02d}").read_bytes() == data
            assert (budget_directory / expected[number].hex()).read_bytes() == data
        assert tuple(drive.history) == history_before and drive.mounted is None
        result = b"".join((root / "destination" / f"segment-{i:02d}").read_bytes() for i in range(len(payloads)))
        assert result == b"".join(payloads)
        assert replica.publish(digest) and db[probe.key("replica")] == sha256(result).digest()
        assert charges(budget) == (44, 20)

    return {"rejected_before_mount": True, "ledger_reopens": 2, "verified_segments": len(payloads),
            "retained_replica_charge": 44, "recovery_charge": 20, "sha256": digest.hex()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release_dir", type=Path)
    parser.add_argument("budget_bridge", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("the probe requires enabled assertions")
    fdb.api_version(740)
    with tempfile.TemporaryDirectory(prefix="cryo-replica-pressure-") as work:
        with local_cluster(args.release_dir.resolve()) as db:
            print(json.dumps(exercise(db, Path(work), args.budget_bridge.resolve()), sort_keys=True))


if __name__ == "__main__":
    main()
