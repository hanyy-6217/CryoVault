"""Exercise native AT-030 resume before and after durable checkpoint publication."""

import argparse
import fcntl
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import tempfile

from tests.poc_endurance import runner, summarize


def crash_point(release, report, phase, ready):
    write_json = runner.write_json

    def stop_at_second_checkpoint(path, content):
        if path.parent.name == "cycles" and path.name == "00000001.json":
            if phase == "after":
                write_json(path, content)
            os.write(ready, b"ready\n")
            # Only the parent that created this private process group can
            # advance the fault fixture. It always kills the child group.
            while True:
                signal.pause()
        write_json(path, content)

    runner.write_json = stop_at_second_checkpoint
    sys.argv = [sys.argv[0], str(release), str(report), "--workers", "2", "--cycles", "2"]
    runner.main()


def expect_locked(report):
    descriptor = os.open(report, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return
        raise AssertionError("live runner did not hold the report lock")
    finally:
        os.close(descriptor)


def exercise(release, work, phase):
    work.mkdir()
    report = work / "report"
    temporary = work / "runtime"
    temporary.mkdir()
    env = dict(os.environ, TMPDIR=str(temporary))
    read_fd, write_fd = os.pipe()
    child = None
    try:
        with (work / "killed-run.log").open("w+") as logs:
            child = subprocess.Popen(
                [sys.executable, "-u", "-m", __spec__.name, str(release), str(report),
                 "--fault-child", phase, "--ready", str(write_fd)],
                start_new_session=True, pass_fds=(write_fd,), stdout=logs, stderr=subprocess.STDOUT, env=env,
            )
            os.close(write_fd)
            write_fd = None
            if not select.select([read_fd], [], [], 45)[0] or os.read(read_fd, 6) != b"ready\n":
                logs.seek(0)
                raise AssertionError(f"{phase} checkpoint was not reached: {logs.read()}")
            expect_locked(report)
            assert child.poll() is None
    finally:
        os.close(read_fd)
        if write_fd is not None:
            os.close(write_fd)
        if child is not None:
            # Kill only the disposable group created above, including its
            # private FDB daemon. No service is selected by name or by port.
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            child.wait(timeout=10)
    assert child.returncode == -signal.SIGKILL, child.returncode

    durable = 1 if phase == "before" else 2
    assert len(list((report / "cycles").glob("*.json"))) == durable
    pending, = (report / "sessions").glob("session-*.json")
    initial = runner.read_json(pending)
    assert initial["status"] == "running"
    abandoned, = (report / "attempts").glob("cycle-00000001-*")
    retained = runner.artifact_usage(abandoned)
    assert retained["bytes"] > 0
    try:
        summarize.summarize(report)
    except ValueError as error:
        assert "unfinished" in str(error)
    else:
        raise AssertionError("published statistics with an unfinished session")

    resumed = subprocess.run(
        [sys.executable, "-u", "-m", "tests.poc_endurance.runner", str(release), str(report),
         "--resume", "--workers", "2", "--cycles", "3"],
        capture_output=True, text=True, timeout=60, env=env,
    )
    assert resumed.returncode == 0, resumed.stdout + resumed.stderr
    recovered = runner.read_json(pending)
    assert recovered["first_cycle"] == initial["first_cycle"] == 0
    assert recovered["started_utc"] == initial["started_utc"]
    assert recovered["status"] == "owner_lost" and recovered["completed_cycles"] == durable
    assert recovered["end_time_basis"] == "observed_after_lock_reacquisition"
    assert runner.artifact_usage(abandoned) == retained
    assert len(list((report / "attempts").glob("cycle-00000001-*"))) == (2 if phase == "before" else 1)
    report_summary = summarize.summarize(report)
    assert report_summary["verified_cycles"] == 3
    old, new = report_summary["sessions"]
    assert (old["status"], old["completed_cycles"], new["first_cycle"], new["completed_cycles"]) == (
        "owner_lost", durable, durable, 3 - durable)
    assert old["verified_objects"] + new["verified_objects"] == 6
    return {"phase": phase, "durable_before_resume": durable, "last_verified_cycle_count": 3,
            "verified_objects": 6, "retained_attempt_bytes": retained["bytes"],
            "end_time_basis": old["end_time_basis"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    parser.add_argument("report", nargs="?", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--fault-child", choices=("before", "after"), help=argparse.SUPPRESS)
    parser.add_argument("--ready", type=int, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    if args.fault_child:
        crash_point(args.release, args.report, args.fault_child, args.ready)
        return
    with tempfile.TemporaryDirectory(prefix="cryo-endurance-crash-") as temporary:
        work = Path(temporary)
        print(json.dumps([exercise(args.release, work / phase, phase) for phase in ("before", "after")],
                         sort_keys=True))


if __name__ == "__main__":
    main()
