"""Exercise native AT-030 resume before and after durable checkpoint publication."""

import argparse
import errno
import fcntl
import hashlib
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
    exercise_cycle = runner.exercise_cycle
    server_pid = None

    def capture_server(db, server, *args):
        nonlocal server_pid
        server_pid = server.pid
        return exercise_cycle(db, server, *args)

    def stop_at_second_checkpoint(path, content):
        if path.parent.name == "cycles" and path.name == "00000001.json":
            if phase == "after":
                write_json(path, content)
            os.write(ready, f"ready {server_pid}\n".encode())
            # Hold at a known checkpoint until the probe kills the runner.
            while True:
                signal.pause()
        write_json(path, content)

    runner.write_json = stop_at_second_checkpoint
    runner.exercise_cycle = capture_server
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


def reject_rehashed_manifest(report, release, env):
    checkpoint = report / "cycles" / "00000000.json"
    original_checkpoint = checkpoint.read_bytes()
    row = json.loads(original_checkpoint)
    lane = row["lanes"][0]
    archive = report / lane["archive"]
    manifest = archive.with_name(archive.name + ".manifest")
    original_manifest = manifest.read_bytes()
    changed = original_manifest.replace(b"AT030-MOCK", b"AT030-FAKE")
    assert len(changed) == len(original_manifest) and changed != original_manifest
    try:
        manifest.write_bytes(changed)
        lane["manifest_sha256"] = hashlib.sha256(changed).hexdigest()
        runner.write_json(checkpoint, row)
        try:
            summarize.summarize(report)
        except ValueError as error:
            assert "manifest placement" in str(error)
        else:
            raise AssertionError("summary accepted another volume with a matching file digest")
        resumed = subprocess.run(
            [sys.executable, "-u", "-m", "tests.poc_endurance.runner", str(release), str(report),
             "--resume", "--workers", "2", "--cycles", "4"],
            capture_output=True, text=True, timeout=20, env=env,
        )
        assert resumed.returncode != 0 and "manifest placement" in resumed.stderr, resumed.stderr
        assert len(list((report / "cycles").glob("*.json"))) == 3
    finally:
        manifest.write_bytes(original_manifest)
        checkpoint.write_bytes(original_checkpoint)


def exercise(release, work, phase):
    work.mkdir()
    report = work / "report"
    temporary = work / "runtime"
    temporary.mkdir()
    env = dict(os.environ, TMPDIR=str(temporary))
    read_fd, write_fd = os.pipe()
    child = None
    daemon_fd = None
    observed_daemon_exit = False
    try:
        with (work / "killed-run.log").open("w+") as logs:
            child = subprocess.Popen(
                [sys.executable, "-u", "-m", __spec__.name, str(release), str(report),
                 "--fault-child", phase, "--ready", str(write_fd)],
                start_new_session=True, pass_fds=(write_fd,), stdout=logs, stderr=subprocess.STDOUT, env=env,
            )
            os.close(write_fd)
            write_fd = None
            ready_message = os.read(read_fd, 64) if select.select([read_fd], [], [], 45)[0] else b""
            identity = ready_message.split()
            if len(identity) != 2 or identity[0] != b"ready" or not identity[1].isdigit():
                logs.seek(0)
                raise AssertionError(f"{phase} checkpoint was not reached: {logs.read()}")
            expect_locked(report)
            live = summarize.summarize(report, live_prefix=True)
            expected = 1 if phase == "before" else 2
            current, = live["sessions"]
            assert live["scope"] == "published live prefix" and live["verified_cycles"] == expected
            assert current["status"] == "running" and current["ended_utc"] is None
            assert current["verified_objects"] == expected * 2
            assert "retained" not in live and current["verified_cycle_artifacts"]["bytes"] > 0
            assert child.poll() is None
            daemon_pid = int(identity[1])
            assert os.getpgid(daemon_pid) == child.pid
            daemon_fd = os.pidfd_open(daemon_pid)
            assert not select.select([daemon_fd], [], [], 0)[0]
            # Signal only the runner. The actual FDB PID must exit on its
            # own before any cleanup signal is sent to the test group.
            child.kill()
            assert child.wait(timeout=10) == -signal.SIGKILL
            observed_daemon_exit = bool(select.select([daemon_fd], [], [], 10)[0])
            assert observed_daemon_exit, "private FDB survived its runner"
    finally:
        os.close(read_fd)
        if write_fd is not None:
            os.close(write_fd)
        if daemon_fd is not None:
            if not observed_daemon_exit:
                try:
                    signal.pidfd_send_signal(daemon_fd, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            os.close(daemon_fd)
        if child is not None and child.returncode is None:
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
    try:
        summarize.summarize(report, live_prefix=True)
    except ValueError as error:
        assert "active report owner" in str(error)
    else:
        raise AssertionError("published live statistics after owner loss")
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
    if phase == "before":
        reject_rehashed_manifest(report, release, env)
        windows = new["resource_windows"]
        assert (windows["first"]["first_cycle"], windows["last"]["first_cycle"]) == (1, 2)
        assert all(window["cycles"] == 1 for window in windows.values())
    return {"phase": phase, "durable_before_resume": durable, "last_verified_cycle_count": 3,
            "verified_objects": 6, "retained_attempt_bytes": retained["bytes"],
            "fdb_exited_after_killing_only_runner": observed_daemon_exit,
            "rehashed_wrong_volume_rejected": True if phase == "before" else None,
            "end_time_basis": old["end_time_basis"]}


def publication_error_child(release, report):
    sync_directory = runner.sync_directory

    def fail_after_replace(path):
        if path == report / "cycles" and (path / "00000001.json").is_file():
            raise OSError(errno.EIO, "injected second checkpoint directory sync error")
        sync_directory(path)

    runner.sync_directory = fail_after_replace
    sys.argv = [sys.argv[0], str(release), str(report), "--workers", "2", "--cycles", "2"]
    runner.main()


def publication_resume_child(release, report):
    sync_directory = runner.sync_directory
    reconcile = runner.reconcile_abandoned_session
    synchronized = set()

    def observe_sync(path):
        sync_directory(path)
        synchronized.add(path)

    def require_sync(root, verified_count):
        assert verified_count == 2
        assert {report / "cycles", report / "sessions"} <= synchronized
        reconcile(root, verified_count)

    runner.sync_directory = observe_sync
    runner.reconcile_abandoned_session = require_sync
    sys.argv = [sys.argv[0], str(release), str(report), "--resume", "--workers", "2", "--cycles", "3"]
    runner.main()


def exercise_publication_error(release, work):
    work.mkdir()
    report = work / "report"
    env = dict(os.environ, TMPDIR=str(work))
    failed = subprocess.run(
        [sys.executable, "-u", "-m", __spec__.name, str(release), str(report), "--publication-error-child"],
        capture_output=True, text=True, timeout=45, env=env,
    )
    assert failed.returncode != 0 and "injected second checkpoint directory sync error" in failed.stderr, failed.stderr
    second = report / "cycles" / "00000001.json"
    evidence = second.stat()
    original, = (report / "sessions").glob("session-*.json")
    unknown = runner.read_json(original)

    resumed = subprocess.run(
        [sys.executable, "-u", "-m", __spec__.name, str(release), str(report), "--publication-resume-child"],
        capture_output=True, text=True, timeout=60, env=env,
    )
    assert resumed.returncode == 0, resumed.stdout + resumed.stderr
    assert unknown["status"] == "running" and "completed_cycles" not in unknown
    assert os.path.samestat(evidence, second.stat())
    recovered = runner.read_json(original)
    assert recovered["status"] == "owner_lost" and recovered["completed_cycles"] == 2
    terminal = summarize.summarize(report)
    assert terminal["verified_cycles"] == 3
    assert [s["completed_cycles"] for s in terminal["sessions"]] == [2, 1]
    return {"phase": "directory-fsync-error-after-rename", "original_exit": failed.returncode,
            "retained_second_checkpoint_inode": True, "directory_sync_before_reconcile": True, "durable_before_resume": 2,
            "last_verified_cycle_count": 3}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    parser.add_argument("report", nargs="?", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--fault-child", choices=("before", "after"), help=argparse.SUPPRESS)
    parser.add_argument("--ready", type=int, help=argparse.SUPPRESS)
    parser.add_argument("--publication-error-child", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--publication-resume-child", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    if args.publication_error_child:
        publication_error_child(args.release, args.report)
        return
    if args.publication_resume_child:
        publication_resume_child(args.release, args.report)
        return
    if args.fault_child:
        crash_point(args.release, args.report, args.fault_child, args.ready)
        return
    with tempfile.TemporaryDirectory(prefix="cryo-endurance-crash-") as temporary:
        work = Path(temporary)
        results = [exercise_publication_error(args.release, work / "publication-error")]
        results.extend(exercise(args.release, work / phase, phase) for phase in ("before", "after"))
        print(json.dumps(results, sort_keys=True))


if __name__ == "__main__":
    main()
