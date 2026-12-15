#!/usr/bin/env python3
"""Exercise staging, tamper refusal, interrupted switching and rollback."""

import argparse
from contextlib import ExitStack, contextmanager
import json
import os
from pathlib import Path
import selectors
import shutil
import signal
import subprocess
import sys
import tempfile


TOOL = Path(__file__).with_name("worker-dist.py")

# These barriers wrap the real installer in subprocesses, without changing
# the installed tool or replacing its verification, lock or rename logic.
OPERATOR = """
import fcntl
import os
from pathlib import Path
import runpy
import sys

tool, root, release, step, *expectation = sys.argv[1:]
is_stage = step.startswith('stage-')
sync_required = step in ('stage-resync', 'activate-resync')
synced = False
if sync_required:
    sync_dir = Path(root) / 'releases' if is_stage else Path(root)
    sync = os.fsync

    def observe_sync(fd):
        global synced
        sync(fd)
        if os.path.samestat(os.fstat(fd), sync_dir.stat()):
            synced = True

    os.fsync = observe_sync
elif step == 'stage-after-rename':
    rename = os.rename

    def pause_stage(source, destination):
        rename(source, destination)
        if Path(destination).parent == Path(root) / 'releases':
            print(step, flush=True)
            if not sys.stdin.read(1):
                raise RuntimeError('stage barrier released without test coordination')

    os.rename = pause_stage
elif step in ('wait-lock', 'wait-status'):
    lock = fcntl.flock
    expected_lock = fcntl.LOCK_SH if step == 'wait-status' else fcntl.LOCK_EX
    def check_exclusion(fd, flags):
        if flags == expected_lock:
            try:
                lock(fd, flags | fcntl.LOCK_NB)
            except BlockingIOError:
                print('lock-blocked', flush=True)
            else:
                raise RuntimeError('installer lock was available while another operator held it')
        return lock(fd, flags)
    fcntl.flock = check_exclusion
else:
    replace = os.replace
    def pause_at_rename(source, destination):
        if Path(destination) != Path(root) / 'current':
            return replace(source, destination)
        if step == 'after-replace':
            replace(source, destination)
        print(step, flush=True)
        if not sys.stdin.read(1):
            raise RuntimeError('rename barrier released without test coordination')
        if step == 'before-replace':
            replace(source, destination)
    os.replace = pause_at_rename

if step == 'wait-status':
    sys.argv = [tool, 'status', root]
elif is_stage:
    sys.argv = [tool, 'stage', root, release]
else:
    sys.argv = [tool, 'activate', root, release, *expectation]
runpy.run_path(tool, run_name='__main__')
if sync_required and not synced:
    raise RuntimeError(f'retry skipped directory fsync: {sync_dir}')
"""


def run(*args, fail=False):
    result = subprocess.run([sys.executable, str(TOOL), *(str(item) for item in args)],
                            text=True, capture_output=True, timeout=30)
    if (result.returncode != 0) != fail:
        raise RuntimeError(f"{args}: exit {result.returncode}: {result.stderr}")
    return result.stderr if fail else result.stdout.strip()


@contextmanager
def operator(root, release, step, expect=None, *, selection=None):
    flags = ["--expect-current", expect] if expect is not None else []
    if selection is not None:
        flags.extend(("--expect-selection", selection))
    with subprocess.Popen([sys.executable, "-c", OPERATOR, str(TOOL), str(root), release, step, *flags],
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as child:
        try:
            yield child
        finally:
            if child.poll() is None:
                child.kill()
                child.communicate(timeout=10)


def expect_barrier(child, marker):
    with selectors.DefaultSelector() as selector:
        selector.register(child.stdout, selectors.EVENT_READ)
        assert selector.select(timeout=15), f"operator did not reach {marker}"
        line = child.stdout.readline().strip()
        if line != marker:
            diagnostic = child.stderr.read() if child.poll() is not None else line
            raise AssertionError(f"expected {marker}: {diagnostic}")


def verify_current(root, release):
    pointer = root / "current"
    assert os.readlink(pointer) == f"releases/{release}"
    assert run("preflight", pointer.resolve(strict=True)) == release


def exercise_interrupted_switch(root, release_a, release_b, step):
    visible = release_a if step == "before-replace" else release_b
    selected = release_b if step == "before-replace" else release_a
    with operator(root, release_b, step) as interrupted:
        expect_barrier(interrupted, step)
        pending = list(root.glob(".current-*"))
        if step == "before-replace":
            assert len(pending) == 1 and os.readlink(pending[0]) == f"releases/{release_b}"
        verify_current(root, visible)
        with operator(root, selected, "wait-lock") as waiting:
            expect_barrier(waiting, "lock-blocked")
            verify_current(root, visible)
            interrupted.kill()
            interrupted.communicate(timeout=10)
            assert interrupted.returncode == -signal.SIGKILL
            previous, stderr = waiting.communicate(timeout=15)
            assert waiting.returncode == 0 and previous.strip() == f"releases/{visible}", stderr
    verify_current(root, selected)
    if step == "before-replace":
        assert pending[0].is_symlink(), "expected private orphan from the killed pre-rename publisher"


def expect_synced_retry(root, target, step, expected, *, expect=None):
    with operator(root, str(target), step, expect=expect) as retry:
        result, diagnostic = retry.communicate(timeout=20)
        assert retry.returncode == 0 and result.strip() == expected, diagnostic


def exercise_interrupted_stage(root, bundle, release):
    with operator(root, str(bundle), "stage-after-rename") as interrupted:
        expect_barrier(interrupted, "stage-after-rename")
        staged = root / "releases" / release
        assert run("preflight", staged) == release
        before = staged.stat()
        interrupted.kill()
        interrupted.communicate(timeout=10)
        assert interrupted.returncode == -signal.SIGKILL
    expect_synced_retry(root, bundle, "stage-resync", release)
    assert os.path.samestat(before, staged.stat())


def exercise_interrupted_activation_retry(root, release_a, release_b):
    with operator(root, release_b, "after-replace", expect=release_a) as interrupted:
        expect_barrier(interrupted, "after-replace")
        interrupted.kill()
        interrupted.communicate(timeout=10)
        assert interrupted.returncode == -signal.SIGKILL
    assert json.loads(run("status", root)) == {"selected_release_id": release_b}
    before = (root / "current").lstat()
    expect_synced_retry(root, release_b, "activate-resync", f"releases/{release_b}", expect=release_b)
    assert os.path.samestat(before, (root / "current").lstat())
    verify_current(root, release_b)
    assert run("activate", root, release_a, "--expect-current", release_b) == f"releases/{release_b}"


def exercise_stale_activation(root, release_a, release_b):
    # The second operator observes A, then waits while the first selects B.
    # Its rollback is rejected after the lock becomes available.
    with operator(root, release_b, "before-replace", expect=release_a) as upgrade:
        expect_barrier(upgrade, "before-replace")
        with ExitStack() as waiting:
            stale = waiting.enter_context(operator(root, release_a, "wait-lock", expect=release_a))
            reader = waiting.enter_context(operator(root, release_a, "wait-status"))
            expect_barrier(stale, "lock-blocked")
            expect_barrier(reader, "lock-blocked")
            previous, diagnostic = upgrade.communicate(input="x", timeout=15)
            assert upgrade.returncode == 0 and previous.strip() == f"releases/{release_a}", diagnostic
            stdout, diagnostic = stale.communicate(timeout=15)
            assert stale.returncode == 1 and stdout == "" and "current release changed" in diagnostic
            snapshot, diagnostic = reader.communicate(timeout=15)
            assert reader.returncode == 0 and json.loads(snapshot) == {"selected_release_id": release_b}, diagnostic
    assert json.loads(run("status", root)) == {"selected_release_id": release_b}
    assert run("activate", root, release_a, "--expect-current", release_b) == f"releases/{release_b}"
    assert json.loads(run("status", root)) == {"selected_release_id": release_a}


def selection_status(root, release):
    state = json.loads(run("status", root, "--include-selection"))
    assert state["selected_release_id"] == release
    return state["selection_id"]


def exercise_selection(root, bundle_a, bundle_b, release_a, release_b, *, pin_legacy):
    run("init", root)
    run("stage", root, bundle_a)
    run("stage", root, bundle_b)
    assert selection_status(root, None) == "none"
    if pin_legacy:
        run("activate", root, release_a, "--expect-current", "none")
        assert selection_status(root, release_a) == "legacy"
        assert "only be pinned" in run("activate", root, release_b, "--expect-selection", "legacy",
                                          "--expect-current", release_a, fail=True)
        run("activate", root, release_a, "--expect-selection", "legacy", "--expect-current", release_a)
    else:
        run("activate", root, release_a, "--expect-selection", "none")
    first = selection_status(root, release_a)
    assert len(first) == 32
    current = root / "current"
    assert current.resolve() == root / "releases" / release_a
    run("activate", root, release_b, "--expect-selection", first)
    second = selection_status(root, release_b)
    run("activate", root, release_a, "--expect-selection", second)
    third = selection_status(root, release_a)
    assert len({first, second, third}) == 3
    assert "current selection changed" in run("activate", root, release_b, "--expect-selection", first,
                                              "--expect-current", release_a, fail=True)
    assert "requires --expect-selection" in run("activate", root, release_b, "--expect-current", release_a, fail=True)
    assert selection_status(root, release_a) == third
    if not pin_legacy:
        return

    marker = root / os.readlink(current)
    saved = os.readlink(marker)
    marker.unlink()
    marker.symlink_to(root)
    assert "outside managed releases" in run("status", root, "--include-selection", fail=True)
    marker.unlink()
    marker.symlink_to(saved)

    # Process loss on either side of current publication. The durable
    # selection link exists before the pointer can refer to it.
    with operator(root, release_b, "before-replace", selection=third) as interrupted:
        expect_barrier(interrupted, "before-replace")
        assert current.resolve(strict=True) == root / "releases" / release_a
        interrupted.kill()
        interrupted.communicate(timeout=10)
        assert interrupted.returncode == -signal.SIGKILL
    assert selection_status(root, release_a) == third

    with operator(root, release_b, "after-replace", selection=third) as interrupted:
        expect_barrier(interrupted, "after-replace")
        assert current.resolve(strict=True) == root / "releases" / release_b
        interrupted.kill()
        interrupted.communicate(timeout=10)
        assert interrupted.returncode == -signal.SIGKILL
    fourth = selection_status(root, release_b)
    assert fourth not in (first, second, third)
    before = current.lstat()
    assert "current selection changed" in run("activate", root, release_b, "--expect-selection", third, fail=True)
    with operator(root, release_b, "activate-resync", selection=fourth) as retry:
        output, diagnostic = retry.communicate(timeout=15)
        assert retry.returncode == 0 and output.strip() == f"releases/{release_b}", diagnostic
    assert os.path.samestat(before, current.lstat())
    assert selection_status(root, release_b) == fourth


def exercise(bundle_a, bundle_b):
    with tempfile.TemporaryDirectory(prefix="cv-dist-test-") as name:
        work = Path(name)
        root = work / "dev"
        run("init", root)
        current = root / "current"
        assert json.loads(run("status", root)) == {"selected_release_id": None}
        release_a = run("preflight", bundle_a)
        release_b = run("preflight", bundle_b)
        assert release_a != release_b, "provide bundles from distinct source revisions"
        assert run("preflight", bundle_a, "--expect-release", release_a) == release_a
        assert "does not match expected release ID" in run("preflight", bundle_b, "--expect-release", release_a, fail=True)
        assert "does not match expected release ID" in run("stage", root, bundle_b, "--expect-release", release_a, fail=True)
        assert not list((root / "releases").iterdir())

        broken = work / "broken"
        shutil.copytree(bundle_a, broken)
        with (broken / "bin" / "cryovaultctl").open("ab") as binary:
            binary.write(b"tampering")
        assert "SHA-256 mismatch" in run("stage", root, broken, fail=True)
        assert not list((root / "releases").iterdir())

        unowned = work / "unowned"
        unowned.mkdir(mode=0o700)
        assert "created by worker-dist.py init" in run("stage", unowned, bundle_a, fail=True)
        assert not list(unowned.iterdir())

        exercise_interrupted_stage(root, bundle_a, release_a)
        assert run("stage", root, bundle_b, "--expect-release", release_b) == release_b
        assert not current.exists() and not current.is_symlink()

        current.write_text("preexisting file\n")
        assert "non-symlink" in run("activate", root, release_a, fail=True)
        assert "non-symlink" in run("status", root, fail=True)
        assert current.read_text() == "preexisting file\n"
        current.unlink()
        current.symlink_to(unowned)
        assert "outside managed releases" in run("activate", root, release_a, fail=True)
        assert "outside managed releases" in run("status", root, fail=True)
        assert current.resolve() == unowned
        current.unlink()

        assert "current release changed" in run("activate", root, release_b, "--expect-current", release_a, fail=True)
        assert run("activate", root, release_a, "--expect-current", "none") == "none"
        assert current.resolve() == root / "releases" / release_a
        assert run("activate", root, release_b) == f"releases/{release_a}"
        assert current.resolve() == root / "releases" / release_b
        assert run("activate", root, release_a) == f"releases/{release_b}"
        assert current.resolve() == root / "releases" / release_a
        assert run("preflight", current.resolve()) == release_a

        exercise_interrupted_switch(root, release_a, release_b, "before-replace")
        assert run("activate", root, release_a) == f"releases/{release_b}"
        exercise_interrupted_switch(root, release_a, release_b, "after-replace")
        exercise_stale_activation(root, release_a, release_b)
        exercise_interrupted_activation_retry(root, release_a, release_b)

        exercise_selection(work / "pinned-legacy", bundle_a, bundle_b, release_a, release_b, pin_legacy=True)
        exercise_selection(work / "new-selection", bundle_a, bundle_b, release_a, release_b, pin_legacy=False)

        with (root / "releases" / release_b / "bin" / "cryo-tape-worker").open("ab") as binary:
            binary.write(b"tampering")
        assert "SHA-256 mismatch" in run("activate", root, release_b, fail=True)
        assert current.resolve() == root / "releases" / release_a
        current.unlink()
        current.symlink_to(f"releases/{release_b}")
        assert "SHA-256 mismatch" in run("status", root, fail=True)
        current.unlink()
        current.symlink_to(f"releases/{'0' * 64}")
        assert "expected a bundle directory" in run("status", root, fail=True)

    print("Worker development stage, checksum refusal, verified status, stale rollback refusal, pre/post-rename interruption and durable retry passed")
    print("Invocations fenced by selection ID rejected A→B→A replay, preserved current through interruption, and resynced without a new selection")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle_a", type=Path)
    parser.add_argument("bundle_b", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("the test requires enabled assertions")
    exercise(args.bundle_a, args.bundle_b)


if __name__ == "__main__":
    main()
