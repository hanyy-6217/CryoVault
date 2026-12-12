#!/usr/bin/env python3
"""Exercise staging, tamper refusal and rollback with two built bundles."""

import argparse
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


TOOL = Path(__file__).with_name("worker-dist.py")


def run(*args, fail=False):
    result = subprocess.run([sys.executable, str(TOOL), *(str(item) for item in args)],
                            text=True, capture_output=True, timeout=30)
    if (result.returncode != 0) != fail:
        raise RuntimeError(f"{args}: exit {result.returncode}: {result.stderr}")
    return result.stderr if fail else result.stdout.strip()


def exercise(bundle_a, bundle_b):
    with tempfile.TemporaryDirectory(prefix="cv-dist-test-") as name:
        work = Path(name)
        root = work / "dev"
        run("init", root)
        current = root / "current"
        release_a = run("preflight", bundle_a)
        release_b = run("preflight", bundle_b)
        assert release_a != release_b, "provide bundles from distinct source revisions"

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

        for bundle, expected in ((bundle_a, release_a), (bundle_b, release_b), (bundle_a, release_a)):
            assert run("stage", root, bundle) == expected
        assert not current.exists() and not current.is_symlink()

        current.write_text("preexisting file\n")
        assert "non-symlink" in run("activate", root, release_a, fail=True)
        assert current.read_text() == "preexisting file\n"
        current.unlink()
        current.symlink_to(unowned)
        assert "outside managed releases" in run("activate", root, release_a, fail=True)
        assert current.resolve() == unowned
        current.unlink()

        assert run("activate", root, release_a) == "none"
        assert current.resolve() == root / "releases" / release_a
        assert run("activate", root, release_b) == f"releases/{release_a}"
        assert current.resolve() == root / "releases" / release_b
        assert run("activate", root, release_a) == f"releases/{release_b}"
        assert current.resolve() == root / "releases" / release_a
        assert run("preflight", current.resolve()) == release_a
        with (root / "releases" / release_b / "bin" / "cryo-tape-worker").open("ab") as binary:
            binary.write(b"tampering")
        assert "SHA-256 mismatch" in run("activate", root, release_b, fail=True)
        assert current.resolve() == root / "releases" / release_a

    print("Worker development stage, checksum refusal, safe pointer update and rollback passed")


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
