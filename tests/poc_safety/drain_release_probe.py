"""Verify an operator drain survives a private development release rollback."""

import argparse
import json
from pathlib import Path
import subprocess
import sys
import tempfile

from tests.poc_control.fixtures import etcd
from tests.poc_safety.drain_cli_probe import RECEIPTS, STATE, exercise, invoke
from tests.poc_safety.stop_mirror_probe import read


def verify_rollback(tool, older, newer, etcd_binary, root):
    def release(*args):
        return subprocess.check_output([sys.executable, str(tool), *map(str, args)],
                                       text=True, timeout=40).strip()

    release("init", root)
    old_id, new_id = release("stage", root, older), release("stage", root, newer)
    assert old_id != new_id
    release("activate", root, old_id, "--expect-current", "none")
    release("activate", root, new_id, "--expect-current", old_id)
    cli = root / "current/bin/cryovaultctl"
    with etcd(etcd_binary) as service:
        exercise(cli, service)
        state = read(service, STATE)
        receipt_key = RECEIPTS + b"maintenance-42"
        receipt = read(service, receipt_key)
        release("activate", root, old_id, "--expect-current", new_id)
        assert json.loads(release("status", root))["selected_release_id"] == old_id
        assert cli.read_bytes() == (older / "bin/cryovaultctl").read_bytes()
        report = invoke(cli, service, "safety", "status")
        assert report.returncode == 0, report.stderr
        assert json.loads(report.stdout)["state"] == json.loads(state[0])
        assert read(service, STATE) == state and read(service, receipt_key) == receipt
    print(f"C07 release rollback: restored {old_id} from {new_id}; "
          "the original Stop Epoch, DRAIN_SCHEDULING state and receipt stayed unchanged", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release_tool", type=Path)
    parser.add_argument("older_bundle", type=Path)
    parser.add_argument("newer_bundle", type=Path)
    parser.add_argument("etcd", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    with tempfile.TemporaryDirectory(prefix="cv-drain-rollback-") as work:
        verify_rollback(args.release_tool.resolve(), args.older_bundle.resolve(), args.newer_bundle.resolve(),
                        args.etcd.resolve(), Path(work) / "installed")


if __name__ == "__main__":
    main()
