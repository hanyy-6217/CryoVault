"""POC-1 subset: exclusive-access reservation lifecycle on an idle SCSI target."""

import argparse
import fcntl
import os
from pathlib import Path
import re
import secrets
import signal
import stat
import subprocess
import tempfile


def sg(node, *args):
    result = subprocess.run(
        ["sg_persist", *args, node], capture_output=True, text=True, timeout=10
    )
    if result.returncode:
        message = re.sub(r"0x[0-9a-fA-F]{8,}", "[redacted]", result.stdout + result.stderr)
        raise RuntimeError(message.strip() or f"sg_persist failed ({result.returncode})")
    return result.stdout


def registered(node):
    output = sg(node, "--in", "--readonly", "--read-keys")
    keys = {int(token, 16) for token in re.findall(r"^\s+0x([0-9a-fA-F]+)\s*$", output, re.M)}
    if not keys and "no registered reservation keys" not in output.lower():
        raise RuntimeError("unrecognized PR IN registration result")
    return keys


def holder(node):
    output = sg(node, "--in", "--readonly", "--read-reservation")
    key = re.search(r"\bKey=0x([0-9a-fA-F]+)\b", output)
    if key:
        return int(key[1], 16)
    if "no reservation held" in output.lower():
        return None
    raise RuntimeError("unrecognized PR IN reservation result")


def validate_node(node, expected_wwid):
    match = re.fullmatch(r"/dev/(sg[0-9]+)", node)
    if not match or not stat.S_ISCHR(Path(node).stat().st_mode):
        raise RuntimeError("expected a SCSI generic character device")
    device = Path("/sys/class/scsi_generic") / match[1] / "device"
    if (device / "wwid").read_text().strip() != expected_wwid:
        raise RuntimeError("device WWID does not match the explicitly selected target")
    if (device / "type").read_text().strip() not in ("1", "8"):
        raise RuntimeError("only tape drives and medium changers are supported")
    if not re.fullmatch(r"[a-zA-Z0-9.:-]+", expected_wwid):
        raise RuntimeError("unexpected WWID syntax")


def exercise(node, wwid):
    key = secrets.randbits(63) | (1 << 63)
    key_arg = f"{key:x}"
    lock_path = Path("/run/lock") / f"cryovault-poc1-{wwid}.lock"
    with lock_path.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if registered(node) or holder(node) is not None:
            raise RuntimeError("target already registered or reserved; left untouched")

        with tempfile.NamedTemporaryFile(
            mode="w", prefix="cryovault-poc1-", dir="/var/tmp", delete=False
        ) as receipt:
            receipt.write(f"node={node}\nwwid={wwid}\nregistration_key={key_arg}\n")
            receipt.flush()
            os.fsync(receipt.fileno())
            receipt_path = Path(receipt.name)
        try:
            sg(node, "--out", "--register", "--param-rk=0", f"--param-sark={key_arg}")
            if registered(node) != {key}:
                raise RuntimeError("registration readback differs from this operation")
            sg(node, "--out", "--reserve", f"--param-rk={key_arg}", "--prout-type=3")
            if holder(node) != key:
                raise RuntimeError("reservation readback differs from this operation")
            print(f"{node}: registration and Exclusive Access reservation verified")
        finally:
            # Resolve uncertain commands by reading state; only release this run's key.
            if holder(node) == key:
                sg(node, "--out", "--release", f"--param-rk={key_arg}", "--prout-type=3")
            if key in registered(node):
                sg(node, "--out", "--register", f"--param-rk={key_arg}", "--param-sark=0")
            remaining_keys, remaining_holder = registered(node), holder(node)
            if key in remaining_keys or remaining_holder == key:
                raise RuntimeError(f"operation may still own the target; see {receipt_path}")
            receipt_path.unlink()
            if remaining_keys or remaining_holder is not None:
                raise RuntimeError("another registration appeared; it was left untouched")
        print(f"{node}: release and unregister verified")


def interrupt(_signum, _frame):
    raise KeyboardInterrupt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("node", help="explicit idle /dev/sgN on the authorized host")
    parser.add_argument("wwid", help="expected device WWID from preflight")
    args = parser.parse_args()
    for sig in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, interrupt)
    validate_node(args.node, args.wwid)
    exercise(args.node, args.wwid)


if __name__ == "__main__":
    main()
