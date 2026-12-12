from contextlib import ExitStack
import errno
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time


def fixture(root, device_class, local_name, scsi, kind, wwid):
    device = root / "devices" / scsi
    device.mkdir(parents=True)
    for name, content in {
        "type": kind, "wwid": wwid, "vendor": "IBM  ", "model": "test", "rev": "TEST"
    }.items():
        (device / name).write_text(content + "\n")
    entry = root / "class" / device_class / local_name
    entry.mkdir(parents=True)
    (entry / "device").symlink_to(device)
    return device


def vpd80(device, kind, serial):
    (device / "vpd_pg80").write_bytes(bytes([kind, 0x80]) + len(serial).to_bytes(2, "big") + serial)


def serial_groups(root, inventory_command):
    def tape_path(index, wwid):
        return fixture(root, "scsi_tape", f"st{index}", f"3:0:{index}:0", "1", wwid)

    identical = tape_path(10, "naa.tape")
    (identical / "serial").write_text("  TAPE 100\n")
    incomplete = tape_path(11, "naa.incomplete")
    vpd80(incomplete, 0x01, b"PARTIAL")
    tape_path(12, "naa.incomplete")
    conflicting = tape_path(13, "naa.conflicting")
    vpd80(conflicting, 0x01, b"CONFLICT A")
    (conflicting / "serial").write_text("CONFLICT B")
    for index, serial in ((14, b"MULTIPATH A"), (15, b"MULTIPATH B")):
        vpd80(tape_path(index, "naa.path-conflict"), 0x01, serial)
    malformed = tape_path(16, "naa.malformed")
    vpd80(malformed, 0x08, b"CHANGER PAGE ON TAPE")
    unavailable = tape_path(17, "naa.unavailable")
    vpd80(unavailable, 0x01, b"SOME EVIDENCE")
    (unavailable / "serial").mkdir()
    tape_path(18, "naa.missing")
    truncated = tape_path(19, "naa.truncated")
    (truncated / "vpd_pg80").write_bytes(b"\x01\x80\x00\x03x")
    oversized = tape_path(20, "naa.oversized")
    (oversized / "serial").write_bytes(b"X" * (4 + 0x10000))
    vpd80(tape_path(21, "naa.nonprintable"), 0x01, b"BAD\x00SERIAL")
    vpd80(tape_path(22, "naa.long-valid"), 0x01, b"L" * 258)

    data = json.loads(subprocess.check_output(inventory_command, timeout=6))
    drives = {drive["wwid"]: drive for drive in data["tape_drives"]}
    expected = {
        "naa.tape": ("reported", "TAPE 100", ["reported", "reported"]),
        "naa.incomplete": ("incomplete", "PARTIAL", ["reported", "missing"]),
        "naa.conflicting": ("conflicting", None, ["conflicting"]),
        "naa.path-conflict": ("conflicting", None, ["reported", "reported"]),
        "naa.malformed": ("malformed", None, ["malformed"]),
        "naa.unavailable": ("incomplete", "SOME EVIDENCE", ["unavailable"]),
        "naa.missing": ("missing", None, ["missing"]),
        "naa.truncated": ("malformed", None, ["malformed"]),
        "naa.oversized": ("malformed", None, ["malformed"]),
        "naa.nonprintable": ("malformed", None, ["malformed"]),
        "naa.long-valid": ("reported", "L" * 258, ["reported"]),
    }
    actual = {
        key: (drive["serial_status"], drive.get("unit_serial"), [path["serial_status"] for path in drive["paths"]])
        for key, drive in drives.items()
    }
    assert actual == expected, actual
    for key, (status, _, _) in expected.items():
        want = "conflicting" if status in ("malformed", "conflicting") else "reported"
        assert drives[key]["identity_status"] == want, drives[key]
    changer, = data["changers"]
    assert changer["serial_status"] == "reported" and changer["unit_serial"] == "CHANGER 900", changer


def reject_rebinding(root, device, inventory_command):
    alias = root / "class" / "scsi_tape" / "st2" / "device"
    replacement = device.with_name("3:0:9:0")
    for replace_directory in (False, True):
        shutil.copytree(device, replacement)
        (replacement / "wwid").write_text("naa.replacement\n")
        vendor = device / "vendor"
        original = vendor.read_bytes()
        vendor.unlink()
        os.mkfifo(vendor)
        process = subprocess.Popen(inventory_command, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        try:
            deadline = time.monotonic() + 2
            while True:
                try:
                    writer = os.open(vendor, os.O_WRONLY | os.O_NONBLOCK)
                    break
                except OSError as error:
                    if error.errno != errno.ENXIO or process.poll() is not None or time.monotonic() >= deadline:
                        raise
                    time.sleep(0.01)
            old = device.with_suffix(".old")
            with os.fdopen(writer, "wb") as output:
                if replace_directory:
                    device.rename(old)
                    replacement.rename(device)
                else:
                    pending_alias = alias.with_suffix(".new")
                    pending_alias.symlink_to(replacement)
                    pending_alias.replace(alias)
                output.write(original)
            stdout, stderr = process.communicate(timeout=5)
            assert process.returncode == 1 and not stdout, (process.returncode, stdout, stderr)
            assert b"SCSI device binding changed for st2" in stderr, stderr
            stable = json.loads(subprocess.check_output(inventory_command, timeout=5))
            assert [drive["wwid"] for drive in stable["tape_drives"]] == ["naa.replacement"], stable
            if replace_directory:
                device.rename(replacement)
                old.rename(device)
            else:
                alias.unlink()
                alias.symlink_to(device)
        finally:
            if process.poll() is None:
                process.kill()
                process.communicate(timeout=5)
        vendor.unlink()
        vendor.write_bytes(original)
        shutil.rmtree(replacement)


def stop(worker):
    if worker.poll() is None:
        worker.terminate()
        try:
            worker.wait(timeout=5)
        except subprocess.TimeoutExpired:
            worker.kill()
            worker.wait(timeout=5)
            raise
    assert worker.returncode == 0


def main(tape, changer, client, go_cli=None):
    with tempfile.TemporaryDirectory(prefix="cryo-workers-") as tmp, ExitStack() as workers:
        root = Path(tmp)
        tape_device = fixture(root, "scsi_tape", "st2", "3:0:2:0", "1", "naa.tape")
        vpd80(tape_device, 0x01, b" TAPE 100 ")
        fixture(root, "scsi_tape", "nst2", "3:0:3:0", "1", "naa.tape-alias")
        changer_device = fixture(root, "scsi_generic", "sg6", "3:0:2:1", "8", "naa.changer")
        vpd80(changer_device, 0x08, b" CHANGER 900 ")
        fixture(root, "scsi_generic", "sg7", "3:0:7:0", "0", "naa.disk")
        tape_socket = str(root / "tape.sock")
        changer_socket = str(root / "changer.sock")
        tape_process = subprocess.Popen([tape, "--socket", tape_socket, "--sysfs", tmp])
        workers.callback(stop, tape_process)
        changer_process = subprocess.Popen([changer, "--socket", changer_socket, "--sysfs", tmp])
        workers.callback(stop, changer_process)

        subprocess.run([client, tape_socket, "tape", "naa.tape"], check=True, timeout=6)
        subprocess.run([client, changer_socket, "changer", "naa.changer"], check=True, timeout=6)
        if go_cli:
            inventory_command = [
                go_cli, "inventory", "--tape-socket", tape_socket, "--changer-socket", changer_socket
            ]
            data = json.loads(subprocess.check_output(inventory_command, timeout=6))
            assert [drive["wwid"] for drive in data["tape_drives"]] == ["naa.tape"]
            assert [device["wwid"] for device in data["changers"]] == ["naa.changer"]
            reject_rebinding(root, tape_device, inventory_command)
            serial_groups(root, inventory_command)

        stop(tape_process)
        assert not Path(tape_socket).exists()
        subprocess.run([client, changer_socket, "changer", "naa.changer"], check=True, timeout=6)
        if go_cli:
            missing_role = subprocess.run(inventory_command, capture_output=True, timeout=6)
            assert missing_role.returncode == 1 and b"tape worker" in missing_role.stderr
            assert not missing_role.stdout


if __name__ == "__main__":
    main(*sys.argv[1:])
