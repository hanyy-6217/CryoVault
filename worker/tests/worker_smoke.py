from contextlib import ExitStack
import json
from pathlib import Path
import subprocess
import sys
import tempfile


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
        fixture(root, "scsi_tape", "st2", "3:0:2:0", "1", "naa.tape")
        fixture(root, "scsi_tape", "nst2", "3:0:3:0", "1", "naa.tape-alias")
        fixture(root, "scsi_generic", "sg6", "3:0:2:1", "8", "naa.changer")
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

        stop(tape_process)
        assert not Path(tape_socket).exists()
        subprocess.run([client, changer_socket, "changer", "naa.changer"], check=True, timeout=6)
        if go_cli:
            missing_role = subprocess.run(inventory_command, capture_output=True, timeout=6)
            assert missing_role.returncode == 1 and b"tape worker" in missing_role.stderr
            assert not missing_role.stdout


if __name__ == "__main__":
    main(*sys.argv[1:])
