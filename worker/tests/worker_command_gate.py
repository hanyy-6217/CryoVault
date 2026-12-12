from contextlib import contextmanager
from pathlib import Path
import subprocess
import sys
import tempfile


@contextmanager
def worker(binary, flags):
    process = subprocess.Popen([binary, *flags])
    try:
        yield
    finally:
        if process.poll() is None:
            process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
            raise
        assert process.returncode == 0


def main(tape, changer, client):
    with tempfile.TemporaryDirectory(prefix="cryo-gate-") as tmp:
        for role, binary in (("tape", tape), ("changer", changer)):
            socket = str(Path(tmp) / f"{role}.sock")
            arguments = ["--socket", socket, "--sysfs", tmp]
            with worker(binary, arguments):
                previous = subprocess.check_output([client, socket, role, "default"], text=True, timeout=7).strip()
            simulator = ["--simulator", "--node", "node94", "--worker", role,
                         "--incarnation", "test-incarnation", "--epoch", "9"]
            with worker(binary, [*arguments, *simulator]):
                current = subprocess.check_output([client, socket, role, "simulator", previous],
                                                  text=True, timeout=10).strip()
                assert current != previous


if __name__ == "__main__":
    main(*sys.argv[1:])
