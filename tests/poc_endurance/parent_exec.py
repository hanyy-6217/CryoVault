"""Exec an unprivileged test binary that should die with its Linux owner."""

import ctypes
import os
import signal
import stat
import sys


PR_SET_PDEATHSIG = 1


def parent_bound_command(command):
    return [sys.executable, "-m", __name__, str(os.getpid()), *command]


def main():
    parent, *command = sys.argv[1:]
    expected_parent = int(parent)
    if expected_parent <= 1 or os.getppid() != expected_parent:
        raise SystemExit("test process owner already exited")
    executable = command[0]
    if (os.stat(executable).st_mode & (stat.S_ISUID | stat.S_ISGID) or
            "security.capability" in os.listxattr(executable)):
        raise SystemExit("parent-bound test executable must be unprivileged")

    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(PR_SET_PDEATHSIG, ctypes.c_ulong(signal.SIGKILL),
                  ctypes.c_ulong(0), ctypes.c_ulong(0), ctypes.c_ulong(0)) != 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))
    # A parent that exits before prctl was set cannot deliver this signal.
    if os.getppid() != expected_parent:
        raise SystemExit("test process owner exited during startup")
    os.execv(executable, command)


if __name__ == "__main__":
    main()
