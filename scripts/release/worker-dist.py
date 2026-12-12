#!/usr/bin/env python3
"""Build, check and stage the Linux development-only read-only worker bundle."""

import argparse
import contextlib
import ctypes
import errno
import fcntl
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import secrets
import shutil
import stat
import subprocess
import sys
import tempfile
import time


BINARIES = ("cryovaultctl", "cryo-tape-worker", "cryo-changer-worker")
ROOT_MARKER = "cryovault-development-worker-install-v1\n"
DIGEST = re.compile(r"[0-9a-f]{64}")
COMMIT = re.compile(r"[0-9a-f]{40}")
AT_FDCWD = -100
RENAME_NOREPLACE = 1


def require(condition, message):
    if not condition:
        raise ValueError(message)


def output(args, **kwargs):
    return subprocess.check_output(args, text=True, **kwargs).strip()


def hash_file(path):
    digest = hashlib.sha256()
    with path.open("rb") as reader:
        for data in iter(lambda: reader.read(1024 * 1024), b""):
            digest.update(data)
    return digest.hexdigest()


def sync_path(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def sync_bundle(bundle):
    for binary in BINARIES:
        sync_path(bundle / "bin" / binary)
    sync_path(bundle / "manifest.json")
    sync_path(bundle / "bin")
    sync_path(bundle)


def rename_new(source, destination):
    libc = ctypes.CDLL(None, use_errno=True)
    try:
        rename = libc.renameat2
    except AttributeError:
        raise OSError(errno.ENOSYS, "atomic bundle publication requires renameat2") from None
    rename.argtypes = (ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint)
    rename.restype = ctypes.c_int
    if rename(AT_FDCWD, os.fsencode(source), AT_FDCWD, os.fsencode(destination), RENAME_NOREPLACE):
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error), destination)


def publish_bundle(bundle, destination):
    sync_bundle(bundle)
    rename_new(bundle, destination)
    sync_path(destination.parent)
    sync_path(bundle.parent)


def load_manifest(bundle):
    require(bundle.is_dir() and not bundle.is_symlink(), f"expected a bundle directory: {bundle}")
    require({path.name for path in bundle.iterdir()} == {"manifest.json", "bin"},
            "bundle requires exactly manifest.json and bin/")
    manifest_path = bundle / "manifest.json"
    require(manifest_path.is_file() and not manifest_path.is_symlink() and manifest_path.stat().st_size <= 16384,
            "invalid manifest file")
    raw_manifest = manifest_path.read_bytes()
    manifest = json.loads(raw_manifest)
    require(isinstance(manifest, dict) and manifest.get("schema") == 1 and
            COMMIT.fullmatch(manifest.get("source_commit", "")), "invalid manifest metadata")
    require(manifest.get("linux_machine") == platform.machine(), "bundle architecture does not match this host")
    binary_dir = bundle / "bin"
    require(binary_dir.is_dir() and not binary_dir.is_symlink(), "invalid bin/ directory")
    require({path.name for path in binary_dir.iterdir()} == set(BINARIES), "unexpected bundle binaries")
    files = manifest.get("binaries")
    require(isinstance(files, dict) and set(files) == set(BINARIES), "invalid checksum manifest")
    for name in BINARIES:
        path = binary_dir / name
        require(path.is_file() and not path.is_symlink() and os.access(path, os.X_OK) and
                not stat.S_IMODE(path.stat().st_mode) & 0o7000, f"invalid binary: {name}")
        require(files[name] == hash_file(path), f"SHA-256 mismatch: {name}")
    return hashlib.sha256(raw_manifest).hexdigest()


def fixture(root, device_class, local_name, address, kind, wwid):
    device = root / "devices" / address
    device.mkdir(parents=True)
    for name, value in {"type": kind, "wwid": wwid, "vendor": "IBM", "model": "fixture", "rev": "DEV"}.items():
        (device / name).write_text(value + "\n")
    entry = root / "class" / device_class / local_name
    entry.mkdir(parents=True)
    (entry / "device").symlink_to(device)


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=6)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
            raise
    require(process.returncode == 0, f"worker exited with status {process.returncode}")


def smoke(bundle):
    with tempfile.TemporaryDirectory(prefix="cvw-", dir="/tmp") as name, contextlib.ExitStack() as workers:
        root = Path(name)
        sysfs = root / "sys"
        fixture(sysfs, "scsi_tape", "st2", "3:0:2:0", "1", "naa.staging-tape")
        fixture(sysfs, "scsi_tape", "st5", "4:0:2:0", "1", "naa.staging-tape")
        fixture(sysfs, "scsi_generic", "sg6", "3:0:2:1", "8", "naa.staging-changer")
        launched = []
        sockets = []
        for role in ("tape", "changer"):
            socket = root / f"{role}.sock"
            worker = subprocess.Popen([str(bundle / "bin" / f"cryo-{role}-worker"),
                                       "--socket", str(socket), "--sysfs", str(sysfs)])
            workers.callback(stop, worker)
            launched.append(worker)
            sockets.append(socket)

        deadline = time.monotonic() + 6
        while not all(socket.is_socket() for socket in sockets):
            require(all(worker.poll() is None for worker in launched), "worker exited during startup")
            require(time.monotonic() < deadline, "worker socket startup timed out")
            time.sleep(0.05)

        command = [str(bundle / "bin" / "cryovaultctl"), "inventory",
                   "--tape-socket", str(sockets[0]), "--changer-socket", str(sockets[1])]
        inventory = json.loads(output(command, timeout=7))
        observed = {key: [(device["wwid"], [path["kernel_name"] for path in device["paths"]])
                          for device in devices] for key, devices in inventory.items()}
        require(observed == {"tape_drives": [("naa.staging-tape", ["st2", "st5"])],
                             "changers": [("naa.staging-changer", ["sg6"])]}, "unexpected worker inventory")
        stop(launched[0])
        require(not sockets[0].exists() and sockets[1].is_socket(), "workers did not stop independently")
        missing = subprocess.run(command, check=False, capture_output=True, timeout=7)
        require(missing.returncode == 1 and not missing.stdout and b"tape worker" in missing.stderr,
                "missing Tape Worker did not fail closed")
        stop(launched[1])
        require(not sockets[1].exists(), "Changer Worker socket remained after graceful stop")


def preflight(bundle):
    release_id = load_manifest(bundle)
    smoke(bundle)
    return release_id


def dependencies(bundle):
    release_id = load_manifest(bundle)
    reader = shutil.which("readelf")
    require(reader is not None, "dependency reporting requires readelf")
    environment = dict(os.environ, LC_ALL="C")
    binaries = {}
    for name in BINARIES:
        headers = output([reader, "--wide", "--program-headers", "--dynamic", str(bundle / "bin" / name)],
                         env=environment, timeout=10)
        interpreter = re.search(r"\[Requesting program interpreter: ([^\]]+)\]", headers)
        libraries = re.findall(r"\(NEEDED\)\s+Shared library: \[([^\]]+)\]", headers)
        binaries[name] = {
            "interpreter": interpreter.group(1) if interpreter else None,
            "needed": sorted(set(libraries)),
        }
    return {"release_id": release_id, "binaries": binaries}


def compile_snapshot(source, build_dir, bundle, commit, epoch, builder):
    require(platform.system() == "Linux", "worker builds require Linux")
    environment = dict(os.environ, CC="cc", CXX="c++", LC_ALL="C", TZ="UTC", SOURCE_DATE_EPOCH=epoch,
                       GOENV="off", GOFLAGS="", GOTOOLCHAIN="local", GOWORK="off", CGO_ENABLED="0")
    required = ("go", "cc", "c++", "cmake", "ctest", "protoc", "pkg-config", "make")
    for command in required:
        require(shutil.which(command) is not None, f"missing build tool: {command}")
    binary_dir = bundle / "bin"
    binary_dir.mkdir(parents=True)
    go_cli = binary_dir / "cryovaultctl"
    subprocess.run(["go", "build", "-mod=readonly", "-trimpath", "-buildvcs=false",
                    "-o", str(go_cli), "./cmd/cryovaultctl"], env=environment, cwd=source, check=True)
    subprocess.run(["cmake", "-S", str(source / "worker"), "-B", str(build_dir),
                    "-G", "Unix Makefiles", "-DCMAKE_BUILD_TYPE=Release", "-DBUILD_TESTING=ON",
                    f"-DCRYOVAULT_GO_CTL={go_cli}",
                    f"-DCMAKE_CXX_FLAGS=-ffile-prefix-map={source.parent}=."],
                   env=environment, check=True)
    subprocess.run(["cmake", "--build", str(build_dir), "--parallel", "2"], env=environment, check=True)
    subprocess.run(["ctest", "--test-dir", str(build_dir), "--output-on-failure"], env=environment, check=True)
    for name in BINARIES[1:]:
        shutil.copy2(build_dir / name, binary_dir / name)
    manifest = {
        "schema": 1,
        "source_commit": commit,
        "source_date_epoch": int(epoch),
        "linux_machine": platform.machine(),
        "builder": builder,
        "toolchain": {
            "go": output(["go", "version"], env=environment),
            "cxx": output(["c++", "--version"], env=environment).splitlines()[0],
            "cmake": output(["cmake", "--version"], env=environment).splitlines()[0],
            "grpc++": output(["pkg-config", "--modversion", "grpc++"], env=environment),
            "protobuf": output(["protoc", "--version"], env=environment),
        },
        "binaries": {name: hash_file(binary_dir / name) for name in BINARIES},
    }
    (bundle / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    print(preflight(bundle), flush=True)


def ensure_new(path):
    require(not os.path.lexists(path), f"destination already exists: {path}")


def build_bundle(output_dir, ref, image):
    ensure_new(output_dir)
    repository = Path(__file__).resolve().parents[2]
    commit = output(["git", "rev-parse", "--verify", "--end-of-options", ref + "^{commit}"], cwd=repository)
    epoch = output(["git", "show", "-s", "--format=%ct", commit], cwd=repository)
    with tempfile.TemporaryDirectory(prefix=".cvw-build-", dir=output_dir.parent) as name:
        work = Path(name)
        source = work / "snapshot"
        source.mkdir()
        archive = work / "source.tar"
        with archive.open("wb") as stream:
            subprocess.run(["git", "archive", commit], cwd=repository, stdout=stream, check=True)
        subprocess.run(["tar", "-xf", str(archive), "-C", str(source)], check=True)
        bundle = work / "bundle"
        if image:
            builder = output(["podman", "image", "inspect", "--format", "{{.Id}}", image])
            go_root = output(["go", "env", "GOROOT"])
            mod_cache = output(["go", "env", "GOMODCACHE"])
            shutil.copyfile(Path(__file__), work / "worker-dist.py")
            subprocess.run(["podman", "run", "--rm", "--pull=never", "--network=none",
                            "-v", f"{work}:/cv-build:rw", "-v", f"{go_root}:/opt/cv-go:ro",
                            "-v", f"{mod_cache}:/cv-mod:ro",
                            "--env", "PATH=/opt/cv-go/bin:/usr/bin:/bin", "--env", "GOMODCACHE=/cv-mod",
                            "--env", "GOCACHE=/cv-build/gocache", "--env", "GOPROXY=off",
                            builder, "python3", "/cv-build/worker-dist.py", "_compile",
                            "/cv-build/snapshot", "/cv-build/cmake", "/cv-build/bundle", commit, epoch, builder],
                           check=True)
        else:
            compile_snapshot(source, work / "cmake", bundle, commit, epoch, "native-linux")
        publish_bundle(bundle, output_dir)


def initialize(root):
    root.mkdir(mode=0o700)
    (root / "releases").mkdir(mode=0o700)
    (root / ".cryovault-dev-install").write_text(ROOT_MARKER)
    sync_path(root / ".cryovault-dev-install")
    sync_path(root)
    sync_path(root.parent)


@contextlib.contextmanager
def lock_root(root, mode=fcntl.LOCK_EX):
    info = root.lstat()
    require(stat.S_ISDIR(info.st_mode) and not info.st_mode & 0o077 and info.st_uid == os.geteuid(),
            "expected a current-user-owned private install root")
    marker = root / ".cryovault-dev-install"
    require(marker.is_file() and not marker.is_symlink() and marker.read_text() == ROOT_MARKER,
            "expected a root created by worker-dist.py init")
    releases = root / "releases"
    release_info = releases.lstat()
    require(stat.S_ISDIR(release_info.st_mode) and not release_info.st_mode & 0o077 and
            release_info.st_uid == os.geteuid(), "invalid releases directory")
    fd = os.open(root, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, mode)
        yield releases
    finally:
        os.close(fd)


def stage(root, bundle):
    release_id = load_manifest(bundle)
    with lock_root(root) as releases:
        destination = releases / release_id
        if os.path.lexists(destination):
            require(load_manifest(destination) == release_id, "existing release contents disagree with its ID")
            # A prior stage may have died after the rename and before this sync.
            sync_path(releases)
            return release_id
        with tempfile.TemporaryDirectory(prefix=".stage-", dir=releases) as name:
            candidate = Path(name) / "bundle"
            shutil.copytree(bundle, candidate, symlinks=True)
            require(preflight(candidate) == release_id, "copied bundle differs from preflight ID")
            sync_bundle(candidate)
            ensure_new(destination)
            os.rename(candidate, destination)
            sync_path(releases)
        return release_id


def current_pointer(root):
    current = root / "current"
    if not os.path.lexists(current):
        return ""
    require(current.is_symlink(), "refusing a non-symlink current path")
    pointer = os.readlink(current)
    require(pointer.startswith("releases/") and DIGEST.fullmatch(pointer.removeprefix("releases/")),
            "refusing a current pointer outside managed releases")
    return pointer


def status(root):
    with lock_root(root, fcntl.LOCK_SH):
        pointer = current_pointer(root)
        if not pointer:
            return {"selected_release_id": None}
        release_id = pointer.removeprefix("releases/")
        require(load_manifest(root / pointer) == release_id, "selected release contents disagree with its ID")
        return {"selected_release_id": release_id}


def activate(root, release_id, expect_current=None):
    require(DIGEST.fullmatch(release_id), "release ID must be a lowercase SHA-256 digest")
    require(expect_current is None or expect_current == "none" or DIGEST.fullmatch(expect_current),
            "--expect-current must be a lowercase SHA-256 digest or none")
    with lock_root(root) as releases:
        current = root / "current"
        previous = current_pointer(root)
        selected = previous.removeprefix("releases/") or "none"
        require(expect_current is None or expect_current == selected,
                f"current release changed: expected {expect_current}, found {selected}")
        destination = releases / release_id
        require(load_manifest(destination) == release_id, "requested release contents disagree with its ID")
        if selected == release_id:
            # The selected link may have been published by an interrupted activation.
            sync_path(root)
            return previous
        smoke(destination)
        temporary = root / (".current-" + secrets.token_hex(8))
        temporary.symlink_to(f"releases/{release_id}")
        try:
            os.replace(temporary, current)
            sync_path(root)
        finally:
            if temporary.is_symlink():
                temporary.unlink()
        return previous


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    build = commands.add_parser("build", help="build a clean git revision into a new directory")
    build.add_argument("bundle", type=Path)
    build.add_argument("--ref", default="HEAD")
    build.add_argument("--image", help="preinstalled Linux build image; runs offline with Podman")
    check = commands.add_parser("preflight", help="verify checksums and run the private mock-sysfs smoke")
    check.add_argument("bundle", type=Path)
    inspect = commands.add_parser("dependencies", help="verify checksums and report direct ELF dependencies")
    inspect.add_argument("bundle", type=Path)
    init = commands.add_parser("init", help="create a new private development installation")
    init.add_argument("root", type=Path)
    install = commands.add_parser("stage", help="verify and install a version without changing current")
    install.add_argument("root", type=Path)
    install.add_argument("bundle", type=Path)
    state = commands.add_parser("status", help="verify and report the currently selected local bundle")
    state.add_argument("root", type=Path)
    switch = commands.add_parser("activate", help="verify and atomically select an already staged version")
    switch.add_argument("root", type=Path)
    switch.add_argument("release_id")
    switch.add_argument("--expect-current", help="only switch from this release ID, or none")
    compile_command = commands.add_parser("_compile", help=argparse.SUPPRESS)
    for arg in ("source", "build_dir", "bundle"):
        compile_command.add_argument(arg, type=Path)
    for arg in ("commit", "epoch", "builder"):
        compile_command.add_argument(arg)

    args = parser.parse_args()
    if getattr(args, "root", None) is not None:
        args.root = Path(os.path.abspath(args.root))
    if getattr(args, "bundle", None) is not None:
        args.bundle = Path(os.path.abspath(args.bundle))
    if args.command == "build":
        build_bundle(args.bundle, args.ref, args.image)
    elif args.command == "preflight":
        print(preflight(args.bundle))
    elif args.command == "dependencies":
        print(json.dumps(dependencies(args.bundle), sort_keys=True))
    elif args.command == "init":
        initialize(args.root)
    elif args.command == "stage":
        print(stage(args.root, args.bundle))
    elif args.command == "status":
        print(json.dumps(status(args.root)))
    elif args.command == "activate":
        previous = activate(args.root, args.release_id, args.expect_current)
        print(previous or "none")
    else:
        compile_snapshot(args.source, args.build_dir, args.bundle, args.commit, args.epoch, args.builder)


if __name__ == "__main__":
    try:
        os.umask(0o077)
        main()
    except (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError) as exc:
        print(f"worker-dist: {exc}", file=sys.stderr)
        sys.exit(1)
