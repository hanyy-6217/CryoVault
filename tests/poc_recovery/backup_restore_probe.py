"""Exercise native FDB file backup/restore on two disposable loopback clusters."""

import argparse
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
import re
import subprocess
import tempfile

import fdb

from tests.poc4.fdb_probe import local_cluster

VERSION = "7.4.8"
CLI_TIMEOUT = 120
SOURCE = {
    b"archive/attempt": b"committed-A",
    b"binary/\x00\xff": bytes(range(256)),
    b"namespace/active": b"version-1",
    b"namespace/removed-later": b"original",
    b"recovery/tombstone": b"",
    **{f"sample/{number:02}".encode(): bytes([number]) * 8192 for number in range(16)},
}


def run_cli(binary, *args):
    try:
        return subprocess.run(
            [str(binary), *args], check=True, capture_output=True, text=True,
            timeout=CLI_TIMEOUT,
        ).stdout
    except subprocess.CalledProcessError as error:
        output = (error.stdout + error.stderr)[-4096:]
        raise RuntimeError(f"{binary.name} exited {error.returncode}: {output}") from error
    except subprocess.TimeoutExpired as error:
        raise RuntimeError(f"{binary.name} exceeded {CLI_TIMEOUT}s") from error


def isolated_config(server):
    path = Path(server.args[server.args.index("-C") + 1])
    if not re.fullmatch(r"cryovault:poc4@127\.0\.0\.1:[0-9]+\n", path.read_text()):
        raise RuntimeError("unexpected test cluster configuration")
    return path


@contextmanager
def agent(binary, cluster, log):
    with log.open("w+") as stream:
        process = subprocess.Popen([str(binary), "-C", str(cluster)], stdout=stream, stderr=stream)
        try:
            yield
            if process.poll() is not None:
                stream.seek(0)
                raise RuntimeError(f"backup agent died: {stream.read()[-4096:]}")
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


def snapshot(db):
    tr = db.create_transaction()
    tr.options.set_timeout(4000)
    version = tr.get_read_version().wait()
    rows = list(tr.get_range(b"", b"\xff"))
    return version, {row.key: row.value for row in rows}


def set_source(db):
    tr = db.create_transaction()
    tr.options.set_timeout(4000)
    for key, value in SOURCE.items():
        tr[key] = value
    tr.commit().wait()


def write_after_backup(db):
    tr = db.create_transaction()
    tr.options.set_timeout(4000)
    tr[b"namespace/active"] = b"version-2"
    del tr[b"namespace/removed-later"]
    tr[b"namespace/new-after-backup"] = b"not in restored version"
    tr.commit().wait()
    return tr.get_committed_version()


def checkpoint_version(backup_cli, url, source_cluster):
    description = run_cli(backup_cli, "describe", "-d", url, "-C", str(source_cluster))
    restorable = re.search(r"^Restorable:[ \t]+true[ \t]*$", description, re.M)
    match = re.search(r"^MaxRestorableVersion:[ \t]+(\d+)(?:[ \t]+\([^\r\n]*\))?[ \t]*$", description, re.M)
    if not restorable or not match:
        raise RuntimeError(f"backup reports no numeric restore checkpoint: {description[-4096:]}")
    return int(match.group(1))


def keyspace_digest(entries):
    digest = sha256()
    for key, value in sorted(entries.items()):
        for part in (key, value):
            digest.update(len(part).to_bytes(8, "big"))
            digest.update(part)
    return digest.hexdigest()


def exercise(release, backup_cli, restore_cli, agent_binary, work):
    with (local_cluster(release, with_process=True, storage_engine="ssd") as (source, source_server),
          local_cluster(release, with_process=True, storage_engine="ssd") as (target, target_server)):
        source_cluster, target_cluster = isolated_config(source_server), isolated_config(target_server)
        if source_cluster == target_cluster or source_cluster.read_bytes() == target_cluster.read_bytes():
            raise RuntimeError("source and target test clusters must be independent")
        assert snapshot(source)[1] == snapshot(target)[1] == {}, "probe clusters must start empty"
        set_source(source)
        initial_version, initial = snapshot(source)
        assert initial == SOURCE

        root = work / "backup"
        root.mkdir()
        with (agent(agent_binary, source_cluster, work / "source-agent.log"),
              agent(agent_binary, target_cluster, work / "target-agent.log")):
            run_cli(backup_cli, "start", "-C", str(source_cluster), "-d", root.as_uri(), "-w")
            containers = [entry for entry in root.iterdir() if entry.is_dir() and not entry.is_symlink()]
            if len(containers) != 1:
                raise RuntimeError(f"expected a single generated backup container, found {containers}")
            url = containers[0].as_uri()
            version = checkpoint_version(backup_cli, url, source_cluster)
            assert version >= initial_version, "backup checkpoint predates the initial read version"
            assert snapshot(source)[1] == initial, "backup changed source user data"
            post_version = write_after_backup(source)
            assert post_version > version, "post-backup changes did not occur after the selected restore version"
            expected_new = {
                **SOURCE, b"namespace/active": b"version-2",
                b"namespace/new-after-backup": b"not in restored version",
            }
            del expected_new[b"namespace/removed-later"]
            assert snapshot(source)[1] == expected_new, "post-backup writes differ from the fixture"
            assert snapshot(target)[1] == {}, "target contains user data before restore"

            run_cli(restore_cli, "start", "--dest-cluster-file", str(target_cluster),
                    "-r", url, "-v", str(version), "--user-data", "-w")
            _, restored = snapshot(target)
            assert restored == initial, "restored user keyspace differs from the initial snapshot"
            assert snapshot(source)[1] == expected_new, "restore changed source user data"

        print(f"FDB {VERSION}: restored exactly {len(restored)} user keys at source version {version} "
              f"(initial read version {initial_version}, subsequent source commit {post_version})")
        print(f"Canonical keyspace SHA-256 {keyspace_digest(restored)}; "
              "source retained its post-checkpoint overwrite, deletion and insertion", flush=True)


def backup_tools(release, client_root):
    client = client_root / "usr"
    backup_cli, restore_cli = client / "bin/fdbbackup", client / "bin/fdbrestore"
    agent_binary = client / "lib/foundationdb/backup_agent/backup_agent"
    for binary in (release / "fdbserver.x86_64", release / "fdbcli.x86_64", backup_cli, restore_cli, agent_binary):
        if f"(v{VERSION})" not in run_cli(binary, "--version"):
            raise ValueError(f"{binary.name} must be from FoundationDB {VERSION}")
    return backup_cli, restore_cli, agent_binary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path, help="directory with verified fdbserver.x86_64 and fdbcli.x86_64")
    parser.add_argument("client_root", type=Path, help="extracted verified FDB 7.4.8 client package root (contains usr)")
    args = parser.parse_args()
    if not __debug__:
        parser.error("the probe requires enabled assertions")
    release = args.release.resolve()
    try:
        backup_cli, restore_cli, agent_binary = backup_tools(release, args.client_root.resolve())
    except ValueError as error:
        parser.error(str(error))
    fdb.api_version(740)
    with tempfile.TemporaryDirectory(prefix="cryo-fdb-backup-") as work:
        exercise(release, backup_cli, restore_cli, agent_binary, Path(work))


if __name__ == "__main__":
    main()
