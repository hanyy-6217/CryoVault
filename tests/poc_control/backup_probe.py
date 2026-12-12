"""AT-029: restore a verified PostgreSQL base backup without rewinding FDB policy."""

import argparse
from pathlib import Path
import subprocess

import fdb

from tests.poc4.fdb_probe import commit, local_cluster
from tests.poc_control.activation_probe import Conflict, Effective, Ledger, Policy
from tests.poc_control.fixtures import Postgres, postgres

BACKUP = "/tmp/cryovault-policy-backup"
CORRUPT = "/tmp/cryovault-policy-corrupt"
RESTORE_PORT = "5434"


def tool(primary, *args, check=True):
    return subprocess.run(
        ["podman", "exec", "-u", "postgres", primary.name, *args],
        check=check, capture_output=True, text=True, timeout=40,
    )


def snapshot(pg):
    return pg.sql("""
        SELECT generation, operation, encode(body, 'hex'), 'outbox'
        FROM outbox JOIN policy USING (generation)
        UNION ALL
        SELECT generation, '', '', 'desired' FROM desired
        ORDER BY 4, 1;
    """)


def exercise(primary, db):
    ledger = Ledger(primary)
    effective = Effective(db)
    before = Policy(1, "backup-policy", b"pre-backup desired configuration")
    current = Policy(2, "active-policy", b"post-backup active configuration")
    assert ledger.submit(before)
    checkpoint = snapshot(primary)
    assert checkpoint == ["1\t\t\tdesired", f"1\tbackup-policy\t{before.body.hex()}\toutbox"]
    primary.sql("CREATE ROLE backup_probe WITH REPLICATION LOGIN;")
    tool(primary, "pg_basebackup", "-D", BACKUP, "--format=plain", "--checkpoint=fast",
         "--wal-method=stream", "--manifest-checksums=SHA256",
         "-d", "host=127.0.0.1 port=5432 user=backup_probe")
    verified = tool(primary, "pg_verifybackup", BACKUP)
    print(verified.stdout.strip(), flush=True)
    # This is a private clone of the disposable backup. The original backup
    # and live primary data directory are never opened for modification here.
    tool(primary, "cp", "-a", BACKUP, CORRUPT)
    tool(primary, "sh", "-c", 'printf X | dd of="$1/PG_VERSION" bs=1 count=1 conv=notrunc status=none',
         "corrupt-copy", CORRUPT)
    corrupt = tool(primary, "pg_verifybackup", CORRUPT, check=False)
    assert corrupt.returncode != 0 and "PG_VERSION" in corrupt.stderr, corrupt.stderr

    assert ledger.submit(current)
    commit(effective.prepare_publish(current))
    present = snapshot(primary)
    assert present == ["2\t\t\tdesired", f"1\tbackup-policy\t{before.body.hex()}\toutbox",
                       f"2\tactive-policy\t{current.body.hex()}\toutbox"]

    tool(primary, "pg_ctl", "-D", BACKUP, "-l", "/tmp/cryovault-policy-restored.log",
         "-w", "-t", "20", "-o", f"-p {RESTORE_PORT} -h 127.0.0.1 -k /tmp -c default_transaction_read_only=on",
         "start")
    try:
        recovered = Postgres(primary.name, RESTORE_PORT, host="127.0.0.1")
        assert recovered.sql("SHOW transaction_read_only;") == ["on"]
        assert snapshot(recovered) == checkpoint
        try:
            recovered.sql("UPDATE desired SET generation = 999;")
        except subprocess.CalledProcessError as error:
            assert "25006" in error.stderr, error.stderr
        else:
            raise AssertionError("restored inspection accepted a default write")
        try:
            effective.prepare_publish(before)
        except Conflict:
            pass
        else:
            raise AssertionError("stale PostgreSQL outbox could be published over the active generation")
        assert effective.state() == (current.record(), None)
        assert snapshot(primary) == present
    finally:
        tool(primary, "pg_ctl", "-D", BACKUP, "-w", "-t", "20", "-m", "fast", "stop")
    print("AT-029 physical base backup: corrupted copy refused; restored ledger matched checkpoint; "
          "post-backup rows intact on source; stale outbox rejected by active FDB", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    fdb.api_version(740)
    with postgres() as primary, local_cluster(args.release.resolve()) as db:
        exercise(primary, db)


if __name__ == "__main__":
    main()
