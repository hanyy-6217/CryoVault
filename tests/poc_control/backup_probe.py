"""AT-029: restore a verified PostgreSQL base backup without rewinding FDB policy."""

import argparse
import json
from pathlib import Path
import subprocess

import fdb

from tests.poc4.fdb_probe import commit, local_cluster
from tests.poc_control.activation_probe import Conflict, Effective, Ledger, Policy
from tests.poc_control.fixtures import Postgres, postgres, wait_for

BACKUP = "/tmp/cryovault-policy-backup"
CORRUPT = "/tmp/cryovault-policy-corrupt"
RESTORED = "/tmp/cryovault-policy-restored"
RESTORE_PORT = "5434"


def tool(primary, *args, check=True):
    return subprocess.run(
        ["podman", "exec", "-u", "postgres", primary.name, *args],
        check=check, capture_output=True, text=True, timeout=40,
    )


def snapshot(pg):
    report, = pg.sql("""
        SELECT jsonb_build_object(
            'desired', (SELECT generation FROM desired),
            'outbox', (SELECT json_agg(json_build_array(generation, operation, encode(body, 'hex'))
                                       ORDER BY generation) FROM outbox JOIN policy USING (generation)),
            'audit', (SELECT json_agg(audit ORDER BY generation) FROM policy_audit AS audit)
        );
    """)
    return json.loads(report)


def exercise(primary, db):
    ledger = Ledger(primary)
    effective = Effective(db)
    before = Policy(1, "backup-policy", b"pre-backup desired configuration")
    current = Policy(2, "active-policy", b"post-backup active configuration")
    first_receipt = ledger.submit(before)
    assert first_receipt
    checkpoint = snapshot(primary)
    assert checkpoint == {"desired": 1, "outbox": [[1, before.operation, before.body.hex()]],
                          "audit": [first_receipt]}
    primary.sql("""
        CREATE ROLE backup_probe WITH REPLICATION LOGIN;
        CREATE ROLE restore_auditor WITH LOGIN;
        GRANT SELECT ON desired, policy, outbox, policy_audit TO restore_auditor;
    """)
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

    current_receipt = ledger.submit(current)
    assert current_receipt
    commit(effective.prepare_publish(current))
    present = snapshot(primary)
    assert present == {"desired": 2,
                       "outbox": [[1, before.operation, before.body.hex()], [2, current.operation, current.body.hex()]],
                       "audit": [first_receipt, current_receipt]}

    tool(primary, "cp", "-a", BACKUP, RESTORED)
    tool(primary, "touch", f"{RESTORED}/recovery.signal")
    hba = "/tmp/cryovault-restored-hba.conf"
    ident = "/tmp/cryovault-restored-ident.conf"
    for path, content in (
        (hba, "local postgres restore_auditor peer map=restore-audit\nlocal all all reject\n"),
        (ident, "restore-audit nobody restore_auditor\n"),
    ):
        tool(primary, "sh", "-c", 'printf "%s" "$2" > "$1"', "write-config", path, content)
    log = "/tmp/cryovault-policy-restored.log"
    options = (f"-p {RESTORE_PORT} -h '' -k /tmp -c hba_file={hba} -c ident_file={ident} "
               "-c restore_command=false -c recovery_target=immediate -c recovery_target_action=pause")
    started = tool(primary, "pg_ctl", "-D", RESTORED, "-l", log,
                   "-w", "-t", "20", "-o", options, "start", check=False)
    if started.returncode:
        raise AssertionError(tool(primary, "cat", log, check=False).stdout or started.stderr)
    try:
        recovered = Postgres(primary.name, RESTORE_PORT, host="/tmp", user="restore_auditor", os_user="nobody")
        wait_for(lambda: recovered.sql("SELECT pg_get_wal_replay_pause_state();") == ["paused"])
        assert recovered.sql("SELECT pg_is_in_recovery();") == ["t"]
        assert recovered.sql("SELECT current_user;") == ["restore_auditor"]
        assert recovered.sql("SHOW listen_addresses;") == [""]
        assert snapshot(recovered) == checkpoint
        unauthorized = (
            (Postgres(primary.name, RESTORE_PORT, host="/tmp", os_user="nobody"), "pg_hba.conf rejects connection"),
            (Postgres(primary.name, RESTORE_PORT, host="/tmp", user="restore_auditor", os_user="postgres"),
             "Peer authentication failed"),
        )
        for client, denial in unauthorized:
            try:
                client.sql("SELECT current_user;")
            except subprocess.CalledProcessError as error:
                assert denial in error.stderr, error.stderr
            else:
                raise AssertionError("restored instance accepted an unmatched peer identity")
        blocked = (
            ("UPDATE desired SET generation = 999;", "25006"),
            ("SET transaction_read_only = off;", "0A000"),
            ("SELECT submit_policy(2, 'forbidden', '\\x01', 'restore_auditor');", "42501"),
            ("SELECT pg_wal_replay_resume();", "42501"),
            ("SELECT pg_promote();", "42501"),
        )
        for statement, sqlstate in blocked:
            try:
                recovered.sql(statement)
            except subprocess.CalledProcessError as error:
                assert sqlstate in error.stderr, error.stderr
            else:
                raise AssertionError(f"restored inspection accepted {statement}")
        assert recovered.sql("SELECT pg_is_in_recovery(), pg_get_wal_replay_pause_state();") == ["t\tpaused"]
        try:
            effective.prepare_publish(before)
        except Conflict:
            pass
        else:
            raise AssertionError("stale PostgreSQL outbox could be published over the active generation")
        assert effective.state() == (current.record(), None)
        assert snapshot(primary) == present
        tool(primary, "pg_ctl", "-D", RESTORED, "-l", log, "-w", "-t", "20", "-m", "fast",
             "-o", options, "restart")
        wait_for(lambda: recovered.sql("SELECT pg_get_wal_replay_pause_state();") == ["paused"])
        assert recovered.sql("SELECT pg_is_in_recovery();") == ["t"]
        assert snapshot(recovered) == checkpoint
    finally:
        if tool(primary, "pg_ctl", "-D", RESTORED, "status", check=False).returncode == 0:
            tool(primary, "pg_ctl", "-D", RESTORED, "-w", "-t", "20", "-m", "fast", "stop")
    assert "backup successfully verified" in tool(primary, "pg_verifybackup", BACKUP).stdout
    print("AT-029 physical base backup: corrupted copy refused; paused recovery matched checkpoint; "
          "peer identity and restart stayed isolated; stale outbox rejected by active FDB", flush=True)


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
