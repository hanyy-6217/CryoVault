"""AT-029: archived WAL recovers a forward-only policy schema migration."""

import argparse
from pathlib import Path
import re
from subprocess import CalledProcessError

import fdb

from tests.poc4.fdb_probe import commit, local_cluster
from tests.poc_control.activation_probe import Effective, Ledger, Policy, expect_rejected
from tests.poc_control.backup_probe import snapshot, tool
from tests.poc_control.fixtures import Postgres, postgres, wait_for

ARCHIVE = "/tmp/cryo-pitr-archive"
BASE = "/tmp/cryo-pitr-base"
RESTORED = "/tmp/cryo-pitr-recovered"
MISSING = "/tmp/cryo-pitr-missing"
RECOVERY_PORT = "5434"
TARGET = "cryo_before_forward_only_upgrade"


def configure_recovery(primary, directory, restore):
    tool(primary, "cp", "-a", BASE, directory)
    tool(primary, "touch", f"{directory}/recovery.signal")
    lines = "\n".join((f"restore_command = '{restore}'", f"recovery_target_name = '{TARGET}'",
                       "recovery_target_action = 'pause'", "recovery_target_timeline = 'current'", ""))
    tool(primary, "sh", "-c", 'printf "%s" "$2" >> "$1/postgresql.auto.conf"', "restore-config", directory, lines)


def start(primary, directory, *, check=True):
    return tool(primary, "pg_ctl", "-D", directory, "-l", f"{directory}.log", "-w", "-t", "20", "-o",
                f"-p {RECOVERY_PORT} -h 127.0.0.1 -k /tmp -c archive_mode=off", "start", check=check)


def stop(primary, directory):
    if tool(primary, "pg_ctl", "-D", directory, "status", check=False).returncode == 0:
        tool(primary, "pg_ctl", "-D", directory, "-w", "-t", "20", "-m", "fast", "stop")


def catalogue(pg):
    return pg.sql("SELECT id, legacy, pg_typeof(legacy) FROM migration_fixture ORDER BY id;")


def exercise(primary, db):
    ledger, effective = Ledger(primary), Effective(db)
    before = Policy(1, "policy-base", b"initial policy")
    target = Policy(2, "policy-at-target", b"last legacy policy")
    active = Policy(3, "policy-activated-after-upgrade", b"new policy after migration")
    tool(primary, "install", "-d", "-m", "0700", ARCHIVE)
    primary.sql(f"ALTER SYSTEM SET archive_command TO 'cp %p {ARCHIVE}/%f && sync -f {ARCHIVE}/%f';")
    assert primary.sql("SELECT pg_reload_conf();") == ["t"]
    wait_for(lambda: primary.sql("SHOW archive_command;")[0].startswith("cp "))
    assert primary.sql("SHOW archive_mode;") == ["on"]
    primary.sql("""
        CREATE TABLE migration_fixture (id integer PRIMARY KEY, legacy text NOT NULL);
        INSERT INTO migration_fixture VALUES (1, '00017');
        CREATE ROLE pitr_probe WITH REPLICATION LOGIN;
    """)
    assert ledger.submit(before)
    tool(primary, "pg_basebackup", "-D", BASE, "--format=plain", "--checkpoint=fast", "--wal-method=stream",
         "--manifest-checksums=SHA256", "-d", "host=127.0.0.1 port=5432 user=pitr_probe")
    assert "backup successfully verified" in tool(primary, "pg_verifybackup", BASE).stdout
    # The target must require archived WAL beyond the embedded backup WAL.
    primary.sql("SELECT pg_switch_wal();")
    primary.sql("INSERT INTO migration_fixture VALUES (2, '00042');")
    assert ledger.submit(target)
    prior_rows, prior_policy = catalogue(primary), snapshot(primary)
    assert prior_rows == ["1\t00017\ttext", "2\t00042\ttext"]
    barrier, = primary.sql("SELECT pg_create_restore_point(:'name');", name=TARGET)
    assert re.fullmatch(r"[0-9A-F]+/[0-9A-F]+", barrier)
    wal, = primary.sql("SELECT pg_walfile_name(:'barrier'::pg_lsn);", barrier=barrier)
    assert re.fullmatch(r"[0-9A-F]{24}", wal)
    assert tool(primary, "test", "!", "-e", f"{BASE}/pg_wal/{wal}", check=False).returncode == 0

    primary.sql("""
        BEGIN;
        ALTER TABLE migration_fixture ALTER COLUMN legacy TYPE bigint USING legacy::bigint;
        DELETE FROM migration_fixture WHERE id = 2;
        COMMIT;
    """)
    assert ledger.submit(active)
    commit(effective.prepare_publish(active))
    advanced, = catalogue(primary)
    assert advanced == "1\t17\tbigint"
    live_policy = snapshot(primary)
    primary.sql("SELECT pg_switch_wal();")
    wait_for(lambda: primary.sql("SELECT COALESCE(last_archived_wal >= :'wal', FALSE) FROM pg_stat_archiver;",
                                 wal=wal) == ["t"])
    tool(primary, "test", "-s", f"{ARCHIVE}/{wal}")

    configure_recovery(primary, MISSING, "false")
    try:
        missing = start(primary, MISSING, check=False)
        log = tool(primary, "cat", f"{MISSING}.log").stdout
        assert missing.returncode != 0 and "recovery ended before configured recovery target was reached" in log, log
    finally:
        stop(primary, MISSING)

    configure_recovery(primary, RESTORED, f"cp {ARCHIVE}/%f %p")
    try:
        start(primary, RESTORED)
        recovered = Postgres(primary.name, RECOVERY_PORT, host="127.0.0.1")
        wait_for(lambda: recovered.sql("SELECT pg_get_wal_replay_pause_state();") == ["paused"])
        assert recovered.sql("SELECT pg_is_in_recovery();") == ["t"]
        assert catalogue(recovered) == prior_rows and snapshot(recovered) == prior_policy
        log = tool(primary, "cat", f"{RESTORED}.log").stdout
        assert f'restored log file "{wal}" from archive' in log
        assert f'recovery stopping at restore point "{TARGET}"' in log, log
        for sql, code in (("UPDATE desired SET generation=999;", "25006"),
                          ("SET transaction_read_only=off;", "0A000")):
            try:
                recovered.sql(sql)
            except CalledProcessError as error:
                assert code in error.stderr, error.stderr
            else:
                raise AssertionError("paused recovery did not reject a write request")
        expect_rejected(lambda: effective.prepare_publish(target), "newer")
        assert effective.state() == (active.record(), None) and snapshot(primary) == live_policy
        assert catalogue(primary) == [advanced]
    finally:
        stop(primary, RESTORED)
    print(f"AT-029 PostgreSQL PITR: restore point {barrier}, archived WAL {wal}; missing WAL refused; "
          "paused replay recovered two original text values and policy generation 2; source and FDB stayed at 3", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    fdb.api_version(740)
    with postgres("-c", "archive_mode=on") as primary, local_cluster(args.release.resolve()) as db:
        exercise(primary, db)


if __name__ == "__main__":
    main()
