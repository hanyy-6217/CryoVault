"""CV-006: exercise native PostgreSQL 17 synchronous commits in isolation."""

import subprocess

from tests.poc_control.fixtures import postgres, wait_for

STANDBY = "/tmp/cryovault-standby"
STANDBY_PORT = "5433"
APPLICATION = "cryovault_sync_poc"


class Replication:
    def __init__(self, primary):
        self.primary = primary

    def tool(self, *argv):
        subprocess.run(["podman", "exec", "-u", "postgres", self.primary.name, *argv],
                       check=True, timeout=30)

    def standby_sql(self, statement):
        output = subprocess.check_output(
            ["podman", "exec", "-u", "postgres", self.primary.name,
             "psql", "-XqAt", "-F", "\t", "-h", "127.0.0.1", "-p", STANDBY_PORT, "-v", "ON_ERROR_STOP=1",
             "-d", "postgres", "-c", statement],
            text=True, timeout=5,
        )
        return output.splitlines()

    def initialize(self):
        self.primary.sql("""
            CREATE ROLE probe_replica WITH REPLICATION LOGIN;
            CREATE TABLE policy_receipt (
                operation TEXT PRIMARY KEY, fingerprint TEXT NOT NULL
            );
            CREATE TABLE policy_event (
                operation TEXT PRIMARY KEY REFERENCES policy_receipt(operation)
            );
        """)
        self.tool("pg_basebackup", "-D", STANDBY, "-R", "--wal-method=stream", "--checkpoint=fast",
                  "-d", f"host=127.0.0.1 port=5432 user=probe_replica application_name={APPLICATION}")
        self.start_standby()
        self.primary.sql(f"""
            ALTER SYSTEM SET synchronous_standby_names = 'FIRST 1 ({APPLICATION})';
            SELECT pg_reload_conf();
        """)
        self.wait_for_sync()
        assert self.standby_sql("SELECT pg_is_in_recovery();") == ["t"]

    def start_standby(self):
        self.tool("pg_ctl", "-D", STANDBY, "-l", STANDBY + "/server.log", "-w", "-t", "20",
                  "-o", f"-p {STANDBY_PORT} -h 127.0.0.1 -k /tmp", "start")

    def stop_standby(self):
        self.tool("pg_ctl", "-D", STANDBY, "-w", "-t", "20", "-m", "fast", "stop")

    def wait_for_sync(self):
        def synced():
            return self.primary.sql(f"""
                SELECT EXISTS (SELECT 1 FROM pg_stat_replication
                    WHERE application_name = '{APPLICATION}' AND state = 'streaming'
                    AND sync_state = 'sync');
            """) == ["t"]

        wait_for(synced)


POLICY_WRITE = """
    SET synchronous_commit = 'remote_apply';
    WITH accepted AS (
        INSERT INTO policy_receipt VALUES ('change-1', 'policy-digest-a')
        ON CONFLICT (operation) DO NOTHING
        RETURNING operation
    )
    INSERT INTO policy_event SELECT operation FROM accepted
    RETURNING operation;
"""


def exercise(primary):
    fixture = Replication(primary)
    fixture.initialize()
    fixture.stop_standby()
    wait_for(lambda: primary.sql("SELECT count(*) FROM pg_stat_replication;") == ["0"])
    argv = ["podman", "exec", "--env", "PGAPPNAME=cryovault_poc_writer", primary.name,
            "psql", "-XqAt", "-U", "postgres", "-d", "postgres", "-v", "ON_ERROR_STOP=1",
            "-c", POLICY_WRITE]
    with subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as writer:
        def is_waiting():
            if writer.poll() is not None:
                raise AssertionError(f"writer exited before synchronous alignment: {writer.communicate()}")
            return primary.sql("""
                SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                    WHERE application_name = 'cryovault_poc_writer' AND wait_event = 'SyncRep');
            """) == ["t"]

        try:
            wait_for(is_waiting)
            assert writer.poll() is None
            assert primary.sql("SHOW synchronous_standby_names;") == [f"FIRST 1 ({APPLICATION})"]
            print("Native PG: primary writer reached SyncRep with zero standbys; no commit acknowledgment", flush=True)
            fixture.start_standby()
            fixture.wait_for_sync()
            stdout, stderr = writer.communicate(timeout=10)
            assert writer.returncode == 0 and stdout.splitlines() == ["change-1"], (stdout, stderr)
        finally:
            if writer.poll() is None:
                writer.terminate()
                try:
                    writer.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    writer.kill()
                    writer.wait(timeout=5)

    # Even when an application did not receive the first response, reissuing
    # the same stable operation only confirms the original receipt.
    assert primary.sql(POLICY_WRITE) == []
    expected = ["change-1\tpolicy-digest-a\t1"]
    result = """
        SELECT operation, fingerprint,
               (SELECT count(*) FROM policy_event)
        FROM policy_receipt;
    """
    assert primary.sql(result) == expected
    assert fixture.standby_sql(result) == expected
    print("Native PG: standby restored, remote_apply acknowledged, original receipt and one "
          "event visible on both instances after same-operation replay", flush=True)


def main():
    if not __debug__:
        raise SystemExit("assertions are required")
    with postgres() as pg:
        exercise(pg)


if __name__ == "__main__":
    main()
