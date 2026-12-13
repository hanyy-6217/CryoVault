"""CV-006: exercise native PostgreSQL 17 synchronous commits in isolation."""

from contextlib import contextmanager
from hashlib import sha256
import json
from pathlib import Path
import subprocess

from tests.poc_control.fixtures import postgres, wait_for

STANDBY = "/tmp/cryovault-standby"
STANDBY_PORT = "5433"
APPLICATION = "cryovault_sync_poc"
POLICY_SCHEMA = Path(__file__).with_name("policy_ledger.sql").read_text()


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
        self.primary.sql(POLICY_SCHEMA)
        self.primary.sql("CREATE ROLE probe_replica WITH REPLICATION LOGIN;")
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


def policy_statement(generation):
    # Only fixed fixture inputs reach these literals.
    return f"""
        SET synchronous_commit = 'remote_apply';
        SELECT submit_policy({generation}, 'change-{generation}',
                             convert_to('policy-{generation}', 'UTF8'), 'sync-fixture');
    """


@contextmanager
def submitting(primary, application, generation):
    argv = ["podman", "exec", "--env", f"PGAPPNAME={application}", primary.name,
            "psql", "-XqAt", "-U", "postgres", "-d", "postgres", "-v", "ON_ERROR_STOP=1",
            "-c", policy_statement(generation)]
    with subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as writer:
        try:
            yield writer
        finally:
            if writer.poll() is None:
                writer.terminate()
                try:
                    writer.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    writer.kill()
                    writer.wait(timeout=5)


def wait_for_replication(primary, writer, application):
    def is_waiting():
        if writer.poll() is not None:
            raise AssertionError(f"writer exited before synchronous alignment: {writer.communicate()}")
        return primary.sql("""
            SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                WHERE application_name = :'application' AND wait_event = 'SyncRep');
        """, application=application) == ["t"]

    wait_for(is_waiting)
    assert writer.poll() is None


def receipt_from(writer):
    stdout, stderr = writer.communicate(timeout=10)
    assert writer.returncode == 0 and not stderr, (stdout, stderr)
    return json.loads(stdout)


def assert_policy_snapshot(read, receipts):
    query = """
        SELECT jsonb_build_object(
            'desired', (SELECT generation FROM desired),
            'policy_count', (SELECT count(*) FROM policy),
            'outbox', (SELECT jsonb_agg(jsonb_build_array(generation, operation, encode(sha256(body), 'hex'))
                                        ORDER BY generation) FROM outbox JOIN policy USING (generation)),
            'receipts', (SELECT jsonb_agg(audit ORDER BY generation) FROM policy_audit AS audit)
        );
    """
    outbox = [[row["generation"], row["operation"], row["body_sha256"]] for row in receipts]
    observed, = read(query)
    snapshot = json.loads(observed)
    assert snapshot == {"desired": len(receipts), "policy_count": len(receipts),
                        "outbox": outbox, "receipts": receipts}, snapshot


def exercise(primary):
    fixture = Replication(primary)
    fixture.initialize()
    fixture.stop_standby()
    wait_for(lambda: primary.sql("SELECT count(*) FROM pg_stat_replication;") == ["0"])

    with submitting(primary, "cryovault_first", 1) as writer:
        wait_for_replication(primary, writer, "cryovault_first")
        assert primary.sql("SHOW synchronous_standby_names;") == [f"FIRST 1 ({APPLICATION})"]
        fixture.start_standby()
        fixture.wait_for_sync()
        first = receipt_from(writer)
    assert first["body_sha256"] == sha256(b"policy-1").hexdigest()
    for read in (primary.sql, fixture.standby_sql):
        assert_policy_snapshot(read, [first])
    print("Native PG: strict remote_apply waited with zero standbys; desired policy, Outbox "
          "and the original audit receipt matched on both databases", flush=True)

    fixture.stop_standby()
    wait_for(lambda: primary.sql("SELECT count(*) FROM pg_stat_replication;") == ["0"])
    with submitting(primary, "cryovault_cancelled", 2) as writer:
        wait_for_replication(primary, writer, "cryovault_cancelled")
        assert primary.sql("""
            SELECT pg_cancel_backend(pid) FROM pg_stat_activity
            WHERE application_name = 'cryovault_cancelled' AND wait_event = 'SyncRep';
        """) == ["t"]
        stdout, stderr = writer.communicate(timeout=10)
        assert "canceling wait for synchronous replication" in stderr, stderr
        ambiguous = json.loads(stdout)
    locally_visible, = primary.sql("""
        SELECT to_jsonb(audit) FROM policy_audit AS audit WHERE generation = 2;
    """)
    assert ambiguous == json.loads(locally_visible)

    with submitting(primary, "cryovault_retry", 2) as writer:
        wait_for_replication(primary, writer, "cryovault_retry")
        fixture.start_standby()
        fixture.wait_for_sync()
        second = receipt_from(writer)
    assert second == ambiguous
    for read in (primary.sql, fixture.standby_sql):
        assert_policy_snapshot(read, [first, second])
    print("Native PG: canceled SyncRep exposed a local receipt with a warning; the same-ID retry "
          "waited for remote_apply and returned the original receipt without duplicate policy or Outbox",
          flush=True)


def main():
    if not __debug__:
        raise SystemExit("assertions are required")
    with postgres() as pg:
        exercise(pg)


if __name__ == "__main__":
    main()
