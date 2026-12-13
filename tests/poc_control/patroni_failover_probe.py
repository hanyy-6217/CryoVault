"""CV-006: exercise Patroni promotion and DCS quorum loss in a disposable lab."""

import argparse
from base64 import b64decode
from functools import partial
import json
from pathlib import Path
from subprocess import CalledProcessError
import time

from tests.poc_control.fixtures import b64, wait_for
from tests.poc_control.patroni_probe import ETCD_PORT, PRIMARY, STANDBY, lab
from tests.poc_control.replication_probe import POLICY_SCHEMA, assert_policy_snapshot, policy_statement

RECOVERY = "SELECT pg_is_in_recovery();"
DCS = 3


def dcs_request(fixture, path, payload=None):
    # Local container-only HTTP. A timeout on a live member is distinct from
    # failure to connect to the last process at all.
    endpoint = f"http://127.0.0.1:{ETCD_PORT}{path}"
    response = fixture.run(
        "python3", "-c",
        "import json, sys, urllib.request; "
        "raw = sys.argv[2].encode() if len(sys.argv) > 2 else None; "
        "request = urllib.request.Request(sys.argv[1], data=raw, headers={'Content-Type': 'application/json'}); "
        "print(json.dumps(json.load(urllib.request.urlopen(request, timeout=2))))",
        endpoint, *((json.dumps(payload),) if payload is not None else ()),
    )
    return json.loads(response)


def dcs_value(fixture, key):
    reply = dcs_request(fixture, "/v3/kv/range", {"key": b64(f"/service/cryovault-poc/{key}".encode())})
    records = reply.get("kvs", [])
    if not records:
        return None
    record, = records
    return b64decode(record["value"]).decode()


def expect_command_denied(fixture, node, explanation):
    try:
        fixture.sql(node, policy_statement(99))
    except CalledProcessError as error:
        assert explanation in error.stderr, error.stderr
    else:
        raise AssertionError(f"{node.name} incorrectly accepted a write")


def synchronized(fixture, leader):
    fixture.wait_sql(leader, """
        SELECT count(*) FROM pg_stat_replication WHERE state='streaming' AND sync_state='sync';
    """, ["1"])


def wait_election_eligible(fixture, leader, standby):
    def eligible():
        elected = json.loads(dcs_value(fixture, "sync") or "{}")
        return (elected.get("leader") == leader.name and
                standby.name in (elected.get("sync_standby") or "").split(","))

    wait_for(eligible)


def wait_dcs_leader(fixture, node):
    def observed():
        try:
            return dcs_value(fixture, "leader") == node.name
        except CalledProcessError as error:
            if "HTTP Error 503" in error.stderr or "timed out" in error.stderr:
                return False
            raise

    wait_for(observed)


def write_sample(fixture, node, number):
    statement = policy_statement(number)
    original, = fixture.sql(node, statement)
    replay, = fixture.sql(node, statement)
    receipt = json.loads(original)
    assert receipt["generation"] == number and json.loads(replay) == receipt
    return receipt


def available_roles(fixture):
    roles = []
    for node in (PRIMARY, STANDBY):
        try:
            state, = fixture.sql(node, RECOVERY)
        except CalledProcessError:
            continue
        roles.append((node, state == "t"))
    return roles


def exercise(fixture):
    synchronized(fixture, PRIMARY)
    fixture.sql(PRIMARY, POLICY_SCHEMA)
    receipts = [write_sample(fixture, PRIMARY, 1)]
    assert_policy_snapshot(partial(fixture.sql, STANDBY), receipts)

    # One member absent preserves the majority and acknowledged writes.
    fixture.stop_etcd(2)
    wait_dcs_leader(fixture, PRIMARY)
    receipts.append(write_sample(fixture, PRIMARY, 2))
    assert_policy_snapshot(partial(fixture.sql, STANDBY), receipts)
    print("Patroni failover: continued synchronous acknowledgments with two of three etcd members", flush=True)

    wait_election_eligible(fixture, PRIMARY, STANDBY)
    failure = time.monotonic()
    fixture.stop(PRIMARY)
    expect_command_denied(fixture, PRIMARY, "Connection refused")
    fixture.wait_sql(STANDBY, RECOVERY, ["f"])
    wait_dcs_leader(fixture, STANDBY)
    assert_policy_snapshot(partial(fixture.sql, STANDBY), receipts)
    print(f"Patroni failover: synchronous standby promoted after {time.monotonic() - failure:.2f}s; "
          "two confirmed receipts/events survived", flush=True)

    fixture.start(PRIMARY)
    fixture.wait_sql(PRIMARY, RECOVERY, ["t"])
    synchronized(fixture, STANDBY)
    expect_command_denied(fixture, PRIMARY, "25006")
    replayed, = fixture.sql(STANDBY, policy_statement(2))
    assert json.loads(replayed) == receipts[1]
    assert_policy_snapshot(partial(fixture.sql, STANDBY), receipts)
    receipts.append(write_sample(fixture, STANDBY, 3))
    assert_policy_snapshot(partial(fixture.sql, PRIMARY), receipts)
    print("Patroni failover: former primary rejoined as standby and refused a write", flush=True)

    # Keep member 0 running so the failure is loss of quorum, not loss of every process.
    wait_election_eligible(fixture, STANDBY, PRIMARY)
    failure = time.monotonic()
    fixture.stop_etcd(1)
    assert "etcdserver" in dcs_request(fixture, "/version")
    try:
        dcs_value(fixture, "leader")
    except CalledProcessError as error:
        assert "timed out" in error.stderr or "Service Unavailable" in error.stderr, error.stderr
    else:
        raise AssertionError("one of three etcd members unexpectedly served a linearizable read")

    fixture.wait_sql(STANDBY, RECOVERY, ["t"])
    expect_command_denied(fixture, STANDBY, "25006")
    expect_command_denied(fixture, PRIMARY, "25006")
    print(f"Patroni DCS outage: one of three etcd members stayed alive, quorum reads failed, "
          f"both databases refused writes after {time.monotonic() - failure:.2f}s", flush=True)

    fixture.start_etcd(1, DCS)
    def recovered_both():
        roles = available_roles(fixture)
        return len(roles) == 2 and sum(not is_replica for _, is_replica in roles) == 1

    wait_for(recovered_both, limit=45)
    roles = available_roles(fixture)
    leader, = (node for node, is_replica in roles if not is_replica)
    standby, = (node for node, is_replica in roles if is_replica)
    wait_dcs_leader(fixture, leader)
    synchronized(fixture, leader)
    assert_policy_snapshot(partial(fixture.sql, leader), receipts)
    assert_policy_snapshot(partial(fixture.sql, standby), receipts)
    receipts.append(write_sample(fixture, leader, 4))
    assert_policy_snapshot(partial(fixture.sql, standby), receipts)
    print("Patroni DCS recovery: etcd quorum restored, one leader and a synchronous replica; resumed writes", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("etcd_binary", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    with lab(args.etcd_binary.resolve(), etcd_members=DCS, rewind=True) as fixture:
        exercise(fixture)


if __name__ == "__main__":
    main()
