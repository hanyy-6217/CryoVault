"""C07 evidence with disposable etcd and FoundationDB; worker actions are modeled."""

import argparse
from base64 import b64decode
from dataclasses import asdict, dataclass, replace
import json
from pathlib import Path
import signal
from urllib.error import URLError

import fdb

from tests.poc4.fdb_probe import Probe, commit, expect_conflict, local_cluster
from tests.poc_control.fixtures import b64, etcd

STATE = b"/cryovault/c07/state"
RUNNING = "RUNNING"
STOPPING = "HALT_IMMEDIATE"
HALTED = "HALTED"
ROSTER = ("node-a/tape/session-a", "node-b/tape/session-b")


@dataclass(frozen=True)
class State:
    incarnation: str
    epoch: int
    mode: str


def payload(state):
    return json.dumps(asdict(state), sort_keys=True, separators=(",", ":")).encode()


def read(service, key):
    entries = service.request("/v3/kv/range", {"key": b64(key)}).get("kvs", [])
    if not entries:
        return None, 0
    entry, = entries
    assert int(entry.get("lease", "0")) == 0
    return b64decode(entry["value"]), int(entry["mod_revision"])


def cas(service, compares, writes):
    reply = service.request("/v3/kv/txn", {
        "compare": [{"target": "MOD", "result": "EQUAL", "key": b64(key), "modRevision": str(revision)}
                    for key, revision in compares],
        "success": [{"requestPut": {"key": b64(key), "value": b64(value)}} for key, value in writes],
    })
    return reply.get("succeeded", False)


def authority(service):
    value, revision = read(service, STATE)
    if value is None:
        raise ValueError("missing Stop Epoch")
    document = json.loads(value)
    if not isinstance(document, dict) or set(document) != {"incarnation", "epoch", "mode"}:
        raise ValueError("incomplete Stop Epoch")
    state = State(**document)
    if (not isinstance(state.incarnation, str) or not state.incarnation or type(state.epoch) is not int
            or state.epoch < 0 or state.mode not in (RUNNING, STOPPING, HALTED)):
        raise ValueError("invalid Stop Epoch")
    return state, revision


def prepare_mirror(probe, state, revision):
    tr = probe.transaction()
    state_key, revision_key = probe.key("state"), probe.key("revision")
    previous = tr[state_key].value
    current = State(**json.loads(previous))
    old_revision = int(tr[revision_key].value)
    if current.incarnation != state.incarnation or revision <= old_revision or state.epoch < current.epoch:
        return None
    if state.epoch == current.epoch and (current.mode, state.mode) != (STOPPING, HALTED):
        return None
    if state.mode not in (STOPPING, HALTED):
        return None
    tr[state_key] = payload(state)
    tr[revision_key] = str(revision).encode()
    return tr


def admission(probe, service, ticket, timeout=4000):
    tr = probe.transaction()
    tr.options.set_timeout(timeout)
    try:
        value = tr[probe.key("state")].value
        current, _ = authority(service)
        return current.mode == RUNNING and current == ticket and value == payload(current)
    except (fdb.FDBError, URLError, TimeoutError, ValueError):
        return False


def ack_key(state, worker):
    return f"/cryovault/c07/ack/{state.incarnation}/{state.epoch}/{worker}".encode()


def confirm(service, worker, observed, evidence):
    current, revision = authority(service)
    if worker not in ROSTER or current != observed or current.mode != STOPPING:
        return False
    if evidence not in (b"queue-drained", b"simulated-physical-isolation"):
        return False
    key = ack_key(current, worker)
    previous, ack_revision = read(service, key)
    if previous is not None:
        return previous == evidence
    return cas(service, [(STATE, revision), (key, ack_revision)], [(key, evidence)])


def prepared_halt(service):
    current, revision = authority(service)
    if current.mode != STOPPING:
        return None
    compares = [(STATE, revision)]
    for worker in ROSTER:
        key = ack_key(current, worker)
        evidence, ack_revision = read(service, key)
        if evidence not in (b"queue-drained", b"simulated-physical-isolation"):
            return None
        compares.append((key, ack_revision))
    return compares, [(STATE, payload(replace(current, mode=HALTED)))]


def exercise(db, server, service):
    probe = Probe(db, "c07-safety-mirror")
    running = State("test-incarnation", 6, RUNNING)
    assert not admission(probe, service, running)
    assert cas(service, [(STATE, 0)], [(STATE, payload(running))])
    _, initial_revision = authority(service)
    tr = probe.transaction()
    tr[probe.key("state")] = payload(running)
    tr[probe.key("revision")] = str(initial_revision).encode()
    commit(tr)
    assert admission(probe, service, running)

    # FDB's authority mirror fails closed independently of etcd availability.
    server.send_signal(signal.SIGSTOP)
    try:
        assert not admission(probe, service, running, timeout=250)
        assert authority(service)[0] == running
    finally:
        server.send_signal(signal.SIGCONT)
    assert admission(probe, service, running)

    stopping = replace(running, epoch=7, mode=STOPPING)
    assert cas(service, [(STATE, initial_revision)], [(STATE, payload(stopping))])
    assert authority(service)[0] == stopping
    assert probe.db[probe.key("state")] == payload(running)
    assert not admission(probe, service, running)
    _, revision = authority(service)

    candidate = prepare_mirror(probe, stopping, revision)
    commit(prepare_mirror(probe, stopping, revision))
    expect_conflict(candidate)
    assert prepare_mirror(probe, running, initial_revision) is None
    assert prepare_mirror(probe, replace(stopping, incarnation="other"), revision + 1) is None
    assert prepare_mirror(probe, replace(stopping, mode=RUNNING), revision + 1) is None
    assert not admission(probe, service, stopping)

    assert not confirm(service, ROSTER[0], running, b"queue-drained")
    assert not confirm(service, "node-b/tape/old-session", stopping, b"queue-drained")
    assert confirm(service, ROSTER[0], stopping, b"queue-drained")
    assert confirm(service, ROSTER[0], stopping, b"queue-drained")
    assert not confirm(service, ROSTER[0], stopping, b"simulated-physical-isolation")
    assert prepared_halt(service) is None
    assert authority(service)[0].mode == STOPPING
    assert confirm(service, ROSTER[1], stopping, b"simulated-physical-isolation")
    halt = prepared_halt(service)
    assert cas(service, *halt)
    assert not cas(service, *halt)
    halted, halt_rev = authority(service)
    assert halted == replace(stopping, mode=HALTED)
    commit(prepare_mirror(probe, halted, halt_rev))
    assert probe.db[probe.key("state")] == payload(halted)
    assert prepare_mirror(probe, stopping, revision) is None
    assert not admission(probe, service, halted)
    print("C07: real FDB outage and stale mirror closed admission; stale ACK denied; "
          "all scoped ACKs required; old FDB mirror writer conflicted; stopped state persisted", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    parser.add_argument("etcd_binary", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("the probe requires enabled assertions")
    fdb.api_version(740)
    with etcd(args.etcd_binary.resolve()) as service, local_cluster(
            args.release.resolve(), with_process=True) as (db, server):
        exercise(db, server, service)


if __name__ == "__main__":
    main()
