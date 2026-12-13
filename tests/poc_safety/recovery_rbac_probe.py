"""C07: verify distinct recovery roles through HTTPS etcd and the native FDB CLI."""

import argparse
from base64 import b64decode
import json
from pathlib import Path
import secrets
import subprocess
import tempfile
import time
from urllib.error import HTTPError

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import local_cluster
from tests.poc_control.fixtures import b64
from tests.poc_safety.observe_rbac import https_etcd

CLUSTER = "https-recovery"
STOP = "original-halt"
RECOVERY = "registered-recovery"
PREFIX = f"/cryovault/safety/{CLUSTER}/"
REGISTRY = "recovery-signers"
PERMIT = f"recovery/{RECOVERY}/permit"
RESULT = f"recovery/{RECOVERY}/result"
ACK = f"halts/{STOP}/ack/node-a/tape/session-a"
HALT_PROOF = (f"commands/{STOP}", f"halts/{STOP}/roster", ACK)
MIRROR = tuples.pack(("safety_admission", CLUSTER))


def json_bytes(value):
    return json.dumps(value).encode()


def add_role(request, actor, secret, reads, writes):
    request("/v3/auth/user/add", {"name": actor, "password": secret})
    request("/v3/auth/role/add", {"name": actor})
    request("/v3/auth/user/grant", {"user": actor, "role": actor})
    for suffix in sorted(set(reads) | set(writes)):
        request("/v3/auth/role/grant", {"name": actor, "perm": {
            "permType": "READWRITE" if suffix in writes else "READ",
            "key": b64((PREFIX + suffix).encode()),
        }})


def sign_votes(cli, work, recovery):
    grants, votes = [], []
    for principal in ("reviewer-a", "reviewer-b"):
        private = work / f"{principal}.key"
        payload = work / f"{principal}.payload"
        subprocess.run(["openssl", "genpkey", "-algorithm", "ED25519", "-out", str(private)],
                       check=True, capture_output=True, timeout=8)
        private.chmod(0o600)
        public = subprocess.check_output(["openssl", "pkey", "-in", str(private), "-pubout", "-outform", "DER"],
                                         timeout=8)
        header = bytes.fromhex("302a300506032b6570032100")
        assert public.startswith(header) and len(public) == len(header) + 32
        grants.append({"Principal": principal, "Scope": CLUSTER, "Key": b64(public[len(header):])})
        payload.write_bytes(subprocess.check_output(
            [str(cli), "safety", "recovery-vote-payload", "--principal", principal],
            input=json_bytes(recovery), timeout=8))
        signature = subprocess.check_output(
            ["openssl", "pkeyutl", "-sign", "-rawin", "-inkey", str(private), "-in", str(payload)], timeout=8)
        assert len(signature) == 64
        votes.append({"Principal": principal, "Signature": b64(signature)})
    return grants, json_bytes({"Request": recovery, "Votes": votes})


def exercise(db, cluster_file, cli, work, request, endpoint, cert):
    old_fence = {"Incarnation": "https-recovery-inc", "Epoch": 24}
    fence = {**old_fence, "Epoch": 25}
    halted = {"Fence": fence, "Mode": "HALTED"}
    running = {"Fence": {**fence, "Epoch": 26}, "Mode": "RUNNING"}
    worker = {"Node": "node-a", "Worker": "tape", "Session": "session-a"}
    command = {"ID": STOP, "Actor": "fixture", "Reason": "verified simulator stop",
               "Fence": old_fence, "Target": "HALT_IMMEDIATE"}
    initial = {"state": halted,
               HALT_PROOF[0]: {"Command": command, "State": {"Fence": fence, "Mode": "HALT_IMMEDIATE"}},
               HALT_PROOF[1]: {"CommandID": STOP, "Fence": fence, "Workers": [worker]},
               ACK: {"Worker": worker, "Fence": fence, "QueueDrained": True}}
    recovery = {"ID": RECOVERY, "StopID": STOP, "Scope": CLUSTER, "Fence": fence,
                "DeviceSHA256": "1" * 64, "UnknownOperationsSHA256": "2" * 64,
                "Reason": "isolated simulator review", "ExpiresAt": int(time.time()) + 240}
    grants, signed = sign_votes(cli, work, recovery)
    old_mirror = tuples.pack((fence["Incarnation"], fence["Epoch"], "HALTED"))
    db[MIRROR] = old_mirror

    def put(suffix, value, token=None):
        return request("/v3/kv/put", {"key": b64((PREFIX + suffix).encode()),
                                      "value": b64(json_bytes(value))}, token=token)

    def get(suffix):
        response = request("/v3/kv/range", {"key": b64((PREFIX + suffix).encode())}, token=tokens["root"])
        rows = response.get("kvs", [])
        if not rows:
            return None, None
        entry, = rows
        return json.loads(b64decode(entry["value"])), entry["mod_revision"]

    for suffix, value in initial.items():
        put(suffix, value)
    shared_read = ("state", REGISTRY, PERMIT, RESULT)
    roles = {
        "root": ((), ()),
        "signer-admin": ((), (REGISTRY,)),
        "permit-issuer": ((*shared_read, *HALT_PROOF), (PERMIT,)),
        "recovery-applier": ((*shared_read, *HALT_PROOF), ("state", RESULT)),
        "mirror-reader": (shared_read, ()),
    }
    credentials = {actor: secrets.token_hex(24) for actor in roles}
    for actor, (reads, writes) in roles.items():
        add_role(request, actor, credentials[actor], reads, writes)
    request("/v3/auth/enable", {})
    tokens, files = {}, {}
    for actor, secret in credentials.items():
        tokens[actor] = request("/v3/auth/authenticate", {"name": actor, "password": secret})["token"]
        files[actor] = work / f"{actor}.token"
        files[actor].touch(mode=0o600)
        files[actor].write_text(tokens[actor] + "\n")

    def run(actor, action, expected_error=None):
        args = [str(cli), "safety", action, "--endpoint", endpoint, "--cluster", CLUSTER,
                "--ca", str(cert), "--token-file", str(files[actor])]
        args.extend(["--recovery-id", RECOVERY] if action == "status" else
                    ["--fdb-cluster-file", cluster_file])
        if action == "reconcile-recovery":
            args.extend(["--recovery-id", RECOVERY])
        input_bytes = signed if action in ("authorize-recovery", "apply-recovery") else b""
        result = subprocess.run(args, input=input_bytes, capture_output=True, timeout=15)
        assert all(secret.encode() not in result.stdout + result.stderr
                   for secret in (*credentials.values(), *tokens.values()))
        if expected_error:
            assert result.returncode == 1 and not result.stdout and expected_error in result.stderr, result.stderr
            return None
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)

    def reject_put(actor, suffix, value):
        try:
            put(suffix, value, tokens[actor])
        except HTTPError as error:
            assert error.code == 403
        else:
            raise AssertionError(f"{actor} could modify {suffix}")

    put(REGISTRY, grants, tokens["signer-admin"])
    initial_authority = get("state")
    reject_put("signer-admin", "state", running)
    reject_put("permit-issuer", REGISTRY, [])
    reject_put("recovery-applier", REGISTRY, [])
    reject_put("recovery-applier", ACK, {})
    run("signer-admin", "authorize-recovery", b"HTTP 403")
    run("recovery-applier", "authorize-recovery", b"HTTP 403")
    run("mirror-reader", "reconcile-recovery", b"operation denied")
    assert get("state") == initial_authority and get(PERMIT) == (None, None)
    assert db[MIRROR] == old_mirror

    permit = run("permit-issuer", "authorize-recovery")
    assert permit["Request"] == recovery
    saved_permit = get(PERMIT)
    assert saved_permit[0]["Permit"] == permit
    assert run("mirror-reader", "status")["status"] == "pending"
    run("permit-issuer", "apply-recovery", b"HTTP 403")
    run("mirror-reader", "reconcile-recovery", b"operation denied")
    assert get("state") == initial_authority and get(RESULT) == (None, None)
    assert db[MIRROR] == old_mirror

    result = run("recovery-applier", "apply-recovery")
    assert result["State"] == running
    assert get("state")[1] == get(RESULT)[1]
    assert get(PERMIT) == saved_permit
    assert db[MIRROR] == old_mirror
    reject_put("recovery-applier", PERMIT, {})
    reject_put("mirror-reader", "state", halted)
    assert run("mirror-reader", "status")["status"] == "committed"
    assert run("mirror-reader", "reconcile-recovery") == running
    assert run("mirror-reader", "reconcile-recovery") == running
    assert tuples.unpack(db[MIRROR]) == (fence["Incarnation"], 26, "RUNNING")
    print("C07 HTTPS recovery: signer administration, permit issuance, authority commit and read-only "
          "etcd mirror reconciliation succeeded with distinct roles; cross-role writes were rejected", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    parser.add_argument("etcd", type=Path)
    parser.add_argument("cli", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    fdb.api_version(740)
    with (tempfile.TemporaryDirectory(prefix="cv-recovery-https-") as work,
          local_cluster(args.release.resolve(), with_process=True) as (db, fdb_process),
          https_etcd(args.etcd.resolve(), Path(work)) as (request, endpoint, cert)):
        cluster_file = fdb_process.args[fdb_process.args.index("-C") + 1]
        exercise(db, cluster_file, args.cli.resolve(), Path(work), request, endpoint, cert)


if __name__ == "__main__":
    main()
