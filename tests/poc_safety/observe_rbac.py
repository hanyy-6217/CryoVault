"""AT-028: scope the real HTTPS etcd gateway to a read-only cluster role."""

import argparse
import json
from pathlib import Path
import secrets
import socket
import ssl
import subprocess
import tempfile
from urllib.error import HTTPError, URLError
from urllib.request import HTTPSHandler, ProxyHandler, Request, build_opener

from tests.poc_control.fixtures import b64, wait_for


def exercise(binary, etcd_binary, directory):
    credential = {name: secrets.token_hex(32) for name in ("root", "inspector")}
    cert, key = directory / "localhost.pem", directory / "localhost.key"
    subprocess.run(["openssl", "req", "-new", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256",
                    "-nodes", "-keyout", str(key), "-out", str(cert), "-subj", "/CN=CryoVault disposable RBAC",
                    "-days", "1", "-addext", "subjectAltName=IP:127.0.0.1"],
                   check=True, capture_output=True, timeout=10)
    with socket.socket() as client, socket.socket() as peer:
        for listener in (client, peer):
            listener.bind(("127.0.0.1", 0))
        endpoint = f"https://127.0.0.1:{client.getsockname()[1]}"
        partner = f"http://127.0.0.1:{peer.getsockname()[1]}"
    args = [str(etcd_binary), "--name", "rbac-probe", "--data-dir", str(directory / "etcd"),
            "--listen-client-urls", endpoint, "--advertise-client-urls", endpoint, "--listen-peer-urls", partner,
            "--initial-advertise-peer-urls", partner, "--initial-cluster", "rbac-probe=" + partner,
            "--cert-file", str(cert), "--key-file", str(key)]
    tls = ssl.create_default_context(cafile=str(cert))
    http = build_opener(ProxyHandler({}), HTTPSHandler(context=tls))

    def request(path, payload=None, token=None):
        headers = {"Content-Type": "application/json"}
        if token is not None:
            headers["Authorization"] = token
        req = Request(endpoint + path, data=None if payload is None else json.dumps(payload).encode(), headers=headers)
        with http.open(req, timeout=3) as response:
            return json.load(response)

    with (directory / "etcd.log").open("wb") as log:
        with subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT) as process:
            try:
                def ready():
                    if process.poll() is not None:
                        raise RuntimeError("disposable etcd exited during startup")
                    try:
                        return request("/health").get("health") == "true"
                    except URLError:
                        return False
                wait_for(ready)
                assert request("/version")["etcdserver"].startswith("3.6.")
                check_permissions(binary, directory, request, credential, endpoint, cert)
            finally:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


def check_permissions(binary, directory, request, credential, endpoint, cert):
    prefix = "/cryovault/safety/"
    roles = {"root": "root", "inspector": "inspect-one"}
    for actor, role in roles.items():
        request("/v3/auth/user/add", {"name": actor, "password": credential[actor]})
        request("/v3/auth/role/add", {"name": role})
        request("/v3/auth/user/grant", {"user": actor, "role": role})
    request("/v3/auth/role/grant", {"name": roles["inspector"], "perm": {
        "permType": "READ", "key": b64((prefix + "tenant-a/").encode()),
        "range_end": b64((prefix + "tenant-a0").encode()),
    }})

    def put(cluster, path, value):
        record = {"key": b64((prefix + cluster + "/" + path).encode()),
                  "value": b64(json.dumps(value).encode())}
        request("/v3/kv/put", record)
        return record

    records = {}
    old_fence = {"Incarnation": "test-tenant-a", "Epoch": 7}
    fence = {**old_fence, "Epoch": 8}
    state = {"Fence": fence, "Mode": "HALT_IMMEDIATE"}
    stop = "probe-stop"
    worker = {"Node": "probe-node", "Worker": "tape", "Session": "probe-session"}
    records["tenant-a"] = put("tenant-a", "state", state)
    put("tenant-a", f"commands/{stop}", {"State": state, "Command": {
        "ID": stop, "Actor": "operator", "Reason": "probe", "Fence": old_fence, "Target": "HALT_IMMEDIATE",
    }})
    put("tenant-a", f"halts/{stop}/roster", {"CommandID": stop, "Fence": fence, "Workers": [worker]})
    put("tenant-a", f"halts/{stop}/ack/probe-node/tape/probe-session", {
        "Worker": worker, "Fence": fence, "QueueDrained": True,
    })
    put("tenant-ab", "state", {"Fence": {"Incarnation": "test-tenant-ab", "Epoch": 8}, "Mode": "RUNNING"})
    request("/v3/auth/enable", {})
    token = request("/v3/auth/authenticate", {"name": "inspector", "password": credential["inspector"]})["token"]
    token_path = directory / "token"
    token_path.touch(mode=0o600)
    token_path.write_text(token + "\n")

    def read(cluster, *options):
        result = subprocess.run([str(binary), "safety", "status", "--endpoint", endpoint, "--cluster", cluster,
                                 "--ca", str(cert), *options], capture_output=True, text=True, timeout=8)
        assert all(secret not in result.stdout + result.stderr for secret in (*credential.values(), token))
        return result

    flags = ("--token-file", str(token_path))
    allowed = read("tenant-a", *flags, "--stop-id", stop)
    assert allowed.returncode == 0, allowed.stderr
    report = json.loads(allowed.stdout)
    assert report["state"] == state and report["sessions_source"] == "frozen_stop"
    assert report["sessions"][0]["acknowledgment"]["QueueDrained"]
    for rejected in (read("tenant-ab", *flags), read("tenant-a")):
        assert rejected.returncode == 1 and rejected.stdout == "", rejected.stderr
    put_request = {**records["tenant-a"], "value": b64(b"changed")}
    for path, payload in (("/v3/kv/put", put_request), ("/v3/kv/txn", {"success": [{"requestPut": put_request}]})):
        try:
            request(path, payload, token=token)
        except HTTPError as error:
            assert error.code == 403, error.code
        else:
            raise AssertionError("an observer could modify its own cluster")
    assert read("tenant-a", *flags, "--stop-id", stop).stdout == allowed.stdout
    root = request("/v3/auth/authenticate", {"name": "root", "password": credential["root"]})["token"]
    request("/v3/auth/user/revoke", {"name": "inspector", "role": roles["inspector"]}, token=root)
    revoked = read("tenant-a", *flags)
    assert revoked.returncode == 1 and revoked.stdout == "", revoked.stderr
    fresh = request("/v3/auth/authenticate", {"name": "inspector", "password": credential["inspector"]})["token"]
    token_path.write_text(fresh + "\n")
    denied = read("tenant-a", *flags)
    assert denied.returncode == 1 and denied.stdout == "", "token renewal restored revoked access"
    assert fresh not in denied.stderr
    print("AT-028 HTTPS etcd: observer reads own cluster only, write and revoked access refused, no token in output")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cryovaultctl", type=Path)
    parser.add_argument("etcd", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    with tempfile.TemporaryDirectory(prefix="cryovault-observe-rbac-") as name:
        exercise(args.cryovaultctl.resolve(), args.etcd.resolve(), Path(name))


if __name__ == "__main__":
    main()
