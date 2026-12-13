"""Disposable PostgreSQL and loopback etcd for the control-plane PoC."""

from base64 import b64decode, b64encode
from contextlib import closing, contextmanager
import json
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import time
from urllib.error import URLError
from urllib.request import ProxyHandler, Request, build_opener

PG_IMAGE = "docker.io/library/postgres:17"


def wait_for(check, limit=25):
    until = time.monotonic() + limit
    while time.monotonic() < until:
        if check():
            return
        time.sleep(0.15)
    raise TimeoutError("disposable service did not become ready")


class Postgres:
    def __init__(self, name, port="5432", host=None, *, user="postgres", os_user=None):
        self.name = name
        self.port = port
        self.host = host
        self.user = user
        self.os_user = os_user

    def sql(self, script, **variables):
        argv = ["podman", "exec", "-i"]
        if self.os_user is not None:
            argv.extend(("--user", self.os_user))
        argv += [self.name, "psql", "-X", "-qAt", "-F", "\t",
                 "-U", self.user, "-p", self.port, "-d", "postgres", "-v", "ON_ERROR_STOP=1",
                 "-v", "VERBOSITY=verbose"]
        if self.host is not None:
            argv += ["-h", self.host]
        for name, value in variables.items():
            argv += ["-v", f"{name}={value}"]
        result = subprocess.run(argv, input=script, text=True, timeout=6, check=True, capture_output=True)
        return result.stdout.splitlines()


@contextmanager
def postgres(*server_args):
    name = "cryovault-policy-poc-" + secrets.token_hex(8)
    subprocess.run(["podman", "run", "-d", "--rm", "--pull=never", "--network=none",
                    "--name", name, "--env", "POSTGRES_HOST_AUTH_METHOD=trust", PG_IMAGE, *server_args],
                   check=True, timeout=30, stdout=subprocess.DEVNULL)
    try:
        def ready():
            status = subprocess.run(
                ["podman", "exec", name, "pg_isready", "-h", "127.0.0.1", "-U", "postgres"],
                timeout=3, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            return status.returncode == 0

        # The image's initialization server listens on a Unix socket only;
        # check container-local TCP to wait for the final PostgreSQL process.
        wait_for(ready)
        client = Postgres(name)
        version, = client.sql("SHOW server_version_num;")
        assert 170000 <= int(version) < 180000
        print(f"PostgreSQL server_version_num={version}; network=none; local container", flush=True)
        yield client
    finally:
        subprocess.run(["podman", "stop", "--time", "5", name], check=True, timeout=12,
                       stdout=subprocess.DEVNULL)


def b64(value):
    return b64encode(value).decode()


class Etcd:
    owner_key = b64(b"cryovault-poc/control/owner")

    def __init__(self, url):
        self.url = url
        self.http = build_opener(ProxyHandler({}))

    def request(self, path, payload=None):
        data = json.dumps(payload).encode() if payload is not None else None
        request = Request(self.url + path, data=data, headers={"Content-Type": "application/json"})
        with self.http.open(request, timeout=2) as result:
            return json.load(result)

    def owner(self):
        reply = self.request("/v3/kv/range", {"key": self.owner_key})
        matches = reply.get("kvs", [])
        if not matches:
            return (0, 0)
        record, = matches
        return (int(b64decode(record["value"])), int(record["mod_revision"]))

    def compare_claim(self, revision, epoch):
        reply = self.request("/v3/kv/txn", {
            "compare": [{"target": "MOD", "result": "EQUAL", "key": self.owner_key,
                         "modRevision": str(revision)}],
            "success": [{"requestPut": {"key": self.owner_key, "value": b64(str(epoch).encode())}}],
        })
        return reply.get("succeeded", False)


@contextmanager
def etcd(server, *, with_process=False):
    with tempfile.TemporaryDirectory(prefix="cryovault-etcd-control-") as run:
        with closing(socket.socket()) as client, closing(socket.socket()) as peer:
            for listener in (client, peer):
                listener.bind(("127.0.0.1", 0))
            client_url, peer_url = (f"http://127.0.0.1:{s.getsockname()[1]}" for s in (client, peer))
        logfile = Path(run) / "etcd.log"
        with logfile.open("w") as logs:
            process = subprocess.Popen(
                [str(server), "--name", "probe", "--data-dir", str(Path(run) / "data"),
                 "--listen-client-urls", client_url, "--advertise-client-urls", client_url,
                 "--listen-peer-urls", peer_url, "--initial-advertise-peer-urls", peer_url,
                 "--initial-cluster", "probe=" + peer_url],
                stdout=logs, stderr=subprocess.STDOUT,
            )
        service = Etcd(client_url)
        try:
            def ready():
                if process.poll() is not None:
                    raise RuntimeError(logfile.read_text())
                try:
                    return service.request("/health").get("health") == "true"
                except (URLError, TimeoutError):
                    return False

            wait_for(ready)
            version = service.request("/version")["etcdserver"]
            print(f"etcd server={version}; private loopback process", flush=True)
            yield (service, process) if with_process else service
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
