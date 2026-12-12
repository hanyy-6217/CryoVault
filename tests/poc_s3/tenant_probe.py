"""AT-028: cross-tenant authorization through signed S3 calls on loopback."""

import argparse
from dataclasses import dataclass
from pathlib import Path
import queue
import secrets
import tempfile

from botocore.credentials import Credentials
import fdb

from tests.poc4.fdb_probe import local_cluster
from tests.poc_s3.acceptance import expect_error, sdk
from tests.poc_s3.s3_flow import Flow, Handler, S3Error, gateway


@dataclass(frozen=True)
class Grant:
    principal: str
    bucket: str
    credentials: Credentials
    write: bool


class TenantHandler(Handler):
    def setup(self):
        super().setup()
        self.audit_id = secrets.token_hex(12)
        self.actor = None
        self.bucket = None

    def credentials_for(self, key):
        grant = self.server.grants.get(key)
        return grant.credentials if grant else None

    def select_bucket(self, bucket, signer):
        grant = self.server.grants[signer]
        self.actor = grant.principal
        self.bucket = bucket if bucket in self.server.buckets else None
        if bucket != grant.bucket or (not grant.write and self.command not in ("HEAD", "GET")):
            raise S3Error(403, "AccessDenied")
        return self.server.buckets[bucket]

    def log_request(self, code, size=None):
        action = self.command if self.command in ("GET", "HEAD", "PUT", "POST") else None
        self.server.audit.put({
            "request_id": self.audit_id, "actor": self.actor, "resource": self.bucket,
            "action": action, "http_status": int(code),
        })


def exercise(db, root):
    owner_a = ("key-a", secrets.token_hex(32))
    reader_a = ("reader-key", secrets.token_hex(32))
    owner_b = ("key-b", secrets.token_hex(32))
    grants = [
        Grant("owner-a", "tenant-a", Credentials(*owner_a), True),
        Grant("reader-a", "tenant-a", Credentials(*reader_a), False),
        Grant("owner-b", "tenant-b", Credentials(*owner_b), True),
    ]
    audit = queue.SimpleQueue()
    buckets = {}
    for bucket in ("tenant-a", "tenant-b"):
        directory = root / bucket
        directory.mkdir()
        buckets[bucket] = Flow(db, directory, f"auth-{bucket}", "mock-tape")

    def configure(server):
        server.grants = {grant.credentials.access_key: grant for grant in grants}
        server.buckets = buckets
        server.audit = audit

    name = "same-object-for-both-tenants"
    data_a, data_b = b"only tenant A may see this", b"only tenant B may see this"
    # Both tenants use one HTTP listener. The grants choose independent FDB
    # namespaces only after SigV4 authentication.
    with gateway(buckets["tenant-a"], owner_a, TenantHandler, configure=configure) as endpoint:
        a, b, reader = sdk(endpoint, owner_a), sdk(endpoint, owner_b), sdk(endpoint, reader_a)
        impostor = sdk(endpoint, (owner_a[0], owner_b[1]))
        a.put_object(Bucket="tenant-a", Key=name, Body=data_a)
        b.put_object(Bucket="tenant-b", Key=name, Body=data_b)
        for client, bucket, wanted in ((a, "tenant-a", data_a), (reader, "tenant-a", data_a), (b, "tenant-b", data_b)):
            with client.get_object(Bucket=bucket, Key=name)["Body"] as body:
                assert body.read() == wanted

        expect_error("AccessDenied", lambda: a.get_object(Bucket="tenant-b", Key=name))
        expect_error("AccessDenied", lambda: b.put_object(Bucket="tenant-a", Key=name, Body=b"overwrite"))
        expect_error("AccessDenied", lambda: reader.put_object(Bucket="tenant-a", Key=name, Body=b"overwrite"))
        expect_error("AccessDenied", lambda: reader.restore_object(
            Bucket="tenant-a", Key=name, RestoreRequest={"Days": 1}))
        expect_error("AccessDenied", lambda: a.get_object(Bucket="tenant-unknown", Key=name))
        expect_error("SignatureDoesNotMatch", lambda: impostor.get_object(Bucket="tenant-a", Key=name))
        with a.get_object(Bucket="tenant-a", Key=name)["Body"] as body:
            assert body.read() == data_a

    records = []
    while not audit.empty():
        records.append(audit.get_nowait())
    assert len(records) == 12 and len({record["request_id"] for record in records}) == 12
    denied = [record for record in records if record["http_status"] == 403]
    assert [(event["actor"], event["resource"], event["action"]) for event in denied] == [
        ("owner-a", "tenant-b", "GET"), ("owner-b", "tenant-a", "PUT"),
        ("reader-a", "tenant-a", "PUT"), ("reader-a", "tenant-a", "POST"),
        ("owner-a", None, "GET"), (None, None, "GET"),
    ]
    assert all(set(record) == {"request_id", "actor", "resource", "action", "http_status"} for record in records)
    assert not any(credential in repr(records) for pair in (owner_a, reader_a, owner_b) for credential in pair)
    assert name not in repr(records) and "only tenant" not in repr(records)
    print("AT-028 signed loopback gateway: two namespaces isolated, read-only grant enforced, "
          "six denials audited without credentials or objects", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    fdb.api_version(740)
    with tempfile.TemporaryDirectory(prefix="cryovault-tenant-") as root, local_cluster(args.release.resolve()) as db:
        exercise(db, Path(root))


if __name__ == "__main__":
    main()
