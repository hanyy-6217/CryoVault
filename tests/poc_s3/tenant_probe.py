"""AT-028: cross-tenant authorization through signed S3 calls on loopback."""

import argparse
from dataclasses import dataclass
from pathlib import Path
import queue
import secrets
import tempfile
from urllib.parse import parse_qs

from botocore.credentials import Credentials
import fdb

from tests.poc4.fdb_probe import local_cluster
from tests.poc_s3.acceptance import expect_error, sdk
from tests.poc_s3.s3_flow import Flow, Handler, S3Error, gateway
from tests.poc_versions.s3_version_probe import VersionFlow, VersionHandler


@dataclass(frozen=True)
class Grant:
    principal: str
    bucket: str
    credentials: Credentials
    write: bool
    list_versions: bool = False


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
        self.grant = grant
        return self.server.buckets[bucket]

    def audit_action(self):
        return self.command if self.command in ("GET", "HEAD", "PUT", "POST", "DELETE") else None

    def log_request(self, code, size=None):
        self.server.audit.put({
            "request_id": self.audit_id, "actor": self.actor, "resource": self.bucket,
            "action": self.audit_action(), "http_status": int(code),
        })


class TenantVersionHandler(TenantHandler, VersionHandler):
    def dispatch_bucket(self, query, body):
        if not self.grant.list_versions:
            raise S3Error(403, "AccessDenied")
        super().dispatch_bucket(query, body)

    def audit_action(self):
        query = self.path.partition("?")[2]
        if self.command == "GET" and "versions" in parse_qs(query, keep_blank_values=True):
            return "ListObjectVersions"
        return super().audit_action()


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


def exercise_version_authorization(db, root):
    owner_a = ("versions-a", secrets.token_hex(32))
    owner_b = ("versions-b", secrets.token_hex(32))
    reader_a = ("read-a", secrets.token_hex(32))
    historian_a = ("history-a", secrets.token_hex(32))
    grants = (
        Grant("owner-a", "version-a", Credentials(*owner_a), write=True, list_versions=True),
        Grant("owner-b", "version-b", Credentials(*owner_b), write=True, list_versions=True),
        Grant("reader-a", "version-a", Credentials(*reader_a), write=False),
        Grant("historian-a", "version-a", Credentials(*historian_a), write=False, list_versions=True),
    )
    audit = queue.SimpleQueue()
    buckets = {}
    for bucket in ("version-a", "version-b"):
        directory = root / bucket
        directory.mkdir()
        buckets[bucket] = VersionFlow(db, directory, f"auth-{bucket}", "mock-tape")

    def configure(server):
        server.grants = {grant.credentials.access_key: grant for grant in grants}
        server.buckets = buckets
        server.audit = audit

    name = "private-object-key"
    request_a, request_b = {"Bucket": "version-a", "Key": name}, {"Bucket": "version-b", "Key": name}
    data_a, data_b = b"historical alpha", b"historical bravo"
    with gateway(buckets["version-a"], owner_a, TenantVersionHandler, configure=configure) as endpoint:
        a, b, reader, historian = (sdk(endpoint, auth) for auth in (owner_a, owner_b, reader_a, historian_a))
        impostor = sdk(endpoint, (owner_a[0], owner_b[1]))
        version_a = a.put_object(**request_a, Body=data_a)
        version_b = b.put_object(**request_b, Body=data_b)
        assert version_a["VersionId"] == version_b["VersionId"]
        marker = a.delete_object(**request_a)["VersionId"]
        history_a = historian.list_object_versions(Bucket="version-a", Prefix=name)
        history_b = b.list_object_versions(Bucket="version-b", Prefix=name)
        assert history_a["Name"] == "version-a" and history_b["Name"] == "version-b"
        assert history_a["Versions"][0]["ETag"] == version_a["ETag"]
        assert history_b["Versions"][0]["ETag"] == version_b["ETag"]
        assert [row["VersionId"] for row in history_a["DeleteMarkers"]] == [marker]
        assert "DeleteMarkers" not in history_b
        with reader.get_object(**request_a, VersionId=version_a["VersionId"])["Body"] as payload:
            assert payload.read() == data_a

        for client, bucket in ((a, "version-b"), (b, "version-a"), (reader, "version-a"), (historian, "version-b")):
            expect_error("AccessDenied", lambda: client.list_object_versions(Bucket=bucket, Prefix=name))
        expect_error("SignatureDoesNotMatch", lambda: impostor.list_object_versions(Bucket="version-a", Prefix=name))

    records = []
    while not audit.empty():
        records.append(audit.get_nowait())
    assert len(records) == 11 and len({event["request_id"] for event in records}) == 11
    denials = [event for event in records if event["http_status"] == 403]
    assert [(event["actor"], event["resource"], event["action"]) for event in denials] == [
        ("owner-a", "version-b", "ListObjectVersions"), ("owner-b", "version-a", "ListObjectVersions"),
        ("reader-a", "version-a", "ListObjectVersions"), ("historian-a", "version-b", "ListObjectVersions"),
        (None, None, "ListObjectVersions"),
    ]
    assert not any(value in repr(records) for pair in (owner_a, owner_b, reader_a, historian_a) for value in pair)
    assert name not in repr(records) and "historical" not in repr(records)
    print("AT-028 signed ListObjectVersions: tenant-local versions and markers, distinct enumeration permission, "
          "and five scoped denials audited without credentials or object keys", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    fdb.api_version(740)
    with tempfile.TemporaryDirectory(prefix="cryovault-tenant-") as root, local_cluster(args.release.resolve()) as db:
        exercise(db, Path(root))
        exercise_version_authorization(db, Path(root))


if __name__ == "__main__":
    main()
