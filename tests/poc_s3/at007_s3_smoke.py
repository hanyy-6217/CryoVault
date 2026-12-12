"""Exercise the AT-007 corpus through signed S3 with disposable FDB and simulated media."""

import argparse
import base64
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import secrets
import sys
import tempfile

import fdb

from tests.poc4.fdb_probe import local_cluster
from tests.poc_s3 import acceptance, at007_corpus
from tests.poc_s3.s3_flow import BUCKET, Flow, gateway


READ_RECALLED = """
from pathlib import Path
import shutil
import sys
with (Path(sys.argv[1]) / sys.argv[2]).open("rb") as data:
    shutil.copyfileobj(data, sys.stdout.buffer, 1024 * 1024)
"""


# Exercise all five directory/size categories within the PoC request limit.
SAMPLE_SIZES = (4 << 10, 1 << 20, 2 << 20, 4 << 20, 8 << 20)


def put_all(flow, client, media, corpus):
    archived = {}
    for ordinal in range(corpus.count):
        key = corpus.key(ordinal)
        request = {"Bucket": BUCKET, "Key": key}
        contents = b"".join(corpus.payload(ordinal))
        digest = base64.b64encode(hashlib.sha256(contents).digest()).decode()
        uploaded = client.put_object(**request, Body=contents, ChecksumSHA256=digest)
        assert uploaded["ResponseMetadata"]["HTTPStatusCode"] == 200
        head = client.head_object(**request)
        assert head["ContentLength"] == corpus.length(ordinal) and head["ETag"] == uploaded["ETag"]
        obj, pending, _ = flow.state(key)
        assert pending["state"] == "PENDING"
        flow.archive(key, media, lambda: None)
        committed, placement, _ = flow.state(key)
        assert obj == committed and placement["state"] == "COMMITTED"
        archived[key] = (committed, placement, uploaded["ETag"])
        (flow.work / "staging" / obj["id"]).unlink()
    assert len({obj["id"] for obj, _, _ in archived.values()}) == corpus.count
    assert len(flow.archive_events()) == corpus.count
    assert not list((flow.work / "staging").iterdir())
    assert not list((flow.work / "restore").iterdir())
    return archived


def recall_all(flow, client, destination, corpus, archived):
    for ordinal in range(corpus.count):
        key = corpus.key(ordinal)
        request = {"Bucket": BUCKET, "Key": key}
        obj, placement, etag = archived[key]
        cold_obj, cold_placement, _ = flow.state(key)
        assert (cold_obj, cold_placement) == (obj, placement)
        cold_head = client.head_object(**request)
        assert cold_head["ETag"] == etag and cold_head["ContentLength"] == obj["size"]
        acceptance.expect_error("InvalidObjectState", lambda: client.get_object(**request))
        assert client.restore_object(**request, RestoreRequest={"Days": 1})["ResponseMetadata"]["HTTPStatusCode"] == 202
        flow.restore_thread.join(10)
        assert not flow.restore_thread.is_alive()
        recalled_obj, recalled_placement, restored = flow.state(key)
        assert (recalled_obj, recalled_placement) == (obj, placement) and restored["state"] == "READY"
        target = destination / key
        target.parent.mkdir(parents=True, exist_ok=True)
        response = client.get_object(**request)
        with response["Body"] as body, target.open("xb") as output:
            assert response["ETag"] == etag and response["ContentLength"] == obj["size"]
            while chunk := body.read(1024 * 1024):
                output.write(chunk)
    assert len(flow.archive_events()) == corpus.count


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=lambda path: Path(path).resolve())
    args = parser.parse_args()
    if not __debug__:
        parser.error("the isolation probe requires enabled assertions")
    os.environ["no_proxy"] = "127.0.0.1"
    fdb.api_version(740)
    with tempfile.TemporaryDirectory(prefix="cryo-at007-s3-") as temporary, local_cluster(args.release) as db:
        work = Path(temporary)
        media = work / "media"
        media.mkdir()
        secret = ("at007-" + secrets.token_hex(8), secrets.token_hex(32))
        corpus = at007_corpus.Corpus(sum(SAMPLE_SIZES) + 211, at007_corpus.OBJECT_BYTES,
                                     at007_corpus.DEFAULT_SEED, SAMPLE_SIZES)
        flow = Flow(db, work, "corpus-s3", "AT007-SIMULATED")
        with gateway(flow, secret) as endpoint, closing(acceptance.sdk(endpoint, secret)) as client:
            archived = put_all(flow, client, media, corpus)
        flow = Flow(db, work, "corpus-s3", "AT007-SIMULATED")
        flow.restore_volume = media
        flow.restore_gate.set()
        destination = work / "verify"
        with gateway(flow, secret) as endpoint, closing(acceptance.sdk(endpoint, secret)) as client:
            recall_all(flow, client, destination, corpus, archived)
        result = at007_corpus.verify(corpus, [sys.executable, "-c", READ_RECALLED, str(destination)])
        print(json.dumps({**result, "archive_events": len(flow.archive_events()),
                          "cold_refusals": corpus.count, "retained_identities": len(archived),
                          "object_sizes": [corpus.length(i) for i in range(corpus.count)]}, sort_keys=True))


if __name__ == "__main__":
    main()
