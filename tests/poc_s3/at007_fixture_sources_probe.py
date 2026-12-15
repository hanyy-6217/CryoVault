"""Keep failed or unrelated upload files outside AT-007 fixture cleanup."""

import argparse
import json
from contextlib import closing
from pathlib import Path
import tempfile

import fdb

from tests.poc4.fdb_probe import local_cluster
from tests.poc_s3.acceptance import sdk
from tests.poc_s3.at007_corpus import Corpus, DEFAULT_SEED
from tests.poc_s3.at007_multipart_smoke import archive_corpus, exercise as full_cycle, retire_fixture_sources, sync_media, verify_receipts
from tests.poc_s3.at007_multipart_smoke import verify_media_phases
from tests.poc_s3.multipart import MIN_PART, Multipart, MultipartHandler
from tests.poc_s3.s3_flow import BUCKET, gateway


def staged_multipart(flow, key):
    upload_id = flow.create(key)
    selected = [(1, flow.store_part(key, upload_id, 1, b"a" * MIN_PART)),
                (2, flow.store_part(key, upload_id, 2, b"tail"))]
    flow.complete(key, upload_id, selected)
    obj, _, _ = flow.state(key)
    return upload_id, selected, obj


def exercise(db, root):
    media = root / "media"
    media.mkdir()
    flow = Multipart(db, root)
    failed_upload, failed_parts, failed_object = staged_multipart(flow, "failed")
    failed_files = set(flow.parts.iterdir())

    def sync_failed():
        raise RuntimeError("injected archive sync failure")

    try:
        flow.archive("failed", media, sync_failed)
    except RuntimeError as error:
        assert str(error) == "injected archive sync failure"
    else:
        raise AssertionError("simulated archive published after failed sync")
    failed_location = flow.state("failed")[1]
    assert failed_location["state"] == "WRITING" and not flow.archive_events()
    try:
        retire_fixture_sources(flow, "failed", failed_object, failed_location, failed_upload, failed_parts)
    except ValueError as error:
        assert "not confirmed" in str(error), error
    else:
        raise AssertionError("fixture released unconfirmed parts")
    assert set(flow.parts.iterdir()) == failed_files
    assert (root / "staging" / failed_object["id"]).is_file()

    finished_upload, finished_parts, finished_object = staged_multipart(flow, "finished")
    flow.archive("finished", media, lambda: sync_media(media))
    finished_location = flow.state("finished")[1]
    assert finished_location["state"] == "COMMITTED"
    try:
        retire_fixture_sources(flow, "finished", finished_object, finished_location, failed_upload, failed_parts)
    except ValueError as error:
        assert "does not match" in str(error), error
    else:
        raise AssertionError("cleanup accepted another upload's identity")
    assert len(set(flow.parts.iterdir()) - failed_files) == 2
    assert retire_fixture_sources(flow, "finished", finished_object, finished_location,
                                  finished_upload, finished_parts) == 2
    assert set(flow.parts.iterdir()) == failed_files
    assert (root / "staging" / failed_object["id"]).is_file()
    assert not (root / "staging" / finished_object["id"]).exists()
    assert len(flow.archive_events()) == 1
    print("AT-007 fixture: sync failure preserved WRITING, two part files and staging; "
          "mismatched upload could not retire files; successful archive retired only its two parts",
          flush=True)


def exercise_receipt_failure(db, root):
    root.mkdir()
    media = root / "media"
    media.mkdir()
    flow = Multipart(db, root)
    corpus = Corpus(4096, 4096, DEFAULT_SEED)

    class FailingReceipt:
        def write(self, entry):
            assert '"state": "COMMITTED"' in entry

        def flush(self):
            raise OSError("injected receipt flush failure")

    credentials = ("isolated-at007", "synthetic-fixture-only")
    with gateway(flow, credentials, MultipartHandler) as endpoint, closing(sdk(endpoint, credentials)) as client:
        try:
            archive_corpus(flow, client, media, corpus, lambda: sync_media(media), FailingReceipt())
        except OSError as error:
            assert str(error) == "injected receipt flush failure"
        else:
            raise AssertionError("archive returned success despite receipt failure")
    obj, location, _ = flow.state(corpus.key(0))
    assert location["state"] == "COMMITTED"
    source = (root / "staging" / obj["id"]).read_bytes()
    assert source == (media / location["name"]).read_bytes() == b"".join(corpus.payload(0))
    print("AT-007 fixture: committed archive with failed receipt flush preserved exact staging bytes", flush=True)


def exercise_recall_receipts(db, root):
    root.mkdir()
    corpus = Corpus(8192, 4096, DEFAULT_SEED, (4096,))
    result = full_cycle(db, root, corpus, None, 15)
    assert result["verified_objects"] == 2
    evidence = verify_receipts(root, corpus, result, "mock")
    assert evidence["recall_receipts_sha256"] == result["recall_receipts_sha256"]
    phases_path = root / "media-phases.jsonl"
    assert verify_media_phases(phases_path, corpus, None, evidence) == result["media_phases_sha256"]
    phases = phases_path.read_text().splitlines(keepends=True)
    released = json.loads(phases[1])
    phases_path.write_text("".join([phases[0], json.dumps(released | {"archive_receipts_sha256": "0" * 64}) + "\n",
                                    *phases[2:]]))
    try:
        verify_media_phases(phases_path, corpus, None, evidence)
    except ValueError:
        pass
    else:
        raise AssertionError("altered media phase accepted with valid object receipts")
    phases_path.write_text("".join(phases))
    path = root / "recalled.jsonl"
    original = path.read_text().splitlines(keepends=True)
    first = json.loads(original[0])
    for rows in (
        [json.dumps(first | {"attempt": "different-attempt"}) + "\n", original[1]],
        [json.dumps(first | {"archive_receipt_sha256": "0" * 64}) + "\n", original[1]],
        original[1:],
        original[::-1],
    ):
        path.write_text("".join(rows))
        try:
            verify_receipts(root, corpus, result, "mock")
        except ValueError:
            pass
        else:
            raise AssertionError("altered recall receipts passed verification")
    path.write_text("".join(original))
    print("AT-007 receipt review: altered media phase, attempt, archive digest, missing and reordered rows rejected",
          flush=True)


class ExpiredReadFlow(Multipart):
    def __init__(self, db, root):
        super().__init__(db, root)
        self.expire_result_read = False
        self.expired_reads = 0
        self.media_reads = 0

    def materialize_restore(self, obj, archive, job):
        self.media_reads += 1
        return super().materialize_restore(obj, archive, job)

    def publish_restore_result(self, obj, archive, intent, result):
        self.expire_result_read = True
        super().publish_restore_result(obj, archive, intent, result)

    def transaction(self):
        tr = super().transaction()
        if self.expire_result_read:
            self.expire_result_read = False
            # Obtain the real error from the isolated server rather than
            # replacing the result publication logic or commit.
            tr.set_read_version(1)
            try:
                tr[self.key("expired-read-probe")].wait()
            except fdb.FDBError as error:
                assert error.code == 1007
                self.expired_reads += 1
                raise
            raise AssertionError("the server accepted a detached read version")
        return tr


def exercise_expired_result_read(db, root):
    root.mkdir()
    media = root / "media"
    media.mkdir()
    flow = ExpiredReadFlow(db, root)
    flow.restore_volume = media
    data = b"restore result publishes with a fresh read version"
    credentials = ("isolated-at007-stale-read", "synthetic-fixture-only")
    request = {"Bucket": BUCKET, "Key": "native-expired-result"}
    with gateway(flow, credentials, MultipartHandler) as endpoint, closing(sdk(endpoint, credentials)) as client:
        client.put_object(**request, Body=data)
        flow.archive(request["Key"], media, lambda: sync_media(media))
        obj, _, _ = flow.state(request["Key"])
        (root / "staging" / obj["id"]).unlink()
        flow.restore_gate.set()
        assert client.restore_object(**request, RestoreRequest={"Days": 1})["ResponseMetadata"]["HTTPStatusCode"] == 202
        flow.restore_thread.join(15)
        assert not flow.restore_thread.is_alive()
        assert flow.expired_reads == 1 and flow.media_reads == 1
        assert flow.state(request["Key"])[2]["state"] == "READY"
        assert flow.database[flow.key("restore_pending", obj["id"])] is None
        with closing(client.get_object(**request)["Body"]) as body:
            assert body.read() == data
    print("AT-007 restore publication recovered from real FDB 1007 using one verified media read", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    fdb.api_version(740)
    with tempfile.TemporaryDirectory(prefix="cv-at007-source-test-") as work, local_cluster(args.release.resolve()) as db:
        exercise(db, Path(work))
        exercise_receipt_failure(db, Path(work) / 'receipt-failure')
    with tempfile.TemporaryDirectory(prefix="cv-at007-receipt-test-") as work, local_cluster(args.release.resolve()) as db:
        exercise_recall_receipts(db, Path(work) / "recall-evidence")
        exercise_expired_result_read(db, Path(work) / "expired-read")


if __name__ == "__main__":
    main()
