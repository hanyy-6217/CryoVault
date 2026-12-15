"""Keep failed or unrelated upload files outside AT-007 fixture cleanup."""

import argparse
from pathlib import Path
import tempfile

import fdb

from tests.poc4.fdb_probe import local_cluster
from tests.poc_s3.at007_multipart_smoke import retire_fixture_sources, sync_media
from tests.poc_s3.multipart import MIN_PART, Multipart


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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions are required")
    fdb.api_version(740)
    with tempfile.TemporaryDirectory(prefix="cv-at007-source-test-") as work, local_cluster(args.release.resolve()) as db:
        exercise(db, Path(work))


if __name__ == "__main__":
    main()
