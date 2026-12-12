"""Failure-side assertions for the isolated S3/Archive seam."""

import argparse
from pathlib import Path
import tempfile

import fdb

from tests.poc4.fdb_probe import local_cluster
from tests.poc_s3.s3_flow import Flow, S3Error


def fail_sync():
    raise OSError("injected sync failure")


def verify_failed_seal(flow, media):
    flow.put("pending", b"original staging payload")
    try:
        flow.archive("pending", media, fail_sync)
    except OSError as error:
        assert str(error) == "injected sync failure"
    else:
        raise AssertionError("failed sync was reported as archived")

    assert flow.get("pending")[1] == b"original staging payload"
    assert flow.state("pending")[1]["state"] == "WRITING"
    assert not flow.archive_events()
    candidates = set(media.iterdir())
    try:
        flow.archive("pending", media, lambda: None)
    except RuntimeError as error:
        assert "reconciliation" in str(error)
    else:
        raise AssertionError("uncertain tape write was retried")
    assert set(media.iterdir()) == candidates
    assert not flow.archive_events()


def verify_bad_media(flow, media):
    for name, corrupt_manifest in (("bad-manifest", True), ("bad-data", False)):
        flow.put(name, b"recalled bytes must match")
        flow.archive(name, media, lambda: None)
        obj, archive, _ = flow.state(name)
        (flow.work / "staging" / obj["id"]).unlink()
        payload = media / archive["name"]
        damaged = Path(str(payload) + ".manifest") if corrupt_manifest else payload
        damaged.write_bytes(b"corrupt")
        flow.restore_volume = media
        flow.restore_gate.set()
        assert flow.request_restore(name, 1) == 202
        flow.restore_thread.join(timeout=5)
        assert not flow.restore_thread.is_alive()
        assert flow.state(name)[2]["state"] == "FAILED"
        try:
            flow.get(name)
        except S3Error as error:
            assert error.status == 403 and error.code == "InvalidObjectState"
        else:
            raise AssertionError("corrupt media was served to the client")
        assert not list((flow.work / "restore").iterdir())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("the acceptance probe requires enabled assertions")
    fdb.api_version(740)
    with tempfile.TemporaryDirectory(prefix="cryo-s3-faults-") as root:
        work = Path(root)
        media = work / "simulated-media"
        media.mkdir()
        with local_cluster(args.release.resolve()) as db:
            flow = Flow(db, work, "faults", "SIM-VOLUME")
            verify_failed_seal(flow, media)
            verify_bad_media(flow, media)
    print("Sync failure retained staging; corrupt manifest and bad media data were never published")


if __name__ == "__main__":
    main()
