"""Failure-side assertions for the isolated S3/Archive seam."""

import argparse
from pathlib import Path
import tempfile

import fdb

from tests.poc4.fdb_probe import local_cluster
from tests.poc_s3.s3_flow import Flow, S3Error


def fail_sync():
    raise OSError("injected sync failure")


def verify_uncertain_candidate(flow, media, name, content):
    obj, archive, _ = flow.state(name)
    assert archive["state"] == "WRITING"
    attempt = archive["attempt"]
    assert flow.database[flow.key("bnd", attempt)] == b"PREPARING"
    assert flow.database[flow.key("candidate", attempt)] is None
    assert flow.database[flow.key("volume_ref", flow.volume, attempt)] == b"HELD"
    assert (flow.work / "staging" / obj["id"]).read_bytes() == content
    assert flow.get(name)[1] == content
    assert not flow.archive_events()
    candidates = set(media.iterdir())

    def unexpected_sync():
        raise AssertionError("unreconciled Attempt reached a new sync")

    try:
        flow.archive(name, media, unexpected_sync)
    except RuntimeError as error:
        assert "reconciliation" in str(error)
    else:
        raise AssertionError("uncertain tape write was retried")
    assert set(media.iterdir()) == candidates
    assert not flow.archive_events()


def verify_failed_seal(flow, media):
    content = b"original staging payload"
    flow.put("pending", content)
    try:
        flow.archive("pending", media, fail_sync)
    except OSError as error:
        assert str(error) == "injected sync failure"
    else:
        raise AssertionError("failed sync was reported as archived")

    verify_uncertain_candidate(flow, media, "pending", content)


def verify_sync_result_is_not_seal_proof(flow, media):
    content = b"original staging payload"
    for fault in ("payload", "manifest", "missing"):
        name = f"post-sync-{fault}"
        flow.put(name, content)
        sync_exercised = False

        def report_success_with_damage():
            nonlocal sync_exercised
            _, archive, _ = flow.state(name)
            assert archive["state"] == "WRITING"
            data = media / archive["name"]
            manifest = media / (archive["name"] + ".manifest")
            assert data.read_bytes() == content
            if fault == "payload":
                data.write_bytes(b"X" * len(content))
            elif fault == "manifest":
                original = manifest.read_bytes()
                unrelated = original.replace(b"SIM-VOLUME", b"ALT-VOLUME", 1)
                assert unrelated != original
                manifest.write_bytes(unrelated)
            else:
                manifest.unlink()
            sync_exercised = True

        try:
            flow.archive(name, media, report_success_with_damage)
        except S3Error as error:
            assert fault == "payload" and error.status == 503 and error.code == "ServiceUnavailable"
        except FileNotFoundError:
            assert fault == "missing"
        except RuntimeError as error:
            assert fault == "manifest" and str(error) == "tape manifest mismatch"
        else:
            raise AssertionError(f"sync completion published a {fault} fault")
        assert sync_exercised
        verify_uncertain_candidate(flow, media, name, content)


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
            verify_sync_result_is_not_seal_proof(flow, media)
            verify_bad_media(flow, media)
    print("Sync failure and post-sync candidate damage retained staging with no seal or commit event; "
          "post-commit damage was rejected on recall")


if __name__ == "__main__":
    main()
