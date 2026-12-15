"""AT-007 receipt and media handoff reconciliation regressions."""

import hashlib
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest

from tests.poc_s3.at007_corpus import Corpus, DEFAULT_SEED
from tests.poc_s3.at007_multipart_smoke import media_phase, recall_evidence, verify_media_phases, verify_receipts


def line(record):
    return (json.dumps(record, sort_keys=True) + "\n").encode()


class TestAT007MediaEvidence(unittest.TestCase):
    def setUp(self):
        self.work = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.corpus = Corpus(4096, 4096, DEFAULT_SEED)
        self.tape = SimpleNamespace(
            work=self.work, barcode="TEST001L", drive_wwid="drive-id", changer_wwid="changer-id", slot=7,
            verify_at_home=lambda: "Data Transfer Element 0:Empty\n  Storage Element 7:Full :VolumeTag=TEST001L\n",
        )
        self.log = self.work / "media-phases.jsonl"
        self.evidence = {"archive_receipts_sha256": "a" * 64, "recall_receipts_sha256": "b" * 64}

    def write_phases(self, tape):
        archive = self.evidence["archive_receipts_sha256"]
        recall = self.evidence["recall_receipts_sha256"]
        media_phase(self.log, "archive_open", self.corpus, tape, mount=self.work / "write-mount" / self.tape.barcode)
        media_phase(self.log, "archive_released", self.corpus, tape, archive_sha=archive)
        media_phase(self.log, "recall_open", self.corpus, tape, archive_sha=archive,
                    mount=self.work / "read-mount" / self.tape.barcode)
        media_phase(self.log, "recall_released", self.corpus, tape, archive_sha=archive, recall_sha=recall)

    def test_ltfs_lifecycle_binds_receipt_streams_and_device(self):
        self.write_phases(self.tape)
        original = self.log.read_bytes()
        self.assertEqual(verify_media_phases(self.log, self.corpus, self.tape, self.evidence),
                         hashlib.sha256(original).hexdigest())
        rows = original.splitlines(keepends=True)
        for index, field, value in (
            (0, "drive_wwid", "other-drive"),
            (1, "home_inventory", "Data Transfer Element 0:Full\n  Storage Element 7:Full :VolumeTag=TEST001L\n"),
            (2, "volume", "OTHER01L"),
            (2, "mount", str(self.work / "write-mount" / self.tape.barcode)),
            (2, "archive_receipts_sha256", "c" * 64),
            (3, "recall_receipts_sha256", "d" * 64),
        ):
            with self.subTest(field=field):
                row = {**json.loads(rows[index]), field: value}
                self.log.write_bytes(b"".join([*rows[:index], line(row), *rows[index + 1:]]))
                with self.assertRaises(ValueError):
                    verify_media_phases(self.log, self.corpus, self.tape, self.evidence)
        for malformed in (rows[:3], [rows[0], rows[2], rows[1], rows[3]], [*rows, rows[3]]):
            self.log.write_bytes(b"".join(malformed))
            with self.assertRaises(ValueError):
                verify_media_phases(self.log, self.corpus, self.tape, self.evidence)

    def test_directory_evidence_cannot_satisfy_ltfs_identity(self):
        self.write_phases(None)
        self.assertEqual(verify_media_phases(self.log, self.corpus, None, self.evidence),
                         hashlib.sha256(self.log.read_bytes()).hexdigest())
        with self.assertRaises(ValueError):
            verify_media_phases(self.log, self.corpus, self.tape, self.evidence)

    def test_consistent_receipts_for_another_volume_are_rejected(self):
        digest = self.corpus.expected_digest(0)
        size = self.corpus.length(0)
        key = self.corpus.key(0)
        volume = self.tape.barcode
        obj = {"id": "object", "size": size, "sha256": digest.hex(), "etag": "etag"}
        placement = {"state": "COMMITTED", "attempt": "attempt"}
        aggregate = hashlib.sha256(b"cryovault-at007-v1-readback:" + bytes.fromhex(self.corpus.identity))
        aggregate.update(size.to_bytes(8, "big") + digest)
        result = {"verified_objects": 1, "verified_bytes": size, "ordered_readback_sha256": aggregate.hexdigest()}
        for observed in (volume, "OTHER01L"):
            raw = line({"ordinal": 0, "key": key, "corpus_id": self.corpus.identity, "object": obj,
                        "placement": placement, "volume": observed, "etag": '"etag"'})
            (self.work / "archived.jsonl").write_bytes(raw)
            (self.work / "recalled.jsonl").write_bytes(line(recall_evidence(
                self.corpus, 0, key, obj, placement, observed, hashlib.sha256(raw).hexdigest(), size, digest.hex(),
            )))
            if observed == volume:
                self.assertEqual(verify_receipts(self.work, self.corpus, result, volume)["archive_receipts_sha256"],
                                 hashlib.sha256(raw).hexdigest())
            else:
                with self.assertRaisesRegex(ValueError, "invalid archive evidence"):
                    verify_receipts(self.work, self.corpus, result, volume)
