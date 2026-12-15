"""Check persisted target timing across receive and restore invocations."""

import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import fdb.tuple as tuples

from tests.poc_recovery import backup_transfer_probe as transfer


class ReceiptClockTest(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.package = root / "package"
        self.package.mkdir()
        (self.package / "fixture").write_bytes(b"verified backup")
        self.digest = transfer.package_digest(self.package)
        self.receipt = transfer.receipt_path(self.package)
        self.boot = "42e77832-daca-4cd3-a771-e872bdd6c44d"

    def test_receive_retry_keeps_original_clock_and_inodes(self):
        with patch.object(transfer, "target_boot_id", return_value=self.boot):
            with patch.object(transfer, "target_clock_ns", side_effect=[2_000_000_000, 6_000_000_000]):
                transfer.receive_package(self.package, self.digest)
                original = self.receipt.read_bytes()
                inode = self.receipt.stat().st_ino
                transfer.receive_package(self.package, self.digest)
            saved = transfer.check_receipt(self.package, self.digest)
            self.assertEqual(saved, (self.boot, 2_000_000_000))
            self.assertEqual(transfer.target_receive_interval(saved, 7_000_000_000, 9_000_000_000),
                             ("measured", 7_000.0))
        self.assertEqual(self.receipt.read_bytes(), original)
        self.assertEqual(self.receipt.stat().st_ino, inode)

    def test_legacy_or_different_boot_has_no_receive_to_read_metric(self):
        body = transfer.receipt_bytes(self.package, self.digest)
        self.receipt.write_bytes(body)
        clock = transfer.check_receipt(self.package, self.digest)
        self.assertEqual(transfer.target_receive_interval(clock, 100, 120), ("legacy_receipt", None))
        self.receipt.write_bytes(body + tuples.pack((self.boot, 10)))
        clock = transfer.check_receipt(self.package, self.digest)
        with patch.object(transfer, "target_boot_id", return_value="4187825b-a89c-4db0-a4da-e79d4728a385"):
            self.assertEqual(transfer.target_receive_interval(clock, 100, 120), ("boot_changed", None))
        with patch.object(transfer, "target_boot_id", return_value=self.boot):
            self.assertEqual(transfer.target_receive_interval(clock, 9, 120), ("invalid_clock_order", None))

    def test_clock_metadata_cannot_change_the_package_identity(self):
        other_digest = hashlib.sha256(b"different backup").hexdigest()
        bad_identity = transfer.receipt_bytes(self.package, other_digest)
        good_identity = transfer.receipt_bytes(self.package, self.digest)
        for body in (bad_identity + tuples.pack((self.boot, 10)), good_identity + b"invalid clock",
                     good_identity + tuples.pack((self.boot, True))):
            with self.subTest(body=body):
                self.receipt.write_bytes(body)
                with self.assertRaisesRegex(ValueError, "durable receipt does not match"):
                    transfer.check_receipt(self.package, self.digest)
