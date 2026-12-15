from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from tests.hardware import volume_inventory as probe
from tests.hardware.test_drive_element import descriptor as drive_descriptor


def element(address, flags=8, barcode=None, *, drive=False, sense=(0, 0)):
    prefix = address.to_bytes(2, "big") + bytes((flags, 0, *sense)) + bytes(6)
    tag = bytes(36) if barcode is None else barcode.ljust(36, b" ")
    identifier = drive_descriptor()[12:] if drive else bytes(4)
    return prefix + tag + identifier


def page(kind, *elements):
    body = b"".join(elements)
    return bytes((kind, 0x80)) + len(elements[0]).to_bytes(2, "big") + b"\0" + len(body).to_bytes(3, "big") + body


def response(*pages, count=4):
    body = b"".join(pages)
    return b"\0\0" + count.to_bytes(2, "big") + b"\0" + len(body).to_bytes(3, "big") + body


def sample(*, drive=None, export=None, storage=None):
    return response(
        page(1, element(0, flags=0)),
        page(4, element(1, drive=True, flags=9) if drive is None else drive),
        page(3, element(101, flags=13, barcode=b"CLN-TEST", sense=(0x30, 0x03)) if export is None else export),
        page(2, element(1001, flags=9, barcode=b"DATA-001") if storage is None else storage),
    )


class VolumeInventoryTests(unittest.TestCase):
    def test_full_unknown_stays_full_and_exception_is_preserved(self):
        _, drive, export, storage = probe.parse_inventory(sample())
        self.assertEqual((drive["kind"], drive["drive_serial"]), ("drive", "TESTSERIAL"))
        self.assertTrue(drive["full"])
        self.assertIsNone(drive["barcode"])
        self.assertEqual((export["kind"], export["barcode"], export["exception"], export["asc"], export["ascq"]),
                         ("import_export", "CLN-TEST", True, 0x30, 0x03))
        self.assertEqual((storage["kind"], storage["address"], storage["barcode"]), ("storage", 1001, "DATA-001"))

    def test_rejects_partial_and_ambiguous_evidence(self):
        valid = sample()
        bad_pages = (
            valid[:-1], valid + b"\0", valid[:2] + b"\0\x05" + valid[4:],
            valid[:9] + b"\0" + valid[10:], valid[:10] + b"\0\x01" + valid[12:],
            valid[:17] + b"\x01" + valid[18:],
            response(page(1, element(0)), page(2, element(1001)), count=2),
            sample(storage=element(101, flags=9, barcode=b"DATA-001")),
            sample(storage=element(1001, flags=8, barcode=b"DATA-001")),
            sample(storage=element(1001, flags=9, barcode=b"BAD\0TAG")),
            sample(export=element(101, flags=9, barcode=b"DATA-001")),
        )
        for malformed in bad_pages:
            with self.subTest(raw=malformed.hex()), self.assertRaises(ValueError):
                probe.parse_inventory(malformed)

    def test_identity_change_refuses_results_and_projection_excludes_unknowns(self):
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory)
            (target / "vendor").write_text("IBM\n")
            (target / "model").write_text("3573-TL\n")
            (target / "vpd_pg80").write_bytes(b"\x08\x80\x00\x03LIB")
            identity = (target, 1, 2, 3, 4, 5)
            with patch.object(probe.subprocess, "run") as command, \
                 patch.object(probe, "pin_scsi_node", return_value=nullcontext(55)):
                command.return_value.stdout = sample()
                with patch.object(probe, "observe_scsi_device", return_value=identity):
                    evidence = probe.collect(Path("/dev/sg6"), "lib-wwid")
                self.assertIn("--readonly", command.call_args.args[0])
                self.assertIn("/proc/self/fd/55", command.call_args.args[0])
                self.assertEqual(command.call_args.kwargs["pass_fds"], (55,))
                self.assertEqual(evidence["observed"], [{
                    "barcode": "DATA-001",
                    "location": {"library_wwid": "lib-wwid", "kind": "storage", "address": 1001},
                }])
                with patch.object(probe, "observe_scsi_device", side_effect=[identity, (*identity[:-1], 6)]), \
                     self.assertRaisesRegex(ValueError, "identity changed"):
                    probe.collect(Path("/dev/sg6"), "lib-wwid")


if __name__ == "__main__":
    unittest.main()
from contextlib import nullcontext
