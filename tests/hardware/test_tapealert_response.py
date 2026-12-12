from pathlib import Path
import unittest
from unittest.mock import patch

from tests.hardware import tapealert_response as probe


def page(*parameters):
    body = b"".join(parameters)
    return b"\x12\x00" + len(body).to_bytes(2, "big") + body


def bitmap(data):
    return b"\x00\x00\x03" + bytes([len(data)]) + data


class TapeAlertTests(unittest.TestCase):
    def test_flags_use_device_bit_order(self):
        self.assertEqual(probe.parse_response(page(bitmap(bytes(8)))), [])
        data = bytes.fromhex("8000000001000001")
        self.assertEqual(probe.parse_response(page(b"\x00\x10\x03\x01\x7f", bitmap(data))),
                         ["01h", "28h", "40h"])

    def test_missing_or_malformed_data_never_reports_clear(self):
        for bad in (
            page(), page(bitmap(bytes(7))), page(bitmap(bytes(8)), bitmap(bytes(8))),
            page(b"\x00\x10\x03"), page(b"\x00\x10\x03\x01"),
            page(bitmap(bytes(8)))[:-1], b"\x52" + page(bitmap(bytes(8)))[1:],
        ):
            with self.subTest(raw=bad.hex()), self.assertRaises(ValueError):
                probe.parse_response(bad)

    def test_unverified_identity_never_reads_the_drive(self):
        with patch.object(probe, "observe_drive", side_effect=ValueError("wrong drive")), \
             patch.object(probe.subprocess, "run") as command:
            with self.assertRaisesRegex(ValueError, "wrong drive"):
                probe.collect(Path("/dev/sg5"), "expected")
            command.assert_not_called()

    def test_binding_change_invalidates_readback(self):
        with patch.object(probe, "observe_drive", side_effect=[(Path("a"), 1, 2), (Path("b"), 1, 2)]), \
             patch.object(probe.subprocess, "run"):
            with self.assertRaisesRegex(ValueError, "binding changed"):
                probe.collect(Path("/dev/sg5"), "expected")


if __name__ == "__main__":
    unittest.main()
