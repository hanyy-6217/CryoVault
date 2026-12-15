from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from tests.hardware import drive_element as probe


def descriptor(address=1, serial=b"TESTSERIAL", flags=8):
    return (
        address.to_bytes(2, "big") + bytes([flags]) + bytes(9) + b"\x02\x01\x00\x22"
        + b"IBM     " + b"ULT3580-TD9     " + serial
    )


def page(*descriptors):
    body = b"".join(descriptors)
    return (
        descriptors[0][:2] + len(descriptors).to_bytes(2, "big") + b"\x00"
        + (8 + len(body)).to_bytes(3, "big") + b"\x04\x00\x00\x32\x00"
        + len(body).to_bytes(3, "big") + body
    )


class DriveElementTests(unittest.TestCase):
    def test_exact_element_addresses_and_occupancy(self):
        raw = page(descriptor(), descriptor(9, b"OTHER-0009", flags=9))
        found = probe.parse_elements(raw)
        self.assertEqual(found[1], {"product": "ULT3580-TD9", "drive_serial": "TESTSERIAL", "full": False})
        self.assertTrue(found[9]["full"])

    def test_rejects_incomplete_and_ambiguous_elements(self):
        valid = page(descriptor())
        for invalid in (
            valid[:-1], valid + b"\x00", valid[:1] + b"\x02" + valid[2:],
            valid[:8] + b"\x03" + valid[9:], valid[:28] + b"\x01" + valid[29:],
            page(descriptor(flags=4)), page(descriptor(serial=b"       \x00  ")),
            page(descriptor(), descriptor(1, b"OTHER-0009")), page(descriptor(), descriptor(9)),
        ):
            with self.subTest(raw=invalid.hex()), self.assertRaises(ValueError):
                probe.parse_elements(invalid)

    def test_collect_rechecks_paths_and_computes_exact_match(self):
        with tempfile.TemporaryDirectory() as directory:
            library, tape = Path(directory, "library"), Path(directory, "tape")
            for target, kind, serial in ((library, 8, b"LIBSERIAL"), (tape, 1, b"TESTSERIAL")):
                target.mkdir()
                (target / "vpd_pg80").write_bytes(bytes([kind, 0x80, 0, len(serial)]) + serial)
            (tape / "vendor").write_text("IBM     \n")
            (tape / "model").write_text("ULT3580-TD9     \n")
            library_id, tape_id = (library, 1, 10), (tape, 2, 11)
            args = Path("/dev/sg6"), "lib-wwid", Path("/dev/sg5"), "drive-wwid"
            with patch.object(probe.subprocess, "run") as command, \
                 patch.object(probe, "pin_scsi_node", return_value=nullcontext(55)):
                command.return_value.stdout = page(descriptor())
                with patch.object(probe, "observe_scsi_device", side_effect=[library_id, tape_id] * 2):
                    result = probe.collect(*args)
                self.assertEqual((result["element_address"], result["drive_serial"]), (1, "TESTSERIAL"))
                self.assertIn("--readonly", command.call_args.args[0])
                self.assertIn("/proc/self/fd/55", command.call_args.args[0])
                self.assertEqual(command.call_args.kwargs["pass_fds"], (55,))
                with patch.object(probe, "observe_scsi_device", side_effect=[
                    library_id, tape_id, library_id, (tape, 3, 11),
                ]), self.assertRaisesRegex(ValueError, "binding changed"):
                    probe.collect(*args)
                command.return_value.stdout = page(descriptor(1, b"OTHER-0009"))
                with patch.object(probe, "observe_scsi_device", side_effect=[library_id, tape_id] * 2), \
                     self.assertRaisesRegex(ValueError, "serial is absent"):
                    probe.collect(*args)
                command.reset_mock()
                (tape / "serial").write_text("OTHER-0009\n")
                with patch.object(probe, "observe_scsi_device", side_effect=[library_id, tape_id]), \
                     self.assertRaisesRegex(ValueError, "serial conflicts"):
                    probe.collect(*args)
                command.assert_not_called()


if __name__ == "__main__":
    unittest.main()
from contextlib import nullcontext
