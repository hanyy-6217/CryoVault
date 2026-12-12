"""The LTFS acceptance fixture refuses unsafe or ambiguous mount inputs."""

from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from tests.poc_s3.tape import Tape


class TapeMountPreflight(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.tape = object.__new__(Tape)
        self.tape.work = Path(scratch.name)
        self.tape.drive = "/dev/sg5"
        self.tape.drive_wwid = "naa.drive"
        self.tape.changer = "/dev/sg4"
        self.tape.barcode = "RC0018L9"
        self.tape.slot = 7
        self.tape.allow_humidity = False
        self.tape.bindings = ((Path("/dev/sg5"), "naa.drive", 1, ("original",)),
                              (Path("/dev/sg4"), "naa.changer", 8, ("original",)))
        self.tape.verify_clear = Mock()
        self.tape.inventory = Mock(return_value="Data Transfer Element 0:Empty\n"
                                               "  Storage Element 7:Full :VolumeTag=RC0018L9")
        self.tape.has_holders = Mock(return_value=False)

    def test_alerts_block_read_and_write_before_any_mount_side_effect(self):
        for read_only in (False, True):
            for alerts in (["23h"], ["24h"], ["20h"]):
                with (self.subTest(read_only=read_only, alerts=alerts),
                      patch("tests.poc_s3.tape.observe_scsi_device", return_value=("original",)),
                      patch("tests.poc_s3.tape.collect", return_value={"alert_codes": alerts}),
                      patch("tests.poc_s3.tape.socket.socket") as socket,
                      patch("tests.poc_s3.tape.subprocess.run") as system_command):
                    with self.assertRaisesRegex(RuntimeError, "non-authorized TapeAlert"):
                        with self.tape.mounted(read_only=read_only):
                            self.fail("unsafe fixture entered the mounted context")
                    socket.assert_not_called()
                    system_command.assert_not_called()
                    self.assertEqual(list(self.tape.work.iterdir()), [])

    def test_scoped_override_never_allows_a_second_flag(self):
        self.tape.allow_humidity = True
        with (patch("tests.poc_s3.tape.observe_scsi_device", return_value=("original",)),
              patch("tests.poc_s3.tape.collect",
                    side_effect=[{"alert_codes": []}, {"alert_codes": ["23h"]},
                                 {"alert_codes": ["23h", "24h"]}])):
            self.tape.verify_drive_health()
            self.tape.verify_drive_health()
            with self.assertRaisesRegex(RuntimeError, "23h, 24h"):
                self.tape.verify_drive_health()

    def test_changed_changer_binding_stops_the_fixture_before_health_collection(self):
        with (patch("tests.poc_s3.tape.observe_scsi_device", side_effect=[("original",), ("changed",)]),
              patch("tests.poc_s3.tape.collect") as collect,
              patch("tests.poc_s3.tape.socket.socket") as socket):
            with self.assertRaisesRegex(RuntimeError, "binding changed for /dev/sg4"):
                with self.tape.mounted(read_only=False):
                    self.fail("fixture tried to mount using a rebound changer")
            collect.assert_not_called()
            socket.assert_not_called()

    def test_invalid_health_read_never_enters_mount(self):
        with (patch("tests.poc_s3.tape.observe_scsi_device", return_value=("original",)),
              patch("tests.poc_s3.tape.collect", side_effect=ValueError("invalid TapeAlert response")),
              patch("tests.poc_s3.tape.socket.socket") as socket):
            with self.assertRaisesRegex(ValueError, "invalid TapeAlert response"):
                with self.tape.mounted(read_only=False):
                    self.fail("ambiguous health permitted mounting")
            socket.assert_not_called()

    def test_new_alert_after_mount_prevents_io_and_runs_existing_cleanup(self):
        self.tape.run = Mock(side_effect=["fuse.ltfs rw", '{"obj_id":"RC0018L9","handling":"MOUNTED"}'])
        self.tape.cleanup = Mock()
        with (patch("tests.poc_s3.tape.observe_scsi_device", return_value=("original",)),
              patch("tests.poc_s3.tape.collect",
                    side_effect=[{"alert_codes": []}, {"alert_codes": ["23h"]}]),
              patch("tests.poc_s3.tape.socket.socket"),
              patch("tests.poc_s3.tape.subprocess.run") as system_command):
            system_command.return_value.stdout = "fuse.ltfs"
            with self.assertRaisesRegex(RuntimeError, "non-authorized TapeAlert"):
                with self.tape.mounted(read_only=False):
                    self.fail("late alert permitted access to the tape")
            self.tape.cleanup.assert_called_once_with(self.tape.work / "write-mount")


if __name__ == "__main__":
    unittest.main()
