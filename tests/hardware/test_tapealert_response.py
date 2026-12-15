from contextlib import nullcontext, redirect_stderr, redirect_stdout
from io import StringIO
import os
from pathlib import Path
import stat
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from tests.hardware import tapealert_response as probe


def page(*parameters):
    body = b"".join(parameters)
    return b"\x12\x00" + len(body).to_bytes(2, "big") + body


def bitmap(data):
    return b"\x00\x00\x03" + bytes([len(data)]) + data


def environment_page(*entries):
    parameters = b"".join(code.to_bytes(2, "big") + bytes([0x40, len(data)]) + data for code, data in entries)
    return b"\x4d\x01" + len(parameters).to_bytes(2, "big") + parameters


def reading(current):
    return bytes([0, current]) + bytes(6)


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
             patch.object(probe, "pin_scsi_node", return_value=nullcontext(55)), \
             patch.object(probe.subprocess, "run"):
            with self.assertRaisesRegex(ValueError, "binding changed"):
                probe.collect(Path("/dev/sg5"), "expected")

    def test_same_address_recreation_invalidates_readback(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            device = Path("/dev/sg99")
            generic = root / device.name
            generic.mkdir()
            target = root / "1:0:2:0"
            replacement = root / "staged"
            for directory in (target, replacement):
                directory.mkdir()
                (directory / "type").write_text("1")
                (directory / "wwid").write_text("naa.fixture")
            (generic / "device").symlink_to(target)
            (generic / "dev").write_text("21:99")
            device_stat = SimpleNamespace(st_mode=stat.S_IFCHR, st_rdev=os.makedev(21, 99),
                                          st_ino=5, st_dev=6)
            real_lstat = Path.lstat

            def lstat(path):
                return device_stat if path == device else real_lstat(path)

            def change_directory(*args, **kwargs):
                target.rename(root / "old")
                replacement.rename(target)
                return SimpleNamespace(stdout=page(bitmap(bytes(8))))

            with patch.object(probe, "SCSI_GENERIC_CLASS", root), patch.object(Path, "lstat", lstat), \
                 patch.object(probe, "pin_scsi_node", return_value=nullcontext(55)), \
                 patch.object(probe.subprocess, "run", side_effect=change_directory) as command:
                with self.assertRaisesRegex(ValueError, "binding changed"):
                    probe.collect(device, "naa.fixture")
                command.assert_called_once()

    def test_environment_uses_sensor_codes_and_signed_temperature(self):
        raw = environment_page((0x0100, reading(5)), (0x0010, reading(77)), (0x9000, b"extra"),
                               (0x0000, reading(0xFB)), (0x0002, reading(0x80)))
        self.assertEqual(probe.parse_environment(raw), {
            "deck_temperature_c": -5,
            "deck_relative_humidity_pct": 5,
            "component_temperatures_c": {"0010h": 77, "0002h": None},
        })
        self.assertIsNone(probe.parse_environment(environment_page((0x0100, reading(0xFF))))["deck_relative_humidity_pct"])
        self.assertIsNone(probe.parse_environment(environment_page((0x0010, reading(77))))["deck_temperature_c"])
        self.assertEqual(probe.parse_environment(environment_page((0x0100, reading(0))))["deck_relative_humidity_pct"], 0)

    def test_environment_rejects_wrong_response_and_reserved_humidity(self):
        valid = environment_page((0x0100, reading(5)))
        for bad in (valid[:-1], b"\x0d" + valid[1:], b"\x4d\x00" + valid[2:],
                    environment_page((0x0100, b"\x00\x05")),
                    environment_page((0x0100, reading(5)), (0x0100, reading(6))),
                    environment_page((0x0100, reading(101)))):
            with self.subTest(raw=bad.hex()), self.assertRaises(ValueError):
                probe.parse_environment(bad)

    def test_environment_is_opt_in_and_requires_the_same_identity_after_both_reads(self):
        alert = SimpleNamespace(stdout=page(bitmap(bytes(8))))
        environment = SimpleNamespace(stdout=environment_page((0x0100, reading(5))))
        original = (Path("1:2:3:4"), 5, 6)
        other = (Path("5:6:7:8"), 9, 10)
        device = Path("/dev/sg5")
        with patch.object(probe, "observe_drive", return_value=original), \
             patch.object(probe, "pin_scsi_node", return_value=nullcontext(55)), \
             patch.object(probe.subprocess, "run", return_value=alert) as command:
            self.assertNotIn("environment", probe.collect(device, "expected"))
            command.assert_called_once()
        with patch.object(probe, "observe_drive", return_value=original), \
             patch.object(probe, "pin_scsi_node", return_value=nullcontext(55)), \
             patch.object(probe.subprocess, "run", side_effect=[alert, environment]) as command:
            result = probe.collect(device, "expected", environment=True)
            self.assertEqual(result["environment"]["deck_relative_humidity_pct"], 5)
            self.assertEqual(command.call_count, 2)
            self.assertIn("--readonly", command.call_args.args[0])
            self.assertIn("--page=0x0d,0x01", command.call_args.args[0])
            for call in command.call_args_list:
                self.assertEqual(call.args[0][-1], "/proc/self/fd/55")
                self.assertEqual(call.kwargs["pass_fds"], (55,))
        with patch.object(probe, "observe_drive", side_effect=[original, original, other]), \
             patch.object(probe, "pin_scsi_node", return_value=nullcontext(55)), \
             patch.object(probe.subprocess, "run", side_effect=[alert, environment]):
            with self.assertRaisesRegex(ValueError, "binding changed"):
                probe.collect(device, "expected", environment=True)

    def test_opened_node_must_match_the_observed_character_device(self):
        node = Path("/dev/null")
        info = node.stat()
        binding = (Path("fixture"), info.st_dev, info.st_ino, info.st_rdev, 1, 2)
        with probe.pin_scsi_node(node, binding) as fd:
            self.assertTrue(os.path.samestat(info, os.fstat(fd)))
            self.assertFalse(os.get_inheritable(fd))
        with self.assertRaises(OSError):
            os.fstat(fd)
        stale = (binding[0], info.st_dev, info.st_ino + 1, info.st_rdev, 1, 2)
        with patch.object(probe, "observe_drive", return_value=stale), patch.object(probe.subprocess, "run") as command:
            with self.assertRaisesRegex(ValueError, "opened device does not match"):
                probe.collect(node, "fixture")
            command.assert_not_called()

    def test_prometheus_retains_zero_flags_and_omits_missing_sensors(self):
        report = {
            "device": "/dev/sg5",
            "wwid": "naa.test-drive",
            "scsi_address": "1:2:3:4",
            "alert_codes": ["23h"],
            "observed_at": "2026-01-01T00:00:00+00:00",
            "environment": {
                "deck_temperature_c": None,
                "deck_relative_humidity_pct": 0,
                "component_temperatures_c": {"0010h": -3, "0020h": None},
            },
        }
        output = probe.prometheus(report)
        self.assertEqual(sum(line.startswith("cryovault_tape_alert_active{") for line in output.splitlines()), 64)
        self.assertIn('cryovault_tape_alert_active{wwid="naa.test-drive",code="23h"} 1', output)
        self.assertIn('cryovault_tape_alert_active{wwid="naa.test-drive",code="24h"} 0', output)
        self.assertIn('cryovault_tape_deck_relative_humidity_percent{wwid="naa.test-drive"} 0', output)
        self.assertIn('cryovault_tape_component_temperature_celsius{wwid="naa.test-drive",code="0010h"} -3', output)
        self.assertIn('cryovault_tape_health_observed_timestamp_seconds{wwid="naa.test-drive"} 1767225600', output)
        for missing in ("cryovault_tape_deck_temperature_celsius", "0020h", "/dev/sg5", "1:2:3:4"):
            self.assertNotIn(missing, output)

    def test_prometheus_cli_emits_no_metrics_for_failed_collection(self):
        argv = ["tapealert_response.py", "/dev/sg5", "expected", "--format", "prometheus", "--environment"]
        output, error = StringIO(), StringIO()
        with patch.object(probe.sys, "argv", argv), redirect_stdout(output), redirect_stderr(error), \
             patch.object(probe, "collect", side_effect=ValueError("binding changed")) as collect:
            self.assertEqual(probe.main(), 1)
            collect.assert_called_once_with(Path("/dev/sg5"), "expected", environment=True)
        self.assertEqual(output.getvalue(), "")
        self.assertIn("binding changed", error.getvalue())


if __name__ == "__main__":
    unittest.main()
