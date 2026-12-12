from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from tests.poc3.fdb_zone_probe import check_server_options, recovery_events, stop_zone


class ZoneTraceTests(unittest.TestCase):
    def test_rejected_server_knob_invalidates_the_trial(self):
        with TemporaryDirectory() as directory:
            home = Path(directory)
            stderr = home / "stderr.log"
            process = SimpleNamespace(home=home)
            stderr.write_bytes(b"")
            check_server_options([process])
            stderr.write_bytes(b"WARNING: Invalid value '2.0' for knob option 'failure_detection_delay'\n")
            with self.assertRaisesRegex(AssertionError, "unapplied FDB server option"):
                check_server_options([process])

    def test_only_original_events_from_the_fault_window_are_reported(self):
        with TemporaryDirectory() as directory:
            home = Path(directory)
            (home / "logs").mkdir()
            (home / "logs" / "trace-older.xml").write_text(
                '<Event Type="MasterRecoveryState" Time="95.2" Status="before" />\n'
                '<Event Type="MasterRecoveryState" Time="100.4" ID="abc" Status="reading_coordinated_state" />\n'
                '<Event Type="MasterRecoveryState" Time="100.4" ID="abc" TrackLatestType="Rolled" />\n'
                '<Event Type="MasterRecoveryState" Time="100.5" Status='
            )
            (home / "logs" / "trace-newer.xml").write_text(
                '<Event Type="MasterRecoveryDuration" Time="102.4" ID="abc" RecoveryDuration="0.174" />\n'
                '<Event Type="MasterRecoveryAvailable" Time="106.1" ID="def" />\n'
            )
            process = SimpleNamespace(home=home, node=2)
            self.assertEqual(recovery_events([process], 100, 105), [
                {"offset_s": 0.4, "zone": 2, "kind": "MasterRecoveryState", "trace_id": "abc",
                 "status": "reading_coordinated_state"},
                {"offset_s": 2.4, "zone": 2, "kind": "MasterRecoveryDuration", "trace_id": "abc",
                 "recovery_duration_s": 0.174},
            ])

    def test_group_is_signalled_before_waiting_for_any_exit(self):
        first, second = Mock(), Mock()
        first.poll.return_value = second.poll.return_value = None
        first.wait.side_effect = lambda **_: second.kill.assert_called_once_with()
        group = [SimpleNamespace(server=first), SimpleNamespace(server=second)]
        stop_zone(group)
        first.kill.assert_called_once_with()
        second.wait.assert_called_once()

    def test_missing_role_aborts_before_signalling_other_processes(self):
        live, exited = Mock(), Mock()
        live.poll.return_value = None
        exited.poll.return_value = 0
        with self.assertRaises(AssertionError):
            stop_zone([SimpleNamespace(server=live), SimpleNamespace(server=exited)])
        live.kill.assert_not_called()
