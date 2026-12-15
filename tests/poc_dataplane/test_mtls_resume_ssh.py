import unittest
from unittest.mock import patch

from tests.poc_dataplane.mtls_resume_ssh import clock_window


class ClockWindowTest(unittest.TestCase):
    @patch("tests.poc_dataplane.mtls_resume_ssh.socket.gethostname", return_value="local-lab")
    def test_bound_remote_second_at_both_round_trip_extremes(self, _hostname):
        with (patch("tests.poc_dataplane.mtls_resume_ssh.ssh_output", return_value=b"remote-lab\n955\n"),
              patch("tests.poc_dataplane.mtls_resume_ssh.time.time", side_effect=[1000.2, 1000.6])):
            name, offset, validity = clock_window("lab")
        self.assertEqual(name, "remote-lab")
        self.assertEqual(tuple(round(value, 1) for value in offset), (-45.6, -44.2))
        self.assertEqual(validity, ("-not_before", "19700101001140Z", "-not_after", "19700101011640Z"))

        for time_samples, remote_seconds in (((1000.0, 1010.0), 1120),
                                             ((1000.0, 1010.0), 889),
                                             ((1010.0, 1000.0), 1005)):
            with self.subTest(times=time_samples, remote=remote_seconds):
                with (patch("tests.poc_dataplane.mtls_resume_ssh.ssh_output",
                            return_value=f"remote-lab\n{remote_seconds}\n".encode()),
                      patch("tests.poc_dataplane.mtls_resume_ssh.time.time", side_effect=time_samples)):
                    with self.assertRaisesRegex(ValueError, "two minutes"):
                        clock_window("lab")


if __name__ == "__main__":
    unittest.main()
