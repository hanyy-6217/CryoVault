import json
from pathlib import Path
import tempfile
import unittest

from tests.poc3.capacity_matrix import matrix, read_sample


EVIDENCE = Path(__file__).resolve().parents[2] / "docs" / "development" / "evidence"
SINGLE = EVIDENCE / "node99-capacity-ten-million-full-6bd9bde-20261215.jsonl"
MULTIPLE = EVIDENCE / "node94-capacity-million-multi-full-bde7176-20261215.jsonl"


class CapacityMatrixTest(unittest.TestCase):
    def test_sample_scope_and_one_domain_reserve(self):
        for path, keys, peak in (
            (SINGLE, 130_000_000, 17_756_561_408),
            (MULTIPLE, 55_000_000, 7_540_776_960),
        ):
            with self.subTest(path=path):
                sample = read_sample(path)
                self.assertEqual((sample.keys, sample.allocated_peak_bytes), (keys, peak))
                result = matrix(sample, copies=3, reserve_percent=30, domains=4)
                self.assertEqual([r["acceptance"] for r in result["tiers"]], ["NOT_RUN"] * 4)
                for row in result["tiers"]:
                    self.assertGreaterEqual(70 * 3 * row["capacity_bytes_per_equal_domain"],
                                            100 * 3 * row["single_copy_peak_bytes"])
                    self.assertEqual(row["pre_loss_capacity_bytes"], 4 * row["capacity_bytes_per_equal_domain"])
        with self.assertRaisesRegex(ValueError, "spare fault domain"):
            matrix(read_sample(SINGLE), copies=3, reserve_percent=30, domains=3)

    def test_rejects_incomplete_or_mismatched_evidence(self):
        raw = SINGLE.read_text().splitlines()
        mutations = (
            ("full readback", raw[:-1]),
            ("observation window", [*raw[:-2], json.dumps(json.loads(raw[-2]) |
                                                          {"storage_steady_window": False}), raw[-1]]),
            ("does not match", [*raw[:-1], json.dumps(json.loads(raw[-1]) | {"keys": 127})]),
            ("single profile", [*raw[:-1], json.dumps(json.loads(raw[-1]) | {"chunks": 2})]),
        )
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "report.jsonl"
            for error, rows in mutations:
                with self.subTest(error=error):
                    path.write_text("\n".join(rows) + "\n")
                    with self.assertRaisesRegex(ValueError, error):
                        read_sample(path)


if __name__ == "__main__":
    unittest.main()
