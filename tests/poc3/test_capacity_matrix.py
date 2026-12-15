import json
from pathlib import Path
import tempfile
import unittest

from tests.poc3.capacity_matrix import matrix, read_inventory, read_sample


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
            ("inconsistent sampled", [raw[0], json.dumps(json.loads(raw[1]) |
                            {"sampled_component_peak_allocated": json.loads(raw[0])["sampled_component_peak_allocated"]}),
                            *raw[2:]]),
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


    def test_candidate_screens_each_role_and_each_domain_loss(self):
        sample = read_sample(SINGLE)
        per_tlog = sample.tlog_component_peak_bytes
        self.assertEqual(sample.storage_component_peak_bytes, 16_885_256_192)
        self.assertEqual(per_tlog, 871_243_776)
        nodes = [
            {"node": domain, "domain": domain, "storage_bytes": 300_000_000_000,
             "tlog_bytes": 2_000_000_000, "usable_bytes": 302_000_000_000}
            for domain in ("a", "b", "c", "d")
        ]
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "inventory.json"

            def screen(nodes):
                path.write_text(json.dumps(nodes))
                result = matrix(sample, copies=3, reserve_percent=30, domains=4,
                                inventory=read_inventory(path), tlog_peak=per_tlog)
                self.assertEqual(result["tiers"][0]["acceptance"], "NOT_RUN")
                return result["tiers"][0]["candidate_capacity_screen"]

            self.assertTrue(screen(nodes)["capacity_screen_passed"])
            # Aggregate Storage capacity remains large, but the surviving
            # smaller domain cannot fit a complete replica's share.
            uneven = [*nodes[:3], nodes[3] | {"storage_bytes": 100_000_000_000}]
            disk_limited = screen(uneven)
            self.assertFalse(disk_limited["capacity_screen_passed"])
            self.assertGreater(disk_limited["loss_of_domain"]["a"]["storage_shortfall_bytes"], 0)
            self.assertEqual(disk_limited["loss_of_domain"]["d"]["storage_shortfall_bytes"], 0)
            self.assertEqual(disk_limited["loss_of_domain"]["a"]["tlog_domain_shortfall"], 0)

            # A TLog replica must fit on a node. Splitting the equivalent
            # aggregate bytes across two undersized nodes cannot place one.
            split = [*nodes[:3], nodes[3] | {"tlog_bytes": 1_000_000_000},
                     nodes[3] | {"node": "d2", "storage_bytes": 0, "tlog_bytes": 1_000_000_000}]
            log_limited = screen(split)
            self.assertFalse(log_limited["capacity_screen_passed"])
            self.assertEqual(log_limited["loss_of_domain"]["a"]["storage_shortfall_bytes"], 0)
            self.assertEqual(log_limited["loss_of_domain"]["a"]["tlog_domain_shortfall"], 1)
            self.assertEqual(log_limited["loss_of_domain"]["d"]["tlog_domain_shortfall"], 0)
            with self.assertRaisesRegex(ValueError, "TLog budget"):
                matrix(sample, copies=3, reserve_percent=30, domains=4,
                       inventory=read_inventory(path), tlog_peak=per_tlog - 1)

            path.write_text(json.dumps([nodes[0], nodes[0]]))
            with self.assertRaisesRegex(ValueError, "duplicate node"):
                read_inventory(path)
            path.write_text(json.dumps([nodes[0] | {"usable_bytes": 301_000_000_000}]))
            with self.assertRaisesRegex(ValueError, "role disk allocation"):
                read_inventory(path)


if __name__ == "__main__":
    unittest.main()
