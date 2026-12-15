import unittest

from tests.poc3.fdb_rebuild_probe import availability_during_rebuild, settled_distribution, storage_report
from tests.poc3.fdb_role_probe import Ack


class RebuildEvidenceTest(unittest.TestCase):
    def test_missing_health_or_moving_bytes_do_not_qualify(self):
        healthy = {"healthy": True, "min_replicas_remaining": 3}
        zero = {"in_flight_bytes": 0, "in_queue_bytes": 0}
        cluster = {"database_available": True, "data": {"state": healthy, "moving_data": zero}}
        stores = {"first": 10, "second": 10, "third": 10}
        self.assertTrue(settled_distribution(cluster, stores, tuple(stores), 9))
        for data in ({"state": healthy}, {"state": healthy, "moving_data": zero | {"in_queue_bytes": 1}},
                     {"state": healthy, "moving_data": zero | {"in_flight_bytes": 1}},
                     {"state": healthy | {"min_replicas_remaining": 2}, "moving_data": zero}):
            self.assertFalse(settled_distribution(cluster | {"data": data}, stores, tuple(stores), 9))
        self.assertFalse(settled_distribution({"data": cluster["data"]}, stores, tuple(stores), 9))
        self.assertFalse(settled_distribution(cluster, stores | {"old": 0}, tuple(stores), 9))
        self.assertFalse(settled_distribution(cluster, stores | {"third": 8}, tuple(stores), 9))

    def test_test_storage_is_excluded_and_ack_gap_includes_tail(self):
        cluster = {"processes": {"role": {"address": "storage-a", "roles": [{"role": "storage", "stored_bytes": 10}]},
                                 "shadow": {"address": "storage-b", "roles": [{"role": "storage", "tss": True}]}}}
        self.assertEqual(storage_report(cluster), {"storage-a": 10})
        acks = [Ack(b"old", b"v", 9, 11, 1), Ack(b"during", b"v", 10.5, 12, 1),
                Ack(b"first", b"v", 11, 12.25, 2), Ack(b"last", b"v", 13, 13.5, 1),
                Ack(b"late", b"v", 14, 21, 1)]
        self.assertEqual(availability_during_rebuild(acks, 10, 11, 20),
                         {"first_delay": 2.25, "post_fault_confirmed": 2, "longest_gap": 6.5})
