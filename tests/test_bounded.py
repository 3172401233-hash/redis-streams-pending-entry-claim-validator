import unittest

from redis_streams_pending_entry_claim_validator.bounded import BoundedMap, BoundedQueue, BoundedRing
from redis_streams_pending_entry_claim_validator.errors import CapacityExceeded


class BoundedContainerTests(unittest.TestCase):
    def test_map_enforces_entry_count(self):
        container = BoundedMap("test-map", max_entries=2, max_bytes=10_000)
        container["a"] = {"value": 1}
        container["b"] = {"value": 2}
        with self.assertRaises(CapacityExceeded):
            container["c"] = {"value": 3}
        self.assertEqual(set(container), {"a", "b"})
        self.assertEqual(container.rejection_count, 1)

    def test_map_enforces_byte_budget_without_partial_write(self):
        container = BoundedMap("byte-map", max_entries=100, max_bytes=64)
        with self.assertRaises(CapacityExceeded):
            container["large"] = "x" * 1_000
        self.assertNotIn("large", container)
        self.assertEqual(container.accounted_bytes, 0)

    def test_queue_fifo_and_capacity(self):
        queue = BoundedQueue("test-queue", max_items=2, max_bytes=10_000)
        queue.push({"id": 1})
        queue.push({"id": 2})
        self.assertEqual(queue.pop()["id"], 1)
        queue.push({"id": 3})
        with self.assertRaises(CapacityExceeded):
            queue.push({"id": 4, "padding": "x" * 10_000})
        self.assertEqual(len(queue), 2)

    def test_ring_evicts_oldest_under_both_limits(self):
        ring = BoundedRing("test-ring", max_items=3, max_bytes=10_000)
        for index in range(10):
            ring.append({"seq": index})
        self.assertLessEqual(len(ring), 3)
        self.assertGreater(ring.eviction_count, 0)
        snapshot = ring.memory_snapshot()
        self.assertLessEqual(snapshot["accounted_bytes"], snapshot["max_bytes"])


if __name__ == "__main__":
    unittest.main()
