import unittest

from feature_rollout_cohort_validator.bounded import BoundedMap, BoundedQueue, deep_size
from feature_rollout_cohort_validator.errors import CapacityExceeded


class BoundedContainerTests(unittest.TestCase):
    def test_map_enforces_entry_hard_limit(self) -> None:
        registry = BoundedMap("test-map", max_entries=2, max_bytes=100_000)
        registry.put("a", {"value": 1})
        registry.put("b", {"value": 2})

        with self.assertRaises(CapacityExceeded):
            registry.put("c", {"value": 3})

        self.assertEqual(len(registry), 2)
        self.assertEqual(registry.rejected, 1)
        self.assertTrue(registry.snapshot()["within_limits"])

    def test_map_enforces_byte_hard_limit(self) -> None:
        registry = BoundedMap("test-bytes", max_entries=100, max_bytes=128)
        with self.assertRaises(CapacityExceeded):
            registry.put("large", "x" * 1_000)
        self.assertEqual(len(registry), 0)
        self.assertEqual(registry.rejected, 1)

    def test_lru_overflow_evicts_oldest(self) -> None:
        registry = BoundedMap("lru-map", max_entries=2, max_bytes=100_000, overflow="lru")
        registry.put("a", 1)
        registry.put("b", 2)
        registry.get("a")
        registry.put("c", 3)

        self.assertNotIn("b", registry)
        self.assertIn("a", registry)
        self.assertIn("c", registry)
        self.assertEqual(registry.evicted, 1)

    def test_queue_enforces_item_limit_and_fifo_drain(self) -> None:
        queue = BoundedQueue("test-queue", max_items=2, max_bytes=100_000)
        queue.put("first")
        queue.put("second")

        with self.assertRaises(CapacityExceeded):
            queue.put("third")

        self.assertEqual(queue.total_rejected, 1)
        self.assertEqual(queue.get(), "first")
        self.assertEqual(queue.get(), "second")
        self.assertEqual(queue.total_completed, 2)
        self.assertTrue(queue.snapshot()["within_limits"])

    def test_deep_size_counts_nested_graph(self) -> None:
        self.assertGreater(deep_size({"a": ["x", "y"], "b": {"c": 1}}), 0)


if __name__ == "__main__":
    unittest.main()
