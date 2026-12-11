import unittest

from redis_streams_pending_entry_claim_validator.chaos import run_chaos_suite
from redis_streams_pending_entry_claim_validator.pressure import run_memory_pressure


class ChaosAndPressureTests(unittest.TestCase):
    def test_small_chaos_matrix_has_no_violations(self):
        suite = run_chaos_suite(cases=6, seed=82549)
        self.assertTrue(suite["all_passed"], suite["cases"])
        self.assertEqual(suite["failed_cases"], 0)
        self.assertEqual(suite["violation_count"], 0)
        self.assertGreater(suite["total_operations"], 100)
        self.assertGreater(suite["total_rejected_stale_requests"], 0)

    def test_memory_pressure_covers_five_required_families(self):
        report = run_memory_pressure()
        self.assertTrue(report["all_passed"], report["cases"])
        self.assertEqual(report["passed_count"], 5)
        names = {case["name"] for case in report["cases"]}
        self.assertEqual(
            names,
            {
                "pending_entries",
                "consumer_states",
                "waiting_claims",
                "redelivery_queue",
                "failover_recovery_records",
            },
        )
        for case in report["cases"]:
            self.assertIsNotNone(case["rejection"])
            self.assertEqual(case["rejection"]["code"], "memory_capacity_exceeded")


if __name__ == "__main__":
    unittest.main()
