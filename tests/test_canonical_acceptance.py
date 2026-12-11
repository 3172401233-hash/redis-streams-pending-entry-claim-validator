import json
import tempfile
import unittest
from pathlib import Path

from redis_streams_pending_entry_claim_validator.acceptance import build_acceptance_report, write_json_report
from redis_streams_pending_entry_claim_validator.scenario import run_canonical_campaign

ROOT = Path(__file__).resolve().parents[1]


class CanonicalCampaignTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.report = run_canonical_campaign()

    def test_canonical_campaign_all_checks_pass(self):
        report = self.report
        failed = [check for check in report["checks"] if not check["passed"]]
        self.assertEqual(failed, [], json.dumps(failed, ensure_ascii=False, indent=2))
        self.assertTrue(report["ok"])
        self.assertGreaterEqual(report["check_count"], 50)

    def test_required_safety_gates_are_true(self):
        gates = self.report["gates"]
        for name in (
            "canonical_checks_passed",
            "zero_confirmed_message_loss",
            "zero_duplicate_business_commits",
            "recovery_within_3000_ms",
            "pending_survives_trim_and_failover",
            "stale_and_foreign_requests_rejected",
            "tenant_and_epoch_isolation",
            "unaffected_group_normal",
            "bounded_memory",
            "legacy_reproduces_failure",
        ):
            self.assertTrue(gates[name], name)

    def test_headline_counts_are_zero_or_exact(self):
        metrics = self.report["metrics"]
        self.assertEqual(metrics["confirmed_loss_count"], 0)
        self.assertEqual(metrics["duplicate_successful_business_commits"], 0)
        self.assertEqual(metrics["valid_ack_receipts"], 25)
        self.assertEqual(metrics["business_commits"], 25)
        self.assertLessEqual(metrics["recovery_resume_latency_ms"], 3000)
        self.assertGreaterEqual(metrics["engine_stats"]["rejected_acks"], 5)

    def test_invariants_and_memory_ledger_pass(self):
        self.assertTrue(self.report["invariants"]["ok"])
        names = {registry["name"] for registry in self.report["memory"]["registries"]}
        self.assertTrue(
            {
                "pending_entries",
                "consumer_states",
                "waiting_claims",
                "redelivery_queue",
                "failover_recovery_records",
            }.issubset(names)
        )

    def test_report_is_json_serializable(self):
        encoded = json.dumps(self.report, ensure_ascii=False)
        self.assertIn("redis-streams", encoded)


class AcceptanceReportTests(unittest.TestCase):
    def test_quick_acceptance_report_and_file_write(self):
        report = build_acceptance_report(quick=True)
        self.assertTrue(report["ok"], report["gates"])
        self.assertTrue(report["gates"]["chaos_matrix_passed"])
        self.assertTrue(report["gates"]["memory_pressure_passed"])
        self.assertTrue(report["gates"]["recovery_benchmark_within_deadline"])
        with tempfile.TemporaryDirectory() as directory:
            path = write_json_report(report, Path(directory) / "acceptance.json")
            loaded = json.loads(path.read_text(encoding="utf-8"))
            self.assertTrue(loaded["ok"])


if __name__ == "__main__":
    unittest.main()
