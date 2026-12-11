import unittest

from redis_streams_pending_entry_claim_validator.legacy import LegacyStreamsCampaign


class LegacyNegativeControlTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.report = LegacyStreamsCampaign().run()

    def test_legacy_reproduces_full_incident_family(self):
        report = self.report
        self.assertTrue(report["reproduces_incident"])
        self.assertGreaterEqual(report["stale_ack_accepted_count"], 2)
        self.assertEqual(report["trimmed_pending_ack_count"], 1)
        self.assertEqual(report["cross_tenant_misack_count"], 1)

    def test_legacy_duplicates_business_execution_for_repeated_claim(self):
        duplicate = self.report["duplicate_business_keys"]["order-1002-82549"]
        self.assertEqual(duplicate["occurrences"], 2)
        self.assertEqual(
            duplicate["requests"],
            ["legacy-e2-a", "legacy-e2-b"],
        )

    def test_legacy_violation_codes_cover_required_failure_modes(self):
        codes = set(self.report["violation_codes"])
        self.assertIn("stale_ack_accepted", codes)
        self.assertIn("trimmed_pending_ack", codes)
        self.assertIn("cross_tenant_identity_misack", codes)


if __name__ == "__main__":
    unittest.main()
