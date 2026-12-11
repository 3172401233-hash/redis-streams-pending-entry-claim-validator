import threading
import unittest

from redis_streams_pending_entry_claim_validator.engine import SafeStreamsCoordinator
from redis_streams_pending_entry_claim_validator.errors import (
    ConsumerFencedError,
    ScopeMismatchError,
    StaleDeliveryError,
)
from redis_streams_pending_entry_claim_validator.verifier import verify_coordinator


class EngineProtocolTests(unittest.TestCase):
    def setUp(self):
        self.engine = SafeStreamsCoordinator()
        self.now = 1_765_400_000_000

    def build_single_entry(
        self,
        *,
        tenant="tenant-a",
        stream="orders",
        group="workers",
        epoch="epoch-1",
        entry_id="1765400000500-0",
        business_key="order-1",
        consumer_name="worker-old",
        incarnation="inc-old",
    ):
        engine = self.engine
        engine.create_stream(tenant, stream, self.now, epoch=epoch)
        engine.create_group(tenant, stream, group, self.now + 1)
        credential = engine.register_consumer(
            tenant,
            stream,
            group,
            consumer_name,
            f"inst-{consumer_name}",
            self.now + 2,
            incarnation=incarnation,
        )
        engine.add_entry(
            tenant,
            stream,
            {"business_key": business_key, "tenant_id": tenant},
            self.now + 3,
            entry_id=entry_id,
        )
        delivery = engine.read_new(credential, self.now + 10, count=1)[0]
        return credential, delivery

    def test_claim_generation_fences_late_ack_and_allows_one_completion(self):
        old_credential, old_delivery = self.build_single_entry()
        new_credential = self.engine.register_consumer(
            "tenant-a", "orders", "workers", "worker-new", "inst-new", self.now + 20,
            incarnation="inc-new",
        )
        new_delivery = self.engine.claim(
            new_credential, old_delivery.entry_id, self.now + 100, min_idle_ms=50
        )
        self.assertEqual(new_delivery.generation_seq, 2)
        self.assertNotEqual(old_delivery.token, new_delivery.token)

        with self.assertRaises(StaleDeliveryError):
            self.engine.ack(old_credential, old_delivery, now_ms=self.now + 110)
        with self.assertRaises(StaleDeliveryError):
            self.engine.execute_business(
                old_credential, old_delivery, "late-old-request", self.now + 111
            )

        execution = self.engine.execute_business(
            new_credential, new_delivery, "new-request", self.now + 120
        )
        acknowledgement = self.engine.ack(
            new_credential, new_delivery, request_id="ack-new", now_ms=self.now + 121
        )
        replay = self.engine.ack(
            new_credential, new_delivery, request_id="ack-new-retry", now_ms=self.now + 122
        )

        self.assertTrue(execution["committed"])
        self.assertFalse(acknowledgement["replayed"])
        self.assertTrue(replay["replayed"])
        self.assertEqual(len(self.engine.business_commits), 1)
        self.assertEqual(len(self.engine.ack_receipts), 1)
        self.assertTrue(verify_coordinator(self.engine)["ok"])

    def test_trim_and_failover_preserve_pending_until_new_generation_acks(self):
        old_credential, old_delivery = self.build_single_entry()
        self.engine.add_entry(
            "tenant-a",
            "orders",
            {"business_key": "order-2"},
            self.now + 4,
            entry_id="1765400001000-0",
        )
        trim = self.engine.trim_stream(
            "tenant-a", "orders", self.now + 50, min_id="1765400001000-0"
        )
        self.assertEqual([item["entry_id"] for item in trim["removed"]], [old_delivery.entry_id])
        self.assertNotIn(
            f"tenant-a\x1forders\x1fepoch-1\x1f{old_delivery.entry_id}",
            self.engine.entries,
        )
        self.assertIn(old_delivery.pel_key, self.engine.pel)

        recovery = self.engine.failover_and_recover(
            tenant_id="tenant-a",
            stream_key="orders",
            group="workers",
            old_node_id="master-old",
            new_node_id="replica-new",
            started_at_ms=self.now + 100,
            completed_at_ms=self.now + 120,
            recovered_pel=[
                {
                    "entry_id": old_delivery.entry_id,
                    "consumer_name": "worker-old",
                    "delivery_count": 1,
                    "content_digest": old_delivery.content_digest,
                }
            ],
            authoritative_stream_ids=[],
        )
        self.assertEqual(recovery.status, "reconciled")
        with self.assertRaises(ConsumerFencedError):
            self.engine.ack(old_credential, old_delivery, now_ms=self.now + 130)

        resume_credential = self.engine.register_consumer(
            "tenant-a",
            "orders",
            "workers",
            "worker-old",
            "inst-resume",
            self.now + 140,
            incarnation="inc-resume",
        )
        redelivered = self.engine.deliver_redelivery(resume_credential, self.now + 150)
        new_delivery = redelivered[0]
        self.assertEqual(new_delivery.generation_seq, 2)
        self.assertEqual(new_delivery.content_digest, old_delivery.content_digest)
        self.engine.execute_business(
            resume_credential, new_delivery, "trimmed-resume-request", self.now + 160
        )
        acknowledgement = self.engine.ack(
            resume_credential, new_delivery, request_id="trimmed-ack", now_ms=self.now + 161
        )
        self.assertTrue(acknowledgement["acknowledged"])
        self.assertEqual(len(self.engine.ack_receipts), 1)
        self.assertEqual(self.engine.stats["rejected_acks"], 1)
        self.assertTrue(verify_coordinator(self.engine)["ok"])

    def test_tenant_and_reused_entry_id_are_scoped(self):
        tenant_a_cred, delivery_a = self.build_single_entry(
            tenant="tenant-a", business_key="shared-order"
        )
        tenant_b_cred, delivery_b = self.build_single_entry(
            tenant="tenant-b",
            stream="orders",
            group="workers",
            epoch="epoch-b",
            entry_id="1765400000500-0",
            business_key="shared-order",
            consumer_name="worker-old",
            incarnation="inc-b",
        )
        self.assertEqual(delivery_a.entry_id, delivery_b.entry_id)
        with self.assertRaises(ScopeMismatchError):
            self.engine.ack(tenant_a_cred, delivery_b, now_ms=self.now + 200)

        self.engine.execute_business(tenant_b_cred, delivery_b, "tenant-b-request", self.now + 210)
        self.engine.ack(tenant_b_cred, delivery_b, request_id="tenant-b-ack", now_ms=self.now + 211)
        self.engine.execute_business(tenant_a_cred, delivery_a, "tenant-a-request", self.now + 220)
        self.engine.ack(tenant_a_cred, delivery_a, request_id="tenant-a-ack", now_ms=self.now + 221)
        self.assertEqual(len(self.engine.business_commits), 2)
        self.assertEqual(len(self.engine.ack_receipts), 2)
        self.assertTrue(verify_coordinator(self.engine)["ok"])

    def test_same_consumer_name_restart_replaces_old_incarnation(self):
        old_credential, old_delivery = self.build_single_entry()
        restart_credential = self.engine.register_consumer(
            "tenant-a",
            "orders",
            "workers",
            "worker-old",
            "inst-restart",
            self.now + 30,
            incarnation="inc-restart",
        )
        self.assertEqual(self.engine.consumers[old_credential.credential_id].status, "replaced")
        with self.assertRaises(ConsumerFencedError):
            self.engine.ack(old_credential, old_delivery, now_ms=self.now + 40)
        new_delivery = self.engine.claim(
            restart_credential, old_delivery.entry_id, self.now + 50
        )
        self.assertEqual(new_delivery.consumer_credential_id, restart_credential.credential_id)
        self.engine.ack(
            restart_credential, new_delivery, request_id="restart-ack", now_ms=self.now + 60
        )
        self.assertTrue(verify_coordinator(self.engine)["ok"])

    def test_concurrent_claims_serialize_to_one_current_generation(self):
        _, initial_delivery = self.build_single_entry()
        barrier = threading.Barrier(8)
        errors: list[Exception] = []

        def claim_worker(index: int) -> None:
            credential = self.engine.register_consumer(
                "tenant-a",
                "orders",
                "workers",
                f"concurrent-worker-{index}",
                f"inst-concurrent-{index}",
                self.now + 100 + index,
                incarnation=f"inc-concurrent-{index}",
            )
            barrier.wait()
            try:
                self.engine.claim(
                    credential,
                    initial_delivery.entry_id,
                    self.now + 300,
                )
            except Exception as exc:  # pragma: no cover - concurrency diagnostic
                errors.append(exc)

        threads = [threading.Thread(target=claim_worker, args=(index,)) for index in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertEqual(errors, [])
        pending = next(iter(self.engine.pel.values()))
        current = pending.current
        current_credential = self.engine.consumers[current.consumer_credential_id].credential
        execution = self.engine.execute_business(
            current_credential, current, "concurrent-business", self.now + 300
        )
        acknowledgement = self.engine.ack(
            current_credential, current, request_id="concurrent-ack", now_ms=self.now + 301
        )
        self.assertTrue(execution["committed"])
        self.assertTrue(acknowledgement["acknowledged"])
        self.assertEqual(len(self.engine.business_commits), 1)
        self.assertEqual(len(self.engine.ack_receipts), 1)
        self.assertTrue(verify_coordinator(self.engine)["ok"])


if __name__ == "__main__":
    unittest.main()
