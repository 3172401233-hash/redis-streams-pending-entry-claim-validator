"""Canonical interleaving campaign for the pending-entry claim incident."""

from __future__ import annotations

import time
from dataclasses import asdict, is_dataclass
from typing import Any, Callable

from .config import DEFAULT_SEED, DEFAULT_LIMITS, RECOVERY_DEADLINE_MS, Limits
from .engine import SafeStreamsCoordinator
from .errors import ValidatorError
from .legacy import LegacyStreamsCampaign
from .verifier import verify_coordinator

SEED = DEFAULT_SEED
BASE_TIME_MS = 1_765_400_000_000
TENANT_A = "tenant-a-82549"
TENANT_BILLING = "tenant-billing-82549"
TENANT_REUSE = "tenant-b-reuse-82549"
ORDERS_STREAM = "orders-events"
BILLING_STREAM = "billing-events"
ORDERS_GROUP = "orders-workers"
BILLING_GROUP = "billing-workers"
ORDERS_EPOCH = "epoch-a-orders-82549-v1"
BILLING_EPOCH = "epoch-billing-82549-v1"
REUSE_EPOCH = "epoch-tenant-b-reuse-82549"
TRIMMED_ID = "1765400000500-0"
E1 = "1765400001000-0"
E2 = "1765400001100-0"
E3 = "1765400001200-0"
E4 = "1765400001300-0"
E5 = "1765400001500-0"
E6 = "1765400001600-0"
E7 = "1765400001700-0"


def at(offset_ms: int) -> int:
    return BASE_TIME_MS + offset_ms


def jsonable(value: Any) -> Any:
    if hasattr(value, "to_binding") and callable(value.to_binding):
        return value.to_binding()
    if is_dataclass(value):
        return jsonable(asdict(value))
    if isinstance(value, dict):
        return {str(key): jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [jsonable(item) for item in value]
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return repr(value)


class CheckCollector:
    def __init__(self) -> None:
        self.checks: list[dict[str, Any]] = []
        self.rejections: list[dict[str, Any]] = []

    def add(self, check_id: str, title: str, passed: bool, **evidence: Any) -> bool:
        record = {
            "id": check_id,
            "title": title,
            "passed": bool(passed),
            "evidence": jsonable(evidence),
        }
        self.checks.append(record)
        return bool(passed)

    def reject(
        self,
        check_id: str,
        title: str,
        operation: Callable[[], Any],
        expected_code: str,
        **evidence: Any,
    ) -> tuple[Any, ValidatorError | None]:
        try:
            result = operation()
        except ValidatorError as exc:
            passed = exc.code == expected_code
            record = {
                "id": check_id,
                "title": title,
                "passed": passed,
                "expected_code": expected_code,
                "actual_code": exc.code,
                "message": str(exc),
                "details": jsonable(exc.details),
                "evidence": jsonable(evidence),
            }
            self.checks.append(record)
            self.rejections.append(record)
            return None, exc
        record = {
            "id": check_id,
            "title": title,
            "passed": False,
            "expected_code": expected_code,
            "actual_code": None,
            "message": "operation unexpectedly succeeded",
            "evidence": jsonable({"result": result, **evidence}),
        }
        self.checks.append(record)
        return result, None


def _ack_records(engine: SafeStreamsCoordinator, tenant: str, stream: str, entry_id: str) -> list[dict[str, Any]]:
    return [
        receipt.delivery
        for receipt in engine.ack_receipts.values()
        if receipt.delivery["tenant_id"] == tenant
        and receipt.delivery["stream_key"] == stream
        and receipt.delivery["entry_id"] == entry_id
    ]


def run_canonical_campaign(
    profile: str = "standard",
    seed: int = SEED,
    limits: Limits | None = None,
) -> dict[str, Any]:
    """Run the deterministic safe campaign and compare it with the legacy bug."""
    checks = CheckCollector()
    engine = SafeStreamsCoordinator(limits or DEFAULT_LIMITS)
    legacy_report = LegacyStreamsCampaign().run()

    engine.create_stream(TENANT_A, ORDERS_STREAM, at(0), epoch=ORDERS_EPOCH)
    engine.create_stream(TENANT_BILLING, BILLING_STREAM, at(0), epoch=BILLING_EPOCH)
    engine.create_group(TENANT_A, ORDERS_STREAM, ORDERS_GROUP, at(1))
    engine.create_group(TENANT_BILLING, BILLING_STREAM, BILLING_GROUP, at(1))
    billing_cred = engine.register_consumer(
        TENANT_BILLING,
        BILLING_STREAM,
        BILLING_GROUP,
        "billing-worker-01",
        "inst-billing-82549",
        at(10),
        incarnation="inc-billing-1-82549",
    )

    for index in range(1, 17):
        engine.add_entry(
            TENANT_BILLING,
            BILLING_STREAM,
            {
                "tenant_id": TENANT_BILLING,
                "business_key": f"billing-invoice-{index:03d}-82549",
                "line": str(index),
            },
            at(30 + index),
            entry_id=f"1765400002{index:03d}-0",
        )

    billing_first = engine.read_new(billing_cred, at(80), count=8)
    for index, delivery in enumerate(billing_first, start=1):
        execution = engine.execute_business(
            billing_cred, delivery, f"req-billing-{index:02d}", at(90 + index)
        )
        acknowledgement = engine.ack(
            billing_cred,
            delivery,
            request_id=f"ack-billing-{index:02d}",
            now_ms=at(100 + index),
        )
        checks.add(
            f"billing-before-{index:02d}",
            f"Unaffected billing entry {index} commits and acks before incident",
            execution["committed"] and acknowledgement["acknowledged"],
            entry_id=delivery.entry_id,
        )

    order_entries = [
        (TRIMMED_ID, "order-trimmed-82549", 20),
        (E1, "order-1001-82549", 21),
        (E2, "order-1002-82549", 22),
        (E3, "order-1003-82549", 23),
        (E4, "order-1004-82549", 24),
    ]
    for entry_id, business_key, offset in order_entries:
        engine.add_entry(
            TENANT_A,
            ORDERS_STREAM,
            {"tenant_id": TENANT_A, "business_key": business_key, "amount": "100"},
            at(offset),
            entry_id=entry_id,
        )

    old_cred = engine.register_consumer(
        TENANT_A,
        ORDERS_STREAM,
        ORDERS_GROUP,
        "worker-orders",
        "inst-old-82549",
        at(40),
        incarnation="inc-old-gen1-82549",
    )
    initial = {
        delivery.entry_id: delivery
        for delivery in engine.read_new(old_cred, at(100), count=5)
    }
    checks.add(
        "initial-delivery-generation-binding",
        "Initial PEL deliveries bind generation 1, delivery count 1 and exact content",
        len(initial) == 5
        and all(
            delivery.generation_seq == 1
            and delivery.delivery_count == 1
            and delivery.consumer_credential_id == old_cred.credential_id
            for delivery in initial.values()
        ),
        entry_ids=sorted(initial),
    )

    for entry_id, label in ((E3, "e3"), (E4, "e4")):
        delivery = initial[entry_id]
        execution = engine.execute_business(
            old_cred, delivery, f"req-{label}-82549", at(150)
        )
        acknowledgement = engine.ack(
            old_cred,
            delivery,
            request_id=f"ack-{label}-82549",
            now_ms=at(160),
        )
        checks.add(
            f"normal-ack-{label}",
            f"Normal consumer completes {entry_id} once",
            execution["committed"]
            and acknowledgement["acknowledged"]
            and not acknowledgement["replayed"],
        )

    e1_new_cred = engine.register_consumer(
        TENANT_A,
        ORDERS_STREAM,
        ORDERS_GROUP,
        "worker-e1-new",
        "inst-e1-new-82549",
        at(280),
        incarnation="inc-e1-new-1-82549",
    )
    d1_new = engine.claim(
        e1_new_cred,
        E1,
        at(300),
        min_idle_ms=100,
        request_id="claim-e1-82549",
    )
    checks.add(
        "xclaim-e1-new-generation",
        "XCLAIM E1 atomically creates generation 2 for the new consumer",
        d1_new.generation_seq == 2
        and d1_new.delivery_count == 2
        and d1_new.consumer_credential_id == e1_new_cred.credential_id
        and d1_new.token != initial[E1].token,
        old_token=initial[E1].token,
        new_token=d1_new.token,
    )

    claim_a_cred = engine.register_consumer(
        TENANT_A,
        ORDERS_STREAM,
        ORDERS_GROUP,
        "worker-claim-a",
        "inst-claim-a-82549",
        at(340),
        incarnation="inc-claim-a-1-82549",
    )
    d2_a = engine.claim(claim_a_cred, E2, at(350), request_id="claim-e2-a")
    e2_a_execution = engine.execute_business(
        claim_a_cred, d2_a, "req-e2-a-82549", at(360)
    )
    checks.add(
        "e2-first-claim-commits",
        "First E2 claim generation performs one business commit before takeover",
        e2_a_execution["committed"] is True,
        token=d2_a.token,
        business_key=e2_a_execution["business_key"],
    )

    claim_b_cred = engine.register_consumer(
        TENANT_A,
        ORDERS_STREAM,
        ORDERS_GROUP,
        "worker-claim-b",
        "inst-claim-b-82549",
        at(390),
        incarnation="inc-claim-b-1-82549",
    )
    d2_b = engine.claim(claim_b_cred, E2, at(400), request_id="claim-e2-b")
    e2_b_execution = engine.execute_business(
        claim_b_cred, d2_b, "req-e2-b-82549", at(410)
    )
    checks.add(
        "e2-second-claim-duplicate-blocked",
        "Second E2 claim gets a new generation but duplicate business effect is blocked",
        d2_b.generation_seq == 3
        and d2_b.delivery_count == 3
        and e2_b_execution["committed"] is False
        and e2_b_execution["replayed"] is True
        and e2_b_execution["commit"].token == d2_a.token,
        first_token=d2_a.token,
        second_token=d2_b.token,
    )

    checks.reject(
        "stale-e2-a-ack-rejected",
        "Claim A's late generation-2 ack cannot complete generation 3",
        lambda: engine.ack(
            claim_a_cred,
            d2_a,
            request_id="ack-e2-a-late",
            now_ms=at(420),
        ),
        "stale_delivery_generation",
    )
    e2_b_ack = engine.ack(
        claim_b_cred, d2_b, request_id="ack-e2-b", now_ms=at(430)
    )
    e2_b_dup = engine.ack(
        claim_b_cred, d2_b, request_id="ack-e2-b-retry", now_ms=at(435)
    )
    checks.add(
        "e2-current-generation-ack-once",
        "Current E2 generation has one valid ack and retries replay receipt",
        e2_b_ack["acknowledged"]
        and not e2_b_ack["replayed"]
        and e2_b_dup["replayed"] is True,
        valid_token=d2_b.token,
        replay_token=e2_b_dup["receipt"].token,
    )

    e1_execution = engine.execute_business(
        e1_new_cred, d1_new, "req-e1-new-82549", at(450)
    )
    checks.add(
        "e1-new-worker-commits",
        "Current E1 worker commits after XCLAIM takeover",
        e1_execution["committed"] is True,
        token=d1_new.token,
    )
    checks.reject(
        "old-e1-ack-after-claim-rejected",
        "Recovered old consumer cannot ack the E1 generation now held by new worker",
        lambda: engine.ack(
            old_cred,
            initial[E1],
            request_id="ack-e1-old-late",
            now_ms=at(480),
        ),
        "stale_delivery_generation",
    )

    restart_cred = engine.register_consumer(
        TENANT_A,
        ORDERS_STREAM,
        ORDERS_GROUP,
        "worker-orders",
        "inst-restart-82549",
        at(490),
        incarnation="inc-restart-gen2-82549",
    )
    checks.add(
        "consumer-name-reuse-replaces-incarnation",
        "Reusing consumer name after restart creates a new active incarnation",
        engine.consumers[old_cred.credential_id].status == "replaced"
        and restart_cred.fence_epoch == old_cred.fence_epoch
        and engine.group_infos[restart_cred.scope_key].current_owner_by_name[
            "worker-orders"
        ]
        == restart_cred.credential_id,
        old_credential=old_cred.credential_id,
        new_credential=restart_cred.credential_id,
    )

    e1_ack = engine.ack(
        e1_new_cred, d1_new, request_id="ack-e1-new", now_ms=at(520)
    )
    e1_dup = engine.ack(
        e1_new_cred, d1_new, request_id="ack-e1-new-retry", now_ms=at(525)
    )
    checks.add(
        "e1-new-ack-and-replay",
        "New E1 generation is acknowledged exactly once; retry is idempotent",
        e1_ack["acknowledged"]
        and not e1_ack["replayed"]
        and e1_dup["replayed"] is True,
    )
    checks.reject(
        "restarted-old-credential-claim-fenced",
        "Old process credential cannot claim after same-name restart",
        lambda: engine.claim(old_cred, E1, at(530)),
        "consumer_incarnation_replaced",
    )
    checks.reject(
        "restarted-old-credential-delete-fenced",
        "Old process credential cannot delete a delivery after incarnation replacement",
        lambda: engine.xdel(old_cred, E1, at(535)),
        "consumer_incarnation_replaced",
    )

    trim_result = engine.trim_stream(
        TENANT_A, ORDERS_STREAM, at(580), min_id=E1
    )
    trimmed_pel_key = (
        f"{TENANT_A}\x1f{ORDERS_STREAM}\x1f{ORDERS_GROUP}"
        f"\x1f{ORDERS_EPOCH}\x1f{TRIMMED_ID}"
    )
    pending_trimmed = engine.pel[trimmed_pel_key]
    trimmed_stream_key = (
        f"{TENANT_A}\x1f{ORDERS_STREAM}\x1f{ORDERS_EPOCH}\x1f{TRIMMED_ID}"
    )
    checks.add(
        "trim-removes-old-entry",
        "XTRIM removes the older stream entry before the MINID boundary",
        [item["entry_id"] for item in trim_result["removed"]] == [TRIMMED_ID]
        and trimmed_stream_key not in engine.entries,
        trim=trim_result,
    )
    checks.add(
        "trim-preserves-pending-snapshot",
        "Trim does not delete the pending T entry or its immutable content snapshot",
        pending_trimmed.trimmed_from_stream is True
        and pending_trimmed.content_digest
        == pending_trimmed.current.content_digest
        and pending_trimmed.content["business_key"] == "order-trimmed-82549",
        pel_key=trimmed_pel_key,
        digest=pending_trimmed.content_digest,
    )

    failover_wall_started = time.perf_counter()
    recovery = engine.failover_and_recover(
        tenant_id=TENANT_A,
        stream_key=ORDERS_STREAM,
        group=ORDERS_GROUP,
        old_node_id="redis-master-a-82549",
        new_node_id="redis-replica-a-82549",
        started_at_ms=at(600),
        completed_at_ms=at(650),
        recovered_pel=[
            {
                "entry_id": TRIMMED_ID,
                "consumer_name": "worker-orders",
                "delivery_count": 1,
                "content_digest": "divergent-recovered-digest-82549",
                "fields": dict(pending_trimmed.content),
            },
            {"entry_id": E1, "consumer_name": "worker-orders", "delivery_count": 1},
            {"entry_id": E2, "consumer_name": "worker-claim-a", "delivery_count": 2},
        ],
        authoritative_stream_ids=[E1, E2, E3, E4],
    )
    failover_wall_ms = (time.perf_counter() - failover_wall_started) * 1000.0
    a_group = engine.group_infos[recovery.tenant_id + "\x1f" + ORDERS_STREAM + "\x1f" + ORDERS_GROUP]
    billing_group = engine.group_infos[
        TENANT_BILLING + "\x1f" + BILLING_STREAM + "\x1f" + BILLING_GROUP
    ]
    actions_by_entry = {
        action["entry_id"]: action
        for action in recovery.actions
        if "entry_id" in action
    }
    checks.add(
        "failover-epoch-fences-a-group",
        "Failover increments the orders group fence epoch and fences old consumers",
        a_group.fence_epoch == 2
        and engine.consumers[old_cred.credential_id].status == "fenced"
        and engine.consumers[restart_cred.credential_id].status == "fenced"
        and recovery.failover_epoch == 2,
        fence_epoch=a_group.fence_epoch,
    )
    checks.add(
        "unaffected-group-epoch-unchanged",
        "Billing group is isolated from the orders failover fence",
        billing_group.fence_epoch == 1
        and engine.consumers[billing_cred.credential_id].status == "active"
        and not any(record.tenant_id == TENANT_BILLING for record in engine.recovery_records.values()),
    )
    checks.add(
        "recovery-record-reconciled",
        "Divergent replica PEL is recorded and reconciled to a terminal state",
        recovery.status == "reconciled"
        and len(recovery.actions) >= 3
        and recovery.recovery_id in engine.recovery_records,
        recovery_id=recovery.recovery_id,
        action_count=len(recovery.actions),
        conflict_count=len(recovery.conflicts),
    )
    checks.add(
        "recovery-retains-trimmed-pel",
        "Recovered trimmed T remains bound to the coordinator PEL and redelivery queue",
        actions_by_entry[TRIMMED_ID]["type"] == "existing_pel_retained"
        and len(engine.redelivery) == 1
        and engine.redelivery.peek().entry_id == TRIMMED_ID,
    )
    checks.add(
        "recovery-does-not-resurrect-acked",
        "Stale recovered E1/E2 PEL records do not resurrect completed generations",
        actions_by_entry[E1]["type"] == "completed_pel_not_resurrected"
        and actions_by_entry[E2]["type"] == "completed_pel_not_resurrected"
        and engine.pel.get(
            f"{TENANT_A}\x1f{ORDERS_STREAM}\x1f{ORDERS_GROUP}\x1f{ORDERS_EPOCH}\x1f{E1}"
        )
        is None,
    )
    checks.add(
        "recovery-digest-conflict-keeps-authority",
        "A divergent recovered digest is quarantined as a conflict without replacing content",
        len(recovery.conflicts) == 1
        and recovery.conflicts[0]["type"]
        == "content_digest_mismatch"
        and recovery.conflicts[0]["authoritative_digest"]
        == pending_trimmed.content_digest,
        conflicts=recovery.conflicts,
        authoritative_digest=pending_trimmed.content_digest,
    )

    billing_second = engine.read_new(billing_cred, at(660), count=4)
    for index, delivery in enumerate(billing_second, start=9):
        engine.execute_business(
            billing_cred, delivery, f"req-billing-{index:02d}", at(670 + index)
        )
        engine.ack(
            billing_cred,
            delivery,
            request_id=f"ack-billing-{index:02d}",
            now_ms=at(680 + index),
        )
    checks.add(
        "billing-continues-during-failover",
        "Billing processes B9-B12 while orders recovery is underway",
        len(billing_second) == 4
        and all(
            len(_ack_records(engine, TENANT_BILLING, BILLING_STREAM, delivery.entry_id)) == 1
            for delivery in billing_second
        ),
    )

    checks.reject(
        "old-recovered-trimmed-ack-fenced",
        "Old consumer cannot acknowledge the pre-failover T generation after promotion",
        lambda: engine.ack(
            old_cred,
            initial[TRIMMED_ID],
            request_id="ack-trimmed-old",
            now_ms=at(700),
        ),
        "consumer_failover_epoch_fenced",
    )
    checks.reject(
        "old-recovered-trimmed-claim-fenced",
        "Old consumer cannot claim T after the failover epoch fence",
        lambda: engine.claim(old_cred, TRIMMED_ID, at(710)),
        "consumer_failover_epoch_fenced",
    )
    checks.reject(
        "old-recovered-trimmed-delete-fenced",
        "Old consumer cannot delete retained T after failover",
        lambda: engine.xdel(old_cred, TRIMMED_ID, at(720)),
        "consumer_failover_epoch_fenced",
    )

    resume_cred = engine.register_consumer(
        TENANT_A,
        ORDERS_STREAM,
        ORDERS_GROUP,
        "worker-orders",
        "inst-resume-82549",
        at(750),
        incarnation="inc-resume-failover-gen3-82549",
    )
    redelivered_trimmed = engine.deliver_redelivery(resume_cred, at(900))
    d_t_new = redelivered_trimmed[0]
    engine.note_recovery_resume(recovery.recovery_id, at(900))
    checks.add(
        "recovery-resume-within-deadline",
        "Consumption resumes 300 logical ms after failover and wall reconciliation is fast",
        recovery.resume_latency_ms == 300
        and recovery.resume_latency_ms <= RECOVERY_DEADLINE_MS
        and failover_wall_ms <= RECOVERY_DEADLINE_MS,
        resume_latency_ms=recovery.resume_latency_ms,
        deadline_ms=RECOVERY_DEADLINE_MS,
        failover_wall_ms=round(failover_wall_ms, 4),
    )
    checks.add(
        "trimmed-entry-new-generation",
        "T is redelivered as a new generation to the post-failover consumer",
        len(redelivered_trimmed) == 1
        and d_t_new.generation_seq == 2
        and d_t_new.delivery_count == 2
        and d_t_new.consumer_credential_id == resume_cred.credential_id
        and d_t_new.token != initial[TRIMMED_ID].token
        and d_t_new.content_digest == pending_trimmed.content_digest,
        old_token=initial[TRIMMED_ID].token,
        new_token=d_t_new.token,
    )
    t_execution = engine.execute_business(
        resume_cred, d_t_new, "req-order-trimmed-resume", at(950)
    )
    t_ack = engine.ack(
        resume_cred, d_t_new, request_id="ack-trimmed-resume", now_ms=at(960)
    )
    checks.reject(
        "old-trimmed-ack-retry-still-fenced",
        "A delayed old T ack after current completion remains fenced",
        lambda: engine.ack(
            old_cred,
            initial[TRIMMED_ID],
            request_id="ack-trimmed-old-retry",
            now_ms=at(970),
        ),
        "consumer_failover_epoch_fenced",
    )
    t_dup = engine.ack(
        resume_cred, d_t_new, request_id="ack-trimmed-resume-retry", now_ms=at(980)
    )
    checks.add(
        "trimmed-entry-completed-once",
        "Trimmed pending T is committed and acknowledged by the current generation exactly once",
        t_execution["committed"]
        and t_ack["acknowledged"]
        and not t_ack["replayed"]
        and t_dup["replayed"] is True,
        business_key=t_execution["business_key"],
        commit_token=t_execution["commit"].token,
    )

    engine.create_stream(
        TENANT_REUSE, ORDERS_STREAM, at(1000), epoch=REUSE_EPOCH
    )
    engine.create_group(TENANT_REUSE, ORDERS_STREAM, ORDERS_GROUP, at(1010))
    reuse_cred = engine.register_consumer(
        TENANT_REUSE,
        ORDERS_STREAM,
        ORDERS_GROUP,
        "worker-orders",
        "inst-tenant-b-82549",
        at(1020),
        incarnation="inc-tenant-b-reuse-1",
    )
    engine.add_entry(
        TENANT_REUSE,
        ORDERS_STREAM,
        {
            "tenant_id": TENANT_REUSE,
            "business_key": "order-reuse-b-82549",
            "content": "different-tenant-content",
        },
        at(1030),
        entry_id=TRIMMED_ID,
    )
    reuse_delivery = engine.read_new(reuse_cred, at(1040), count=1)[0]
    checks.add(
        "tenant-reuse-creates-separate-binding",
        "Another tenant may reuse entry ID and consumer name but gets a separate epoch scope",
        reuse_delivery.entry_id == TRIMMED_ID
        and reuse_delivery.tenant_id == TENANT_REUSE
        and reuse_delivery.stream_epoch == REUSE_EPOCH
        and reuse_delivery.consumer_name == "worker-orders"
        and reuse_delivery.token != d_t_new.token,
        reuse_token=reuse_delivery.token,
    )
    checks.reject(
        "cross-tenant-ack-scope-rejected",
        "A valid tenant-A consumer cannot acknowledge tenant-B's reused delivery",
        lambda: engine.ack(
            resume_cred,
            reuse_delivery,
            request_id="cross-tenant-ack-attack",
            now_ms=at(1050),
        ),
        "tenant_stream_scope_mismatch",
    )
    reuse_execution = engine.execute_business(
        reuse_cred, reuse_delivery, "req-tenant-b-reuse", at(1060)
    )
    reuse_ack = engine.ack(
        reuse_cred,
        reuse_delivery,
        request_id="ack-tenant-b-reuse",
        now_ms=at(1070),
    )
    checks.add(
        "tenant-reuse-message-completed-isolated",
        "Tenant B's reused entry commits and acks without touching tenant A",
        reuse_execution["committed"]
        and reuse_ack["acknowledged"]
        and len(_ack_records(engine, TENANT_REUSE, ORDERS_STREAM, TRIMMED_ID)) == 1
        and len(_ack_records(engine, TENANT_A, ORDERS_STREAM, TRIMMED_ID)) == 1,
    )

    for entry_id, business_key, offset in (
        (E5, "order-1005-82549", 1080),
        (E6, "order-1006-82549", 1090),
        (E7, "order-1007-82549", 1100),
    ):
        engine.add_entry(
            TENANT_A,
            ORDERS_STREAM,
            {"tenant_id": TENANT_A, "business_key": business_key},
            at(offset),
            entry_id=entry_id,
        )
    later = {
        delivery.entry_id: delivery
        for delivery in engine.read_new(resume_cred, at(1120), count=3)
    }
    for entry_id, request_id, execute_at, ack_at in (
        (E5, "req-e5", 1130, 1131),
        (E6, "req-e6", 1132, 1133),
    ):
        delivery = later[entry_id]
        engine.execute_business(resume_cred, delivery, request_id, at(execute_at))
        engine.ack(resume_cred, delivery, request_id=f"ack-{request_id}", now_ms=at(ack_at))
    checks.add(
        "post-recovery-new-entries-consumed",
        "New entries after failover are delivered and acknowledged",
        all(
            len(_ack_records(engine, TENANT_A, ORDERS_STREAM, entry_id)) == 1
            for entry_id in (E5, E6)
        ),
    )

    engine.enqueue_claim_candidate(
        resume_cred, E7, at(1140), reason="stalled_pel_scan"
    )
    checks.add(
        "waiting-claim-queue-has-bound",
        "Waiting claim queue accepts a bounded candidate",
        len(engine.claim_waiting) == 1,
        queue_snapshot=engine.claim_waiting.memory_snapshot(),
    )
    d_e7_queued = engine.claim_next_candidate(resume_cred, at(1150))
    e7_execution = engine.execute_business(
        resume_cred, d_e7_queued, "req-e7-queue", at(1160)
    )
    e7_ack = engine.ack(
        resume_cred, d_e7_queued, request_id="ack-e7-queue", now_ms=at(1161)
    )
    checks.add(
        "waiting-claim-drained-safely",
        "Queued candidate is claimed through a new generation and completed once",
        len(engine.claim_waiting) == 0
        and d_e7_queued.generation_seq == 2
        and e7_execution["committed"]
        and e7_ack["acknowledged"],
    )

    billing_last = engine.read_new(billing_cred, at(1170), count=4)
    for index, delivery in enumerate(billing_last, start=13):
        engine.execute_business(
            billing_cred, delivery, f"req-billing-{index:02d}", at(1180 + index)
        )
        engine.ack(
            billing_cred,
            delivery,
            request_id=f"ack-billing-{index:02d}",
            now_ms=at(1190 + index),
        )
    checks.add(
        "billing-all-16-consumed",
        "Unaffected billing group consumes all 16 entries with its original fence epoch",
        len(billing_last) == 4
        and all(
            len(_ack_records(engine, TENANT_BILLING, BILLING_STREAM, f"1765400002{index:03d}-0"))
            == 1
            for index in range(1, 17)
        )
        and billing_group.fence_epoch == 1,
    )

    invariants = verify_coordinator(engine)
    expected_a_entries = [TRIMMED_ID, E1, E2, E3, E4, E5, E6, E7]
    ack_counts = {
        entry_id: len(_ack_records(engine, TENANT_A, ORDERS_STREAM, entry_id))
        for entry_id in expected_a_entries
    }
    billing_ack_count = sum(
        len(_ack_records(engine, TENANT_BILLING, BILLING_STREAM, f"1765400002{index:03d}-0"))
        for index in range(1, 17)
    )
    reuse_ack_count = len(_ack_records(engine, TENANT_REUSE, ORDERS_STREAM, TRIMMED_ID))
    confirmed_loss_count = sum(count != 1 for count in ack_counts.values()) + (
        0 if billing_ack_count == 16 else 1
    ) + (0 if reuse_ack_count == 1 else 1)
    duplicate_successful_commits = 0
    for commit in engine.business_commits.values():
        if engine.business_commits.get(commit.commit_key) is not commit:
            duplicate_successful_commits += 1

    required_memory_names = {
        "pending_entries",
        "consumer_states",
        "waiting_claims",
        "redelivery_queue",
        "failover_recovery_records",
    }
    memory = engine.memory_report()
    memory_names = {item["name"] for item in memory["registries"]}
    checks.add(
        "global-invariants-pass",
        "All binding, fencing, receipt, recovery and memory invariants hold",
        invariants["ok"],
        violations=invariants["violations"],
    )
    checks.add(
        "all-expected-entries-one-valid-ack",
        "Every A, billing and reused-tenant entry has exactly one valid acknowledgement",
        all(count == 1 for count in ack_counts.values())
        and billing_ack_count == 16
        and reuse_ack_count == 1
        and len(engine.ack_receipts) == 25,
        ack_counts=ack_counts,
        billing_ack_count=billing_ack_count,
        reuse_ack_count=reuse_ack_count,
        receipt_count=len(engine.ack_receipts),
    )
    checks.add(
        "zero-confirmed-loss",
        "No confirmed message is lost during trim, failover, restart or ID reuse",
        confirmed_loss_count == 0,
        confirmed_loss_count=confirmed_loss_count,
    )
    checks.add(
        "zero-duplicate-business-commits",
        "Business effect ledger has one committed record per stable tenant-scoped key",
        len(engine.business_commits) == 25
        and duplicate_successful_commits == 0
        and engine.stats["duplicate_business_attempts_blocked"] == 1,
        business_commit_count=len(engine.business_commits),
        blocked_duplicate_attempts=engine.stats["duplicate_business_attempts_blocked"],
    )
    checks.add(
        "memory-containers-bounded",
        "All five required state containers and auxiliary registries enforce real caps",
        required_memory_names.issubset(memory_names)
        and all(
            item["entries"] <= item["max_entries"]
            and item["accounted_bytes"] <= item["max_bytes"]
            for item in memory["registries"]
        ),
        required=sorted(required_memory_names),
        memory=memory,
    )
    checks.add(
        "legacy-negative-control-reproduces-incident",
        "The identity-only legacy engine reproduces stale acks and duplicate execution",
        legacy_report["reproduces_incident"]
        and legacy_report["stale_ack_accepted_count"] >= 2
        and legacy_report["business_effect_count"] >= 5
        and legacy_report["trimmed_pending_ack_count"] == 1
        and legacy_report["cross_tenant_misack_count"] == 1,
        legacy_summary={
            key: legacy_report[key]
            for key in (
                "reproduces_incident",
                "violation_count",
                "violation_codes",
                "business_effect_count",
                "duplicate_business_keys",
                "stale_ack_accepted_count",
                "trimmed_pending_ack_count",
                "cross_tenant_misack_count",
            )
        },
    )

    gates = {
        "canonical_checks_passed": all(check["passed"] for check in checks.checks),
        "zero_confirmed_message_loss": confirmed_loss_count == 0,
        "zero_duplicate_business_commits": len(engine.business_commits) == 25,
        "recovery_within_3000_ms": recovery.resume_latency_ms <= RECOVERY_DEADLINE_MS
        and failover_wall_ms <= RECOVERY_DEADLINE_MS,
        "pending_survives_trim_and_failover": len(ack_counts) == 8
        and all(count == 1 for count in ack_counts.values()),
        "stale_and_foreign_requests_rejected": engine.stats["rejected_acks"] >= 5
        and len(checks.rejections) >= 8,
        "tenant_and_epoch_isolation": reuse_ack_count == 1
        and engine.business_commits.get(
            f"{TENANT_A}\x1f{ORDERS_STREAM}\x1f{ORDERS_EPOCH}\x1forder-trimmed-82549"
        )
        is not None
        and engine.business_commits.get(
            f"{TENANT_REUSE}\x1f{ORDERS_STREAM}\x1f{REUSE_EPOCH}\x1forder-reuse-b-82549"
        )
        is not None,
        "unaffected_group_normal": billing_ack_count == 16
        and billing_group.fence_epoch == 1,
        "bounded_memory": invariants["ok"] and required_memory_names.issubset(memory_names),
        "legacy_reproduces_failure": legacy_report["reproduces_incident"],
    }
    return {
        "ok": all(gates.values()),
        "task": "redis-streams-pending-entry-claim-validator",
        "profile": profile,
        "seed": seed,
        "check_count": len(checks.checks),
        "passed_check_count": sum(1 for check in checks.checks if check["passed"]),
        "checks": checks.checks,
        "rejection_count": len(checks.rejections),
        "rejections": checks.rejections,
        "gates": gates,
        "metrics": {
            "expected_entries": 25,
            "valid_ack_receipts": len(engine.ack_receipts),
            "business_commits": len(engine.business_commits),
            "confirmed_loss_count": confirmed_loss_count,
            "duplicate_successful_business_commits": duplicate_successful_commits,
            "blocked_duplicate_business_attempts": engine.stats[
                "duplicate_business_attempts_blocked"
            ],
            "recovery_resume_latency_ms": recovery.resume_latency_ms,
            "recovery_deadline_ms": RECOVERY_DEADLINE_MS,
            "failover_wall_ms": round(failover_wall_ms, 6),
            "orders_ack_counts": ack_counts,
            "billing_ack_count": billing_ack_count,
            "reuse_ack_count": reuse_ack_count,
            "engine_stats": dict(engine.stats),
        },
        "invariants": invariants,
        "memory": memory,
        "legacy": legacy_report,
        "timeline": list(engine.events),
    }
