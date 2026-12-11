"""Explicit hard-capacity pressure checks for the five required state families."""

from __future__ import annotations

from typing import Any, Callable

from .config import Limits
from .engine import SafeStreamsCoordinator
from .errors import CapacityExceeded
from .model import (
    ClaimCandidate,
    ConsumerCredential,
    ConsumerState,
    PendingEntry,
    RecoveryRecord,
    RedeliveryTask,
)


def _fill_map(container: Any, value_factory: Callable[[int], Any], key_prefix: str) -> dict[str, Any]:
    accepted = 0
    rejection: dict[str, Any] | None = None
    for index in range(10_000):
        try:
            container[f"{key_prefix}-{index:04d}"] = value_factory(index)
        except CapacityExceeded as exc:
            rejection = exc.to_dict()
            break
        accepted += 1
    snapshot = container.memory_snapshot()
    passed = (
        rejection is not None
        and accepted > 0
        and container.rejection_count >= 1
        and snapshot["entries"] <= snapshot["max_entries"]
        and snapshot["accounted_bytes"] <= snapshot["max_bytes"]
    )
    return {
        "name": container.name,
        "kind": "map",
        "passed": passed,
        "accepted_before_rejection": accepted,
        "rejection": rejection,
        "snapshot": snapshot,
    }


def _fill_queue(container: Any, value_factory: Callable[[int], Any]) -> dict[str, Any]:
    accepted = 0
    rejection: dict[str, Any] | None = None
    for index in range(10_000):
        try:
            container.push(value_factory(index))
        except CapacityExceeded as exc:
            rejection = exc.to_dict()
            break
        accepted += 1
    snapshot = container.memory_snapshot()
    passed = (
        rejection is not None
        and accepted > 0
        and container.rejection_count >= 1
        and snapshot["entries"] <= snapshot["max_entries"]
        and snapshot["accounted_bytes"] <= snapshot["max_bytes"]
    )
    return {
        "name": container.name,
        "kind": "queue",
        "passed": passed,
        "accepted_before_rejection": accepted,
        "rejection": rejection,
        "snapshot": snapshot,
    }


def run_memory_pressure() -> dict[str, Any]:
    engine = SafeStreamsCoordinator(Limits.pressure())
    cases: list[dict[str, Any]] = []

    cases.append(
        _fill_map(
            engine.pel,
            lambda index: PendingEntry(
                tenant_id="pressure-tenant",
                stream_key="pressure-stream",
                group="pressure-group",
                stream_epoch="pressure-epoch",
                entry_id=f"1765400000{index:03d}-0",
                content={"business_key": f"pressure-order-{index}", "payload": "x" * 24},
                content_digest="a" * 64,
                first_seen_ms=1,
                last_delivery_ms=1,
            ),
            "pel",
        )
    )

    cases.append(
        _fill_map(
            engine.consumers,
            lambda index: ConsumerState(
                credential=ConsumerCredential(
                    credential_id=f"cred-pressure-{index:04d}",
                    tenant_id="pressure-tenant",
                    stream_key="pressure-stream",
                    group="pressure-group",
                    consumer_name="pressure-worker",
                    instance_id=f"inst-{index}",
                    incarnation=f"inc-{index}",
                    fence_epoch=1,
                ),
                registered_at_ms=1,
                last_seen_ms=1,
            ),
            "consumer",
        )
    )

    cases.append(
        _fill_queue(
            engine.claim_waiting,
            lambda index: ClaimCandidate(
                candidate_id=f"candidate-{index:04d}",
                pel_key=f"pel-pressure-{index}",
                tenant_id="pressure-tenant",
                stream_key="pressure-stream",
                group="pressure-group",
                stream_epoch="pressure-epoch",
                entry_id=f"1765400001{index:03d}-0",
                reason="pressure_claim_scan",
                enqueued_at_ms=1,
                idle_ms=10,
            ),
        )
    )

    cases.append(
        _fill_queue(
            engine.redelivery,
            lambda index: RedeliveryTask(
                task_id=f"task-{index:04d}",
                pel_key=f"pel-redelivery-{index}",
                tenant_id="pressure-tenant",
                stream_key="pressure-stream",
                group="pressure-group",
                stream_epoch="pressure-epoch",
                entry_id=f"1765400002{index:03d}-0",
                content={"business_key": f"redelivery-{index}"},
                content_digest="b" * 64,
                reason="worker_failure",
                attempt=1,
                enqueued_at_ms=1,
            ),
        )
    )

    cases.append(
        _fill_map(
            engine.recovery_records,
            lambda index: RecoveryRecord(
                recovery_id=f"recovery-{index:04d}",
                tenant_id="pressure-tenant",
                stream_key="pressure-stream",
                group="pressure-group",
                old_node_id="old-master",
                new_node_id="new-replica",
                failover_epoch=index + 1,
                started_at_ms=1,
                recovered_pel=[
                    {"entry_id": f"1765400003{index:03d}-0", "consumer_name": "w", "delivery_count": 1}
                ],
                authoritative_stream_ids=[],
                completed_at_ms=2,
                status="reconciled",
                actions=[{"type": "existing_pel_retained"}],
            ),
            "recovery",
        )
    )

    report = {
        "suite": "redis-streams-pending-claim-memory-pressure",
        "case_count": len(cases),
        "passed_count": sum(1 for case in cases if case["passed"]),
        "all_passed": all(case["passed"] for case in cases),
        "cases": cases,
        "registry_budget": engine.memory_report(),
    }
    return report
