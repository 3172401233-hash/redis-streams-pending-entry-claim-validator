"""Small real wall-clock probe for the in-process failover recovery path."""

from __future__ import annotations

import statistics
import time
from typing import Any

from .config import RECOVERY_DEADLINE_MS
from .engine import SafeStreamsCoordinator


def _quantile(sorted_values: list[float], ratio: float) -> float:
    if not sorted_values:
        return 0.0
    index = min(len(sorted_values) - 1, max(0, int(round(ratio * (len(sorted_values) - 1)))))
    return sorted_values[index]


def run_recovery_benchmark(iterations: int = 300) -> dict[str, Any]:
    iterations = max(1, iterations)
    samples_ms: list[float] = []
    base_time = 1_765_420_000_000

    for index in range(iterations):
        engine = SafeStreamsCoordinator()
        now = base_time + index * 1000
        engine.create_stream("bench-tenant", "bench-stream", now, epoch="bench-epoch")
        engine.create_group("bench-tenant", "bench-stream", "bench-group", now + 1)
        credential = engine.register_consumer(
            "bench-tenant",
            "bench-stream",
            "bench-group",
            "worker-bench",
            f"inst-bench-{index}",
            now + 2,
            incarnation=f"inc-bench-old-{index}",
        )
        engine.add_entry(
            "bench-tenant",
            "bench-stream",
            {"business_key": f"bench-order-{index}", "payload": "x" * 64},
            now + 3,
            entry_id=f"{now}-0",
        )
        delivery = engine.read_new(credential, now + 10, count=1)[0]

        started = time.perf_counter()
        recovery = engine.failover_and_recover(
            tenant_id="bench-tenant",
            stream_key="bench-stream",
            group="bench-group",
            old_node_id="bench-master",
            new_node_id="bench-replica",
            started_at_ms=now + 20,
            completed_at_ms=now + 25,
            recovered_pel=[
                {
                    "entry_id": delivery.entry_id,
                    "consumer_name": "worker-bench",
                    "delivery_count": 1,
                    "content_digest": delivery.content_digest,
                }
            ],
            authoritative_stream_ids=[delivery.entry_id],
        )
        resume_credential = engine.register_consumer(
            "bench-tenant",
            "bench-stream",
            "bench-group",
            "worker-bench",
            f"inst-bench-resume-{index}",
            now + 26,
            incarnation=f"inc-bench-resume-{index}",
        )
        redelivered = engine.deliver_redelivery(resume_credential, now + 30)
        engine.note_recovery_resume(recovery.recovery_id, now + 30)
        elapsed_ms = (time.perf_counter() - started) * 1000.0
        samples_ms.append(elapsed_ms)
        assert len(redelivered) == 1

    ordered = sorted(samples_ms)
    return {
        "suite": "redis-streams-pending-claim-recovery-benchmark",
        "iterations": iterations,
        "min_ms": round(min(samples_ms), 6),
        "mean_ms": round(statistics.fmean(samples_ms), 6),
        "p50_ms": round(_quantile(ordered, 0.50), 6),
        "p95_ms": round(_quantile(ordered, 0.95), 6),
        "p99_ms": round(_quantile(ordered, 0.99), 6),
        "max_ms": round(max(samples_ms), 6),
        "deadline_ms": RECOVERY_DEADLINE_MS,
        "within_deadline": max(samples_ms) <= RECOVERY_DEADLINE_MS,
        "note": (
            "Wall-clock probe of the in-process deterministic state machine; "
            "it validates the 3-second protocol gate but is not a Redis throughput benchmark."
        ),
    }
