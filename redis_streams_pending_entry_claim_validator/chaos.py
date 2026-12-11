"""Seeded deterministic chaos matrix for interleaved claim/recovery ordering."""

from __future__ import annotations

import random
from typing import Any

from .config import DEFAULT_SEED
from .engine import SafeStreamsCoordinator
from .errors import ValidatorError
from .verifier import verify_coordinator

BASE_TIME_MS = 1_765_410_000_000


def run_chaos_case(case_index: int, seed: int) -> dict[str, Any]:
    rng = random.Random(seed + case_index * 7919)
    tenant = f"chaos-tenant-{case_index:03d}-{seed}"
    stream = "chaos-events"
    group = "chaos-workers"
    epoch = f"chaos-epoch-{case_index:03d}"
    engine = SafeStreamsCoordinator()
    engine.create_stream(tenant, stream, BASE_TIME_MS + case_index * 100_000, epoch=epoch)
    engine.create_group(tenant, stream, group, BASE_TIME_MS + case_index * 100_000 + 1)

    credentials = [
        engine.register_consumer(
            tenant,
            stream,
            group,
            f"worker-{index}",
            f"inst-chaos-{case_index}-{index}",
            BASE_TIME_MS + case_index * 100_000 + 10 + index,
            incarnation=f"inc-chaos-{case_index}-{index}-1",
        )
        for index in range(3)
    ]
    credential_by_id = {credential.credential_id: credential for credential in credentials}
    finisher = engine.register_consumer(
        tenant,
        stream,
        group,
        "worker-finisher",
        f"inst-finisher-{case_index}",
        BASE_TIME_MS + case_index * 100_000 + 20,
        incarnation=f"inc-finisher-{case_index}",
    )
    credential_by_id[finisher.credential_id] = finisher
    active_credentials: list[Any] = list(credentials) + [finisher]

    entry_count = rng.randint(4, 12)
    entry_ids = [f"176541{case_index:02d}{index:04d}-0" for index in range(1, entry_count + 1)]
    for index, entry_id in enumerate(entry_ids, start=1):
        engine.add_entry(
            tenant,
            stream,
            {
                "tenant_id": tenant,
                "business_key": f"chaos-order-{case_index:03d}-{index:02d}",
                "sequence": str(index),
            },
            BASE_TIME_MS + case_index * 100_000 + 30 + index,
            entry_id=entry_id,
        )

    initial_deliveries = engine.read_new(credentials[0], BASE_TIME_MS + case_index * 100_000 + 100, count=entry_count)
    current: dict[str, Any] = {delivery.entry_id: delivery for delivery in initial_deliveries}
    history: dict[str, list[Any]] = {entry_id: [delivery] for entry_id, delivery in current.items()}
    completed: set[str] = set()
    operations = 0
    rejected_attacks = 0
    replays = 0
    failovers = 0
    clock = BASE_TIME_MS + case_index * 100_000 + 200

    def advance() -> int:
        nonlocal clock, operations
        clock += rng.randint(1, 25)
        operations += 1
        return clock

    def credential_for(delivery: Any) -> Any:
        return credential_by_id.get(delivery.consumer_credential_id, finisher)

    def commit_and_ack(entry_id: str, delivery: Any, now_ms: int) -> None:
        credential = credential_for(delivery)
        business_key = f"chaos-order-{case_index:03d}-{entry_ids.index(entry_id) + 1:02d}"
        execution = engine.execute_business(
            credential, delivery, f"chaos-req-{case_index}-{entry_id}-{delivery.generation_seq}", now_ms,
            business_key=business_key,
        )
        if execution["committed"]:
            pass
        acknowledgement = engine.ack(
            credential, delivery, request_id=f"chaos-ack-{case_index}-{entry_id}-{delivery.generation_seq}", now_ms=now_ms
        )
        if acknowledgement["replayed"]:
            nonlocal replays
            replays += 1
        completed.add(entry_id)
        current.pop(entry_id, None)

    action_count = rng.randint(24, 54)
    for _ in range(action_count):
        if not current:
            break
        action = rng.randrange(8)
        active_ids = list(current.keys())
        entry_id = rng.choice(active_ids)
        delivery = current[entry_id]
        now_ms = advance()

        if action == 0:
            claimant = rng.choice(active_credentials)
            new_delivery = engine.claim(claimant, entry_id, now_ms, request_id=f"chaos-claim-{operations}")
            current[entry_id] = new_delivery
            history[entry_id].append(new_delivery)
        elif action == 1:
            engine.execute_business(
                credential_for(delivery),
                delivery,
                f"chaos-business-{operations}",
                now_ms,
            )
        elif action == 2:
            commit_and_ack(entry_id, delivery, now_ms)
        elif action == 3 and len(history[entry_id]) > 1:
            old_delivery = rng.choice([item for item in history[entry_id] if item.token != delivery.token])
            try:
                engine.ack(
                    credential_for(old_delivery),
                    old_delivery,
                    request_id=f"chaos-stale-{operations}",
                    now_ms=now_ms,
                )
            except ValidatorError:
                rejected_attacks += 1
        elif action == 4:
            engine.report_failure(
                credential_for(delivery), delivery, now_ms, reason="chaos-worker-failure"
            )
            current.pop(entry_id, None)
        elif action == 5 and len(engine.redelivery) > 0:
            drain_credential = rng.choice(active_credentials)
            redelivered = engine.deliver_redelivery(drain_credential, now_ms)
            for new_delivery in redelivered:
                current[new_delivery.entry_id] = new_delivery
                history[new_delivery.entry_id].append(new_delivery)
        elif action == 6 and entry_count > 2:
            cut = rng.randint(1, entry_count - 1)
            engine.trim_stream(tenant, stream, now_ms, min_id=entry_ids[cut])
        else:
            recovery = engine.failover_and_recover(
                tenant_id=tenant,
                stream_key=stream,
                group=group,
                old_node_id=f"chaos-master-{case_index}",
                new_node_id=f"chaos-replica-{case_index}",
                started_at_ms=now_ms,
                completed_at_ms=now_ms + rng.randint(1, 80),
                recovered_pel=[
                    {"entry_id": item, "consumer_name": "worker-0", "delivery_count": 1}
                    for item in entry_ids
                ],
                authoritative_stream_ids=entry_ids,
            )
            failovers += 1
            resume_cred = engine.register_consumer(
                tenant,
                stream,
                group,
                "worker-0",
                f"inst-chaos-resume-{case_index}",
                now_ms + 1,
                incarnation=f"inc-chaos-resume-{case_index}",
            )
            credential_by_id[resume_cred.credential_id] = resume_cred
            active_credentials[:] = [resume_cred]
            resume_at = now_ms + 2
            redelivered = engine.deliver_redelivery(resume_cred, resume_at)
            for new_delivery in redelivered:
                current[new_delivery.entry_id] = new_delivery
                history[new_delivery.entry_id].append(new_delivery)
            engine.note_recovery_resume(recovery.recovery_id, resume_at)
            clock = max(clock, resume_at)

    if len(engine.redelivery) > 0:
        drain_credential = engine.register_consumer(
            tenant,
            stream,
            group,
            f"worker-drain-{case_index}",
            f"inst-drain-{case_index}",
            clock + 1,
            incarnation=f"inc-drain-{case_index}",
        )
        credential_by_id[drain_credential.credential_id] = drain_credential
        redelivered = engine.deliver_redelivery(drain_credential, clock + 1)
        for new_delivery in redelivered:
            current[new_delivery.entry_id] = new_delivery
            history[new_delivery.entry_id].append(new_delivery)

    for entry_id in list(current.keys()):
        delivery = current[entry_id]
        now_ms = clock + 100 + entry_ids.index(entry_id)
        try:
            commit_and_ack(entry_id, delivery, now_ms)
        except ValidatorError:
            resume_cred = engine.register_consumer(
                tenant,
                stream,
                group,
                f"finisher-retry-{case_index}",
                f"inst-finisher-retry-{case_index}",
                now_ms,
                incarnation=f"inc-finisher-retry-{case_index}-{entry_id}",
            )
            redelivered = engine.deliver_redelivery(resume_cred, now_ms + 1)
            if redelivered:
                commit_and_ack(entry_id, redelivered[-1], now_ms + 2)

    invariants = verify_coordinator(engine)
    passed = (
        invariants["ok"]
        and len(engine.business_commits) == entry_count
        and len(engine.ack_receipts) == entry_count
        and len(engine.pel) == 0
    )
    return {
        "case_index": case_index,
        "seed": seed,
        "passed": passed,
        "entry_count": entry_count,
        "operations": operations,
        "rejected_stale_requests": rejected_attacks,
        "replayed_acks": replays,
        "failovers": failovers,
        "business_commits": len(engine.business_commits),
        "ack_receipts": len(engine.ack_receipts),
        "invariant_violations": invariants["violations"],
        "memory": engine.memory_report(include_process_rss=False),
        "stats": dict(engine.stats),
    }


def run_chaos_suite(cases: int = 24, seed: int = DEFAULT_SEED) -> dict[str, Any]:
    case_reports = [run_chaos_case(index, seed) for index in range(cases)]
    all_passed = all(case["passed"] for case in case_reports)
    return {
        "suite": "redis-streams-pending-claim-chaos",
        "seed": seed,
        "case_count": cases,
        "passed_cases": sum(1 for case in case_reports if case["passed"]),
        "failed_cases": sum(1 for case in case_reports if not case["passed"]),
        "total_operations": sum(case["operations"] for case in case_reports),
        "total_rejected_stale_requests": sum(case["rejected_stale_requests"] for case in case_reports),
        "total_failovers": sum(case["failovers"] for case in case_reports),
        "violation_count": sum(len(case["invariant_violations"]) for case in case_reports),
        "all_passed": all_passed,
        "cases": case_reports,
    }
