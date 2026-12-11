"""Independent invariant checks for a completed safe campaign."""

from __future__ import annotations

from typing import Any


def verify_coordinator(engine: Any) -> dict[str, Any]:
    violations: list[dict[str, Any]] = []
    active_tokens: dict[str, str] = {}
    active_consumer_bindings: dict[str, str] = {}

    for pending in engine.pel.values():
        if pending.state == "active":
            current = pending.current
            if current is None:
                violations.append(
                    {
                        "code": "active_pel_without_generation",
                        "pel_key": pending.key,
                    }
                )
                continue
            if current.pel_key != pending.key:
                violations.append(
                    {
                        "code": "delivery_pel_key_mismatch",
                        "pel_key": pending.key,
                        "delivery_pel_key": current.pel_key,
                    }
                )
            if current.token in active_tokens:
                violations.append(
                    {
                        "code": "duplicate_active_generation_token",
                        "token": current.token,
                        "first_pel": active_tokens[current.token],
                        "second_pel": pending.key,
                    }
                )
            active_tokens[current.token] = pending.key

            binding_key = current.consumer_credential_id
            if binding_key in active_consumer_bindings:
                violations.append(
                    {
                        "code": "consumer_has_multiple_active_generations",
                        "credential_id": binding_key,
                        "first_pel": active_consumer_bindings[binding_key],
                        "second_pel": pending.key,
                    }
                )
            active_consumer_bindings[binding_key] = pending.key

            consumer_state = engine.consumers.get(current.consumer_credential_id)
            group_info = engine.group_infos.get(
                f"{pending.tenant_id}\x1f{pending.stream_key}\x1f{pending.group}"
            )
            if consumer_state is None:
                violations.append(
                    {"code": "active_delivery_consumer_missing", "token": current.token}
                )
            else:
                if consumer_state.status != "active":
                    violations.append(
                        {
                            "code": "active_delivery_bound_to_nonactive_consumer",
                            "token": current.token,
                            "status": consumer_state.status,
                        }
                    )
                if group_info is not None and current.fence_epoch != group_info.fence_epoch:
                    violations.append(
                        {
                            "code": "active_delivery_uses_old_failover_epoch",
                            "token": current.token,
                            "delivery_epoch": current.fence_epoch,
                            "group_epoch": group_info.fence_epoch,
                        }
                    )
                owner = (
                    group_info.current_owner_by_name.get(current.consumer_name)
                    if group_info is not None
                    else None
                )
                if owner != current.consumer_credential_id:
                    violations.append(
                        {
                            "code": "active_delivery_not_bound_to_current_name_owner",
                            "token": current.token,
                            "consumer_name": current.consumer_name,
                            "owner_id": owner,
                            "delivery_credential": current.consumer_credential_id,
                        }
                    )
            if current.content_digest != pending.content_digest:
                violations.append(
                    {"code": "generation_content_digest_mismatch", "token": current.token}
                )
        elif pending.current is not None:
            violations.append(
                {
                    "code": "non_active_pel_still_has_current_generation",
                    "pel_key": pending.key,
                    "state": pending.state,
                }
            )

    commit_keys: dict[str, int] = {}
    for commit in engine.business_commits.values():
        commit_keys[commit.commit_key] = commit_keys.get(commit.commit_key, 0) + 1
        if commit.tenant_id not in commit.commit_key or commit.stream_epoch not in commit.commit_key:
            violations.append(
                {"code": "business_commit_scope_missing_epoch", "commit_key": commit.commit_key}
            )
    for key, count in commit_keys.items():
        if count != 1:
            violations.append(
                {"code": "duplicate_business_commit_record", "commit_key": key, "count": count}
            )

    for record in engine.recovery_records.values():
        if record.status != "reconciled":
            violations.append(
                {
                    "code": "recovery_record_not_reconciled",
                    "recovery_id": record.recovery_id,
                    "status": record.status,
                }
            )

    memory = engine.memory_report(include_process_rss=False)
    for registry in memory["registries"]:
        if registry["entries"] > registry["max_entries"]:
            violations.append(
                {
                    "code": "registry_count_limit_violation",
                    "registry": registry["name"],
                    "entries": registry["entries"],
                    "max_entries": registry["max_entries"],
                }
            )
        if registry["accounted_bytes"] > registry["max_bytes"]:
            violations.append(
                {
                    "code": "registry_byte_limit_violation",
                    "registry": registry["name"],
                    "accounted_bytes": registry["accounted_bytes"],
                    "max_bytes": registry["max_bytes"],
                }
            )

    return {
        "ok": not violations,
        "violation_count": len(violations),
        "violations": violations,
        "counts": {
            "pending_entries": len(engine.pel),
            "active_deliveries": sum(
                1 for pending in engine.pel.values() if pending.state == "active"
            ),
            "consumer_states": len(engine.consumers),
            "waiting_claims": len(engine.claim_waiting),
            "redelivery_queue": len(engine.redelivery),
            "recovery_records": len(engine.recovery_records),
            "ack_receipts": len(engine.ack_receipts),
            "business_commits": len(engine.business_commits),
            "events": len(engine.events),
        },
        "memory": memory,
        "stats": dict(engine.stats),
    }
