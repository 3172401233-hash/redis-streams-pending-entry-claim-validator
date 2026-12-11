"""Failover and divergent PEL reconciliation."""

from __future__ import annotations

from typing import Any

from .errors import EntryStateError
from .identity import content_digest
from .model import PendingEntry, RecoveryRecord, RedeliveryTask

SEP = "\x1f"


def recovery_pel_key(
    tenant_id: str, stream_key: str, group: str, epoch: str, entry_id: str
) -> str:
    return f"{tenant_id}{SEP}{stream_key}{SEP}{group}{SEP}{epoch}{SEP}{entry_id}"


def recovery_entry_key(
    tenant_id: str, stream_key: str, epoch: str, entry_id: str
) -> str:
    return f"{tenant_id}{SEP}{stream_key}{SEP}{epoch}{SEP}{entry_id}"


class RecoveryOperationsMixin:
    """Promote a replica and reconcile its possibly divergent PEL dump."""

    def failover_and_recover(
        self,
        *,
        tenant_id: str,
        stream_key: str,
        group: str,
        old_node_id: str,
        new_node_id: str,
        started_at_ms: int,
        completed_at_ms: int,
        recovered_pel: list[dict[str, Any]],
        authoritative_stream_ids: list[str],
    ) -> RecoveryRecord:
        with self.lock:
            group_info = self.require_group(tenant_id, stream_key, group)
            group_info.fence_epoch += 1
            failover_epoch = group_info.fence_epoch

            fenced_consumers: list[str] = []
            for state in self.consumers.values():
                if state.credential.scope_key == group_info.key:
                    state.status = "fenced"
                    state.replaced_by = f"failover:{new_node_id}"
                    fenced_consumers.append(state.credential.credential_id)

            queued_existing: list[str] = []
            for pending in list(self.pel.values()):
                if not (
                    pending.tenant_id == tenant_id
                    and pending.stream_key == stream_key
                    and pending.group == group
                ):
                    continue
                if pending.current is not None:
                    current = pending.current
                    task = RedeliveryTask(
                        task_id=self.task_ids.next(),
                        pel_key=pending.key,
                        tenant_id=pending.tenant_id,
                        stream_key=pending.stream_key,
                        group=pending.group,
                        stream_epoch=pending.stream_epoch,
                        entry_id=pending.entry_id,
                        content=dict(pending.content),
                        content_digest=pending.content_digest,
                        reason="failover_recovery",
                        attempt=current.delivery_count,
                        enqueued_at_ms=started_at_ms,
                    )
                    self.redelivery.push(task)
                    self.delivery_tokens.pop(current.token, None)
                    pending.current = None
                    pending.state = "redelivery_wait"
                    pending.failure_count += 1
                    queued_existing.append(pending.key)

            record = RecoveryRecord(
                recovery_id=self.recovery_ids.next(),
                tenant_id=tenant_id,
                stream_key=stream_key,
                group=group,
                old_node_id=old_node_id,
                new_node_id=new_node_id,
                failover_epoch=failover_epoch,
                started_at_ms=started_at_ms,
                recovered_pel=list(recovered_pel),
                authoritative_stream_ids=list(authoritative_stream_ids),
            )
            self.recovery_records[record.recovery_id] = record

            for pending in self.pel.values():
                if (
                    pending.tenant_id == tenant_id
                    and pending.stream_key == stream_key
                    and pending.group == group
                ):
                    pending.recovery_id = record.recovery_id

            for raw in recovered_pel:
                entry_id = str(raw["entry_id"])
                key = recovery_pel_key(
                    tenant_id,
                    stream_key,
                    group,
                    group_info.stream_epoch,
                    entry_id,
                )
                pending = self.pel.get(key)
                if pending is not None:
                    action: dict[str, Any] = {
                        "type": "existing_pel_retained",
                        "entry_id": entry_id,
                        "pel_key": key,
                        "raw_consumer": raw.get("consumer_name"),
                        "raw_delivery_count": raw.get("delivery_count"),
                        "current_state": pending.state,
                    }
                    raw_digest = raw.get("content_digest")
                    if raw_digest and raw_digest != pending.content_digest:
                        conflict = {
                            "type": "content_digest_mismatch",
                            "entry_id": entry_id,
                            "raw_digest": raw_digest,
                            "authoritative_digest": pending.content_digest,
                        }
                        record.conflicts.append(conflict)
                        action["conflict"] = conflict
                        action["resolution"] = "retain_coordinator_content_and_new_generation"
                    record.actions.append(action)
                    continue

                receipt = next(
                    (
                        receipt
                        for receipt in self.ack_receipts.values()
                        if receipt.pel_key == key
                    ),
                    None,
                )
                if receipt is not None:
                    record.actions.append(
                        {
                            "type": "completed_pel_not_resurrected",
                            "entry_id": entry_id,
                            "token": receipt.token,
                            "request_id": receipt.request_id,
                        }
                    )
                    continue

                payload = raw.get("fields") or raw.get("content")
                digest = raw.get("content_digest")
                if isinstance(payload, dict) and all(
                    isinstance(key, str) and isinstance(value, str)
                    for key, value in payload.items()
                ):
                    digest = digest or content_digest(
                        tenant_id,
                        stream_key,
                        group_info.stream_epoch,
                        entry_id,
                        payload,
                    )
                    pending = PendingEntry(
                        tenant_id=tenant_id,
                        stream_key=stream_key,
                        group=group,
                        stream_epoch=group_info.stream_epoch,
                        entry_id=entry_id,
                        content=dict(payload),
                        content_digest=digest,
                        first_seen_ms=started_at_ms,
                        last_delivery_ms=started_at_ms,
                        state="redelivery_wait",
                        recovery_id=record.recovery_id,
                    )
                    self.pel[key] = pending
                    task = RedeliveryTask(
                        task_id=self.task_ids.next(),
                        pel_key=key,
                        tenant_id=tenant_id,
                        stream_key=stream_key,
                        group=group,
                        stream_epoch=group_info.stream_epoch,
                        entry_id=entry_id,
                        content=dict(payload),
                        content_digest=digest,
                        reason="failover_recovery_restored",
                        attempt=int(raw.get("delivery_count", 1) or 1),
                        enqueued_at_ms=started_at_ms,
                        recovery_id=record.recovery_id,
                    )
                    self.redelivery.push(task)
                    record.actions.append(
                        {"type": "restored_recovered_pel", "entry_id": entry_id}
                    )
                    continue

                stream_entry = self.entries.get(
                    recovery_entry_key(
                        tenant_id, stream_key, group_info.stream_epoch, entry_id
                    )
                )
                if stream_entry is not None:
                    pending = PendingEntry(
                        tenant_id=tenant_id,
                        stream_key=stream_key,
                        group=group,
                        stream_epoch=group_info.stream_epoch,
                        entry_id=entry_id,
                        content=dict(stream_entry.fields),
                        content_digest=stream_entry.digest,
                        first_seen_ms=started_at_ms,
                        last_delivery_ms=started_at_ms,
                        state="redelivery_wait",
                        recovery_id=record.recovery_id,
                    )
                    self.pel[key] = pending
                    self.redelivery.push(
                        RedeliveryTask(
                            task_id=self.task_ids.next(),
                            pel_key=key,
                            tenant_id=tenant_id,
                            stream_key=stream_key,
                            group=group,
                            stream_epoch=group_info.stream_epoch,
                            entry_id=entry_id,
                            content=dict(stream_entry.fields),
                            content_digest=stream_entry.digest,
                            reason="failover_recovery_from_stream",
                            attempt=1,
                            enqueued_at_ms=started_at_ms,
                            recovery_id=record.recovery_id,
                        )
                    )
                    record.actions.append(
                        {"type": "restored_from_current_stream", "entry_id": entry_id}
                    )
                    continue

                conflict = {
                    "type": "recovery_entry_without_content",
                    "entry_id": entry_id,
                    "pel_key": key,
                }
                record.conflicts.append(conflict)
                record.actions.append(
                    {
                        "type": "quarantined_for_manual_reconciliation",
                        "entry_id": entry_id,
                    }
                )

            record.completed_at_ms = completed_at_ms
            record.status = "reconciled"
            self.stats["failovers"] += 1
            self.stats["recovery_records"] += 1
            self.event(
                completed_at_ms,
                "failover_recovered",
                f"Failover {old_node_id} -> {new_node_id} reconciled",
                recovery_id=record.recovery_id,
                fence_epoch=failover_epoch,
                fenced_consumers=fenced_consumers,
                queued_existing=queued_existing,
                actions=len(record.actions),
                conflicts=len(record.conflicts),
            )
            return record

    def note_recovery_resume(self, recovery_id: str, now_ms: int) -> RecoveryRecord:
        record = self.recovery_records.get(recovery_id)
        if record is None:
            raise EntryStateError(
                "recovery record not found",
                code="recovery_record_not_found",
                details={"recovery_id": recovery_id},
            )
        record.resume_latency_ms = now_ms - record.started_at_ms
        self.event(
            now_ms,
            "recovery_resumed",
            "Consumption resumed after failover",
            recovery_id=recovery_id,
            resume_latency_ms=record.resume_latency_ms,
        )
        return record
