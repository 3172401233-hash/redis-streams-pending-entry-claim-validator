"""Fail-closed Redis Streams claim coordinator.

The engine is an in-process semantic model.  It preserves an immutable payload
snapshot with every PEL entry, binds each delivery to a consumer incarnation
and a monotonic generation, and treats every fencing rejection as a state-free
failed operation.
"""

from __future__ import annotations

import threading
from collections import Counter
from typing import Any

from .bounded import BoundedMap, BoundedQueue, BoundedRing, MemoryBudget
from .config import DEFAULT_LIMITS, Limits
from .delivery import DeliveryOperationsMixin
from .errors import ConsumerFencedError, EntryStateError
from .identity import Sequence, content_digest, delivery_token
from .model import (
    ConsumerCredential,
    ConsumerState,
    DeliveryGeneration,
    GroupInfo,
    StreamEntry,
    StreamInfo,
)
from .recovery import RecoveryOperationsMixin

SEP = "\x1f"


def scope_key(tenant_id: str, stream_key: str) -> str:
    return f"{tenant_id}{SEP}{stream_key}"


def entry_key(tenant_id: str, stream_key: str, epoch: str, entry_id: str) -> str:
    return f"{tenant_id}{SEP}{stream_key}{SEP}{epoch}{SEP}{entry_id}"


def group_key(tenant_id: str, stream_key: str, group: str) -> str:
    return f"{tenant_id}{SEP}{stream_key}{SEP}{group}"


def pel_key(
    tenant_id: str, stream_key: str, group: str, epoch: str, entry_id: str
) -> str:
    return f"{tenant_id}{SEP}{stream_key}{SEP}{group}{SEP}{epoch}{SEP}{entry_id}"


class SafeStreamsCoordinator(DeliveryOperationsMixin, RecoveryOperationsMixin):
    """Authoritative safe state machine for one deterministic campaign."""

    def __init__(self, limits: Limits = DEFAULT_LIMITS):
        self.limits = limits
        self.budget = MemoryBudget()
        limits = self.limits

        self.stream_infos: BoundedMap[str, StreamInfo] = BoundedMap(
            "stream_infos", limits.max_stream_infos, limits.max_stream_info_bytes
        )
        self.entries: BoundedMap[str, StreamEntry] = BoundedMap(
            "stream_entries", limits.max_stream_entries, limits.max_stream_entry_bytes
        )
        self.group_infos: BoundedMap[str, GroupInfo] = BoundedMap(
            "group_infos", limits.max_group_infos, limits.max_group_info_bytes
        )
        self.pel: BoundedMap[str, Any] = BoundedMap(
            "pending_entries", limits.max_pending_entries, limits.max_pending_bytes
        )
        self.consumers: BoundedMap[str, ConsumerState] = BoundedMap(
            "consumer_states", limits.max_consumer_states, limits.max_consumer_bytes
        )
        self.claim_waiting: BoundedQueue = BoundedQueue(
            "waiting_claims", limits.max_claim_waiting, limits.max_claim_waiting_bytes
        )
        self.redelivery: BoundedQueue = BoundedQueue(
            "redelivery_queue", limits.max_redelivery_queue, limits.max_redelivery_bytes
        )
        self.recovery_records: BoundedMap[str, Any] = BoundedMap(
            "failover_recovery_records",
            limits.max_recovery_records,
            limits.max_recovery_bytes,
        )
        self.claim_intents: BoundedMap[str, Any] = BoundedMap(
            "claim_intents", limits.max_claim_intents, limits.max_claim_intent_bytes
        )
        self.delivery_tokens: BoundedMap[str, str] = BoundedMap(
            "active_delivery_tokens",
            limits.max_delivery_tokens,
            limits.max_token_index_bytes,
        )
        self.ack_receipts: BoundedMap[str, Any] = BoundedMap(
            "ack_receipts", limits.max_ack_receipts, limits.max_ack_receipt_bytes
        )
        self.business_commits: BoundedMap[str, Any] = BoundedMap(
            "business_commits", limits.max_business_commits, limits.max_business_bytes
        )
        self.events: BoundedRing = BoundedRing(
            "trace_events", limits.max_event_ring, limits.max_event_bytes
        )

        for container in (
            self.stream_infos,
            self.entries,
            self.group_infos,
            self.pel,
            self.consumers,
            self.claim_waiting,
            self.redelivery,
            self.recovery_records,
            self.claim_intents,
            self.delivery_tokens,
            self.ack_receipts,
            self.business_commits,
            self.events,
        ):
            self.budget.register(container)

        self.delivery_ids = Sequence("dlv")
        self.claim_ids = Sequence("claim")
        self.task_ids = Sequence("task")
        self.candidate_ids = Sequence("candidate")
        self.recovery_ids = Sequence("rec")
        self.entry_counter = 0
        self.event_counter = 0
        self.lock = threading.RLock()
        self.stats: Counter[str] = Counter()

    def event(
        self,
        at_ms: int,
        kind: str,
        message: str,
        **details: Any,
    ) -> dict[str, Any]:
        self.event_counter += 1
        record = {
            "seq": self.event_counter,
            "at_ms": at_ms,
            "kind": kind,
            "message": message,
            "details": details,
        }
        self.events.append(record)
        return record

    def memory_report(self, *, include_process_rss: bool = True) -> dict[str, Any]:
        report = self.budget.snapshot()
        report["stats"] = dict(self.stats)
        if include_process_rss:
            try:
                import resource

                report["process_max_rss_kib"] = resource.getrusage(
                    resource.RUSAGE_SELF
                ).ru_maxrss
            except Exception:  # pragma: no cover - non-Linux fallback
                report["process_max_rss_kib"] = None
        return report

    def require_stream(self, tenant_id: str, stream_key: str) -> StreamInfo:
        key = scope_key(tenant_id, stream_key)
        info = self.stream_infos.get(key)
        if info is None:
            raise EntryStateError(
                f"stream does not exist: {tenant_id}/{stream_key}",
                code="stream_not_found",
                details={"tenant_id": tenant_id, "stream_key": stream_key},
            )
        return info

    def require_group(
        self, tenant_id: str, stream_key: str, group: str
    ) -> GroupInfo:
        self.require_stream(tenant_id, stream_key)
        key = group_key(tenant_id, stream_key, group)
        info = self.group_infos.get(key)
        if info is None:
            raise EntryStateError(
                f"consumer group does not exist: {tenant_id}/{stream_key}/{group}",
                code="group_not_found",
                details={
                    "tenant_id": tenant_id,
                    "stream_key": stream_key,
                    "group": group,
                },
            )
        return info

    def create_stream(
        self,
        tenant_id: str,
        stream_key: str,
        now_ms: int,
        *,
        epoch: str | None = None,
    ) -> StreamInfo:
        with self.lock:
            key = scope_key(tenant_id, stream_key)
            if key in self.stream_infos:
                raise EntryStateError(
                    "stream scope already exists; use a new epoch for recreation",
                    code="stream_exists",
                    details={"scope_key": key},
                )
            info = StreamInfo(
                tenant_id=tenant_id,
                stream_key=stream_key,
                epoch=epoch or f"epoch-{self.event_counter + 1}-{now_ms}",
                created_at_ms=now_ms,
            )
            self.stream_infos[key] = info
            self.event(
                now_ms,
                "stream_created",
                f"Created stream {tenant_id}/{stream_key}",
                epoch=info.epoch,
            )
            return info

    def add_entry(
        self,
        tenant_id: str,
        stream_key: str,
        fields: dict[str, str],
        now_ms: int,
        *,
        entry_id: str | None = None,
    ) -> StreamEntry:
        with self.lock:
            info = self.require_stream(tenant_id, stream_key)
            if not isinstance(fields, dict) or not all(
                isinstance(key, str) and isinstance(value, str)
                for key, value in fields.items()
            ):
                raise EntryStateError(
                    "stream fields must be string maps", code="invalid_fields"
                )
            self.entry_counter += 1
            if entry_id is None:
                entry_id = f"{now_ms}-{self.entry_counter:04d}"
            digest = content_digest(
                tenant_id, stream_key, info.epoch, entry_id, fields
            )
            entry = StreamEntry(
                tenant_id=tenant_id,
                stream_key=stream_key,
                epoch=info.epoch,
                entry_id=entry_id,
                fields=dict(fields),
                digest=digest,
                created_at_ms=now_ms,
            )
            if entry.key in self.entries:
                raise EntryStateError(
                    "stream entry ID already exists in this epoch",
                    code="entry_id_exists",
                    details={"entry_key": entry.key},
                )
            self.entries[entry.key] = entry
            self.event(
                now_ms,
                "entry_added",
                f"Added entry {entry_id}",
                entry_id=entry_id,
                digest=digest,
            )
            return entry

    def trim_stream(
        self,
        tenant_id: str,
        stream_key: str,
        now_ms: int,
        *,
        min_id: str | None = None,
        max_len: int | None = None,
    ) -> dict[str, Any]:
        with self.lock:
            info = self.require_stream(tenant_id, stream_key)
            scoped = [
                entry
                for entry in self.entries.values()
                if entry.tenant_id == tenant_id
                and entry.stream_key == stream_key
                and entry.epoch == info.epoch
            ]
            scoped.sort(key=lambda item: item.entry_id)
            remove_ids: list[str] = []
            if min_id is not None:
                from .identity import compare_entry_id

                remove_ids = [
                    entry.entry_id
                    for entry in scoped
                    if compare_entry_id(entry.entry_id, min_id) < 0
                ]
            elif max_len is not None:
                if max_len < 0:
                    raise EntryStateError("max_len must be non-negative")
                remove_ids = [entry.entry_id for entry in scoped[: max(0, len(scoped) - max_len)]]
            else:
                raise EntryStateError("trim requires min_id or max_len")

            removed: list[dict[str, Any]] = []
            retained_pending: list[str] = []
            for removed_id in remove_ids:
                key = entry_key(tenant_id, stream_key, info.epoch, removed_id)
                pending_here = [
                    pending
                    for pending in self.pel.values()
                    if pending.tenant_id == tenant_id
                    and pending.stream_key == stream_key
                    and pending.stream_epoch == info.epoch
                    and pending.entry_id == removed_id
                ]
                for pending in pending_here:
                    pending.trimmed_from_stream = True
                    retained_pending.append(pending.key)
                entry = self.entries.pop(key)
                info.trimmed_entries += 1
                removed.append(
                    {"entry_id": removed_id, "digest": entry.digest, "pending_retained": len(pending_here)}
                )
            self.event(
                now_ms,
                "stream_trimmed",
                f"Trimmed {len(removed)} entries; retained {len(retained_pending)} pending snapshots",
                min_id=min_id,
                max_len=max_len,
                removed=removed,
                retained_pending=retained_pending,
            )
            return {
                "removed": removed,
                "retained_pending": retained_pending,
                "trimmed_entries_total": info.trimmed_entries,
            }

    def create_group(
        self,
        tenant_id: str,
        stream_key: str,
        group: str,
        now_ms: int,
        *,
        start_id: str = "0-0",
    ) -> GroupInfo:
        with self.lock:
            info = self.require_stream(tenant_id, stream_key)
            key = group_key(tenant_id, stream_key, group)
            if key in self.group_infos:
                raise EntryStateError(
                    "consumer group already exists", code="group_exists"
                )
            group_info = GroupInfo(
                tenant_id=tenant_id,
                stream_key=stream_key,
                group=group,
                stream_epoch=info.epoch,
                created_at_ms=now_ms,
                last_delivered_id=start_id,
            )
            self.group_infos[key] = group_info
            self.event(
                now_ms,
                "group_created",
                f"Created group {group}",
                stream_epoch=info.epoch,
            )
            return group_info

    def register_consumer(
        self,
        tenant_id: str,
        stream_key: str,
        group: str,
        consumer_name: str,
        instance_id: str,
        now_ms: int,
        *,
        incarnation: str | None = None,
    ) -> ConsumerCredential:
        with self.lock:
            group_info = self.require_group(tenant_id, stream_key, group)
            incarnation = incarnation or f"inc-{instance_id}-{self.event_counter + 1}"
            credential_id = (
                f"cred{SEP}{tenant_id}{SEP}{stream_key}{SEP}{group}"
                f"{SEP}{consumer_name}{SEP}{instance_id}{SEP}{incarnation}"
            )
            credential = ConsumerCredential(
                credential_id=credential_id,
                tenant_id=tenant_id,
                stream_key=stream_key,
                group=group,
                consumer_name=consumer_name,
                instance_id=instance_id,
                incarnation=incarnation,
                fence_epoch=group_info.fence_epoch,
            )
            previous_id = group_info.current_owner_by_name.get(consumer_name)
            if previous_id and previous_id != credential_id and previous_id in self.consumers:
                previous = self.consumers[previous_id]
                if previous.status == "active":
                    previous.status = "replaced"
                    previous.replaced_by = credential_id
            state = ConsumerState(
                credential=credential,
                registered_at_ms=now_ms,
                last_seen_ms=now_ms,
                status="active",
            )
            self.consumers[credential_id] = state
            group_info.current_owner_by_name[consumer_name] = credential_id
            self.event(
                now_ms,
                "consumer_registered",
                f"Registered consumer {consumer_name} instance {instance_id}",
                credential_id=credential_id,
                incarnation=incarnation,
                fence_epoch=credential.fence_epoch,
                replaced_previous=previous_id,
            )
            return credential

    def authorize(
        self, credential: ConsumerCredential, now_ms: int | None = None
    ) -> tuple[ConsumerState, GroupInfo]:
        state = self.consumers.get(credential.credential_id)
        if state is None:
            raise ConsumerFencedError(
                "unknown consumer credential",
                details={"credential_id": credential.credential_id},
            )
        group_info = self.group_infos.get(credential.scope_key)
        if group_info is None:
            raise ConsumerFencedError(
                "consumer group missing for credential",
                details={"scope_key": credential.scope_key},
            )
        if state.status == "fenced" or credential.fence_epoch != group_info.fence_epoch:
            raise ConsumerFencedError(
                "consumer credential is outside the current failover generation",
                code="consumer_failover_epoch_fenced",
                details={
                    "credential_id": credential.credential_id,
                    "credential_fence_epoch": credential.fence_epoch,
                    "group_fence_epoch": group_info.fence_epoch,
                    "consumer_status": state.status,
                },
            )
        owner_id = group_info.current_owner_by_name.get(credential.consumer_name)
        if owner_id != credential.credential_id or state.status != "active":
            raise ConsumerFencedError(
                "consumer name has a newer active incarnation",
                code="consumer_incarnation_replaced",
                details={
                    "credential_id": credential.credential_id,
                    "active_owner_id": owner_id,
                    "consumer_status": state.status,
                },
            )
        if now_ms is not None:
            state.last_seen_ms = now_ms
        return state, group_info

    def issue_delivery(
        self,
        pending: Any,
        credential: ConsumerCredential,
        now_ms: int,
        *,
        reason: str,
    ) -> Any:
        """Create the next exact delivery generation for a PEL entry."""
        old_token = pending.current.token if pending.current is not None else None
        if old_token is not None:
            self.delivery_tokens.pop(old_token, None)

        pending.generation_seq += 1
        pending.delivery_count += 1
        delivery_id = self.delivery_ids.next()
        token = delivery_token(
            pending.tenant_id,
            pending.stream_key,
            pending.group,
            pending.stream_epoch,
            pending.entry_id,
            pending.generation_seq,
            delivery_id,
        )
        delivery = DeliveryGeneration(
            token=token,
            delivery_id=delivery_id,
            generation_seq=pending.generation_seq,
            delivery_count=pending.delivery_count,
            tenant_id=pending.tenant_id,
            stream_key=pending.stream_key,
            group=pending.group,
            stream_epoch=pending.stream_epoch,
            entry_id=pending.entry_id,
            consumer_credential_id=credential.credential_id,
            consumer_name=credential.consumer_name,
            instance_id=credential.instance_id,
            incarnation=credential.incarnation,
            fence_epoch=credential.fence_epoch,
            content_digest=pending.content_digest,
            issued_at_ms=now_ms,
        )
        pending.current = delivery
        pending.state = "active"
        pending.last_delivery_ms = now_ms
        self.delivery_tokens[token] = pending.key
        self.event(
            now_ms,
            "delivery_issued",
            f"Issued generation {delivery.generation_seq} for {pending.entry_id}",
            token=token,
            delivery_id=delivery_id,
            delivery_count=delivery.delivery_count,
            consumer=credential.consumer_name,
            instance=credential.instance_id,
            reason=reason,
        )
        return delivery
