"""Delivery, claim, acknowledgement and business-effect state transitions."""

from __future__ import annotations

from typing import Any

from .errors import EntryStateError, FenceError, ScopeMismatchError, StaleDeliveryError
from .identity import compare_entry_id
from .model import (
    AckReceipt,
    BusinessCommit,
    ClaimCandidate,
    ClaimIntent,
    DeliveryGeneration,
    PendingEntry,
    RedeliveryTask,
)

SEP = "\x1f"


def pel_key_for(
    tenant_id: str,
    stream_key: str,
    group: str,
    stream_epoch: str,
    entry_id: str,
) -> str:
    return f"{tenant_id}{SEP}{stream_key}{SEP}{group}{SEP}{stream_epoch}{SEP}{entry_id}"


class DeliveryOperationsMixin:
    """Operations that move entries between stream, PEL and redelivery."""

    def validate_delivery(
        self,
        credential: Any,
        delivery: DeliveryGeneration,
        now_ms: int | None = None,
    ) -> tuple[PendingEntry, DeliveryGeneration]:
        self.authorize(credential, now_ms)
        scope_matches = (
            credential.tenant_id == delivery.tenant_id
            and credential.stream_key == delivery.stream_key
            and credential.group == delivery.group
        )
        if not scope_matches:
            raise ScopeMismatchError(
                "credential scope does not match delivery scope",
                details={
                    "credential_scope": credential.scope_key,
                    "delivery_scope": f"{delivery.tenant_id}{SEP}{delivery.stream_key}{SEP}{delivery.group}",
                },
            )
        if credential.credential_id != delivery.consumer_credential_id:
            raise StaleDeliveryError(
                "delivery generation is bound to a different consumer incarnation",
                code="delivery_consumer_binding_mismatch",
                details={
                    "credential_id": credential.credential_id,
                    "delivery_credential_id": delivery.consumer_credential_id,
                    "token": delivery.token,
                    "generation_seq": delivery.generation_seq,
                },
            )
        pending = self.pel.get(delivery.pel_key)
        if pending is None:
            raise EntryStateError(
                "pending entry has already left the PEL",
                code="pel_missing",
                details={"pel_key": delivery.pel_key, "token": delivery.token},
            )
        if pending.current is None or pending.current.token != delivery.token:
            current = pending.current
            raise StaleDeliveryError(
                "presented delivery generation is not the current binding",
                details={
                    "presented_token": delivery.token,
                    "presented_generation": delivery.generation_seq,
                    "current_token": current.token if current else None,
                    "current_generation": current.generation_seq if current else None,
                    "pel_key": pending.key,
                    "state": pending.state,
                },
            )
        if pending.content_digest != delivery.content_digest:
            raise ScopeMismatchError(
                "delivery content digest does not match retained PEL content",
                code="content_digest_mismatch",
            )
        return pending, delivery

    def read_new(
        self,
        credential: Any,
        now_ms: int,
        *,
        count: int = 10,
    ) -> list[DeliveryGeneration]:
        with self.lock:
            _, group_info = self.authorize(credential, now_ms)
            candidates = [
                entry
                for entry in self.entries.values()
                if entry.tenant_id == credential.tenant_id
                and entry.stream_key == credential.stream_key
                and entry.epoch == group_info.stream_epoch
                and compare_entry_id(entry.entry_id, group_info.last_delivered_id) > 0
            ]
            candidates.sort(key=lambda entry: entry.entry_id)
            delivered: list[DeliveryGeneration] = []
            for entry in candidates[: max(0, count)]:
                pending = PendingEntry(
                    tenant_id=entry.tenant_id,
                    stream_key=entry.stream_key,
                    group=credential.group,
                    stream_epoch=entry.epoch,
                    entry_id=entry.entry_id,
                    content=dict(entry.fields),
                    content_digest=entry.digest,
                    first_seen_ms=now_ms,
                    last_delivery_ms=now_ms,
                    delivery_count=0,
                    generation_seq=0,
                )
                self.pel[pending.key] = pending
                delivery = self.issue_delivery(
                    pending, credential, now_ms, reason="xreadgroup-new"
                )
                group_info.last_delivered_id = entry.entry_id
                delivered.append(delivery)
            self.stats["new_deliveries"] += len(delivered)
            return delivered

    def enqueue_claim_candidate(
        self,
        credential: Any,
        entry_id: str,
        now_ms: int,
        *,
        reason: str = "idle_claim_scan",
    ) -> ClaimCandidate:
        with self.lock:
            self.authorize(credential, now_ms)
            group_info = self.require_group(
                credential.tenant_id, credential.stream_key, credential.group
            )
            key = pel_key_for(
                credential.tenant_id,
                credential.stream_key,
                credential.group,
                group_info.stream_epoch,
                entry_id,
            )
            pending = self.pel.get(key)
            if pending is None:
                raise EntryStateError(
                    "cannot enqueue missing PEL entry for claim",
                    code="pending_entry_not_found",
                    details={"pel_key": key},
                )
            candidate = ClaimCandidate(
                candidate_id=self.candidate_ids.next(),
                pel_key=key,
                tenant_id=credential.tenant_id,
                stream_key=credential.stream_key,
                group=credential.group,
                stream_epoch=group_info.stream_epoch,
                entry_id=entry_id,
                reason=reason,
                enqueued_at_ms=now_ms,
                idle_ms=max(0, now_ms - pending.last_delivery_ms),
            )
            self.claim_waiting.push(candidate)
            self.event(
                now_ms,
                "claim_candidate_queued",
                f"Queued claim candidate {entry_id}",
                candidate_id=candidate.candidate_id,
                idle_ms=candidate.idle_ms,
            )
            return candidate

    def claim_next_candidate(
        self, credential: Any, now_ms: int, *, min_idle_ms: int = 0
    ) -> DeliveryGeneration:
        with self.lock:
            if len(self.claim_waiting) == 0:
                raise EntryStateError("waiting claim queue is empty", code="claim_queue_empty")
            candidate = self.claim_waiting.pop()
            return self.claim(
                credential,
                candidate.entry_id,
                now_ms=now_ms,
                min_idle_ms=max(min_idle_ms, candidate.idle_ms),
            )

    def claim(
        self,
        credential: Any,
        entry_id: str,
        now_ms: int,
        *,
        min_idle_ms: int = 0,
        request_id: str | None = None,
        expected_token: str | None = None,
    ) -> DeliveryGeneration:
        with self.lock:
            _, group_info = self.authorize(credential, now_ms)
            key = pel_key_for(
                credential.tenant_id,
                credential.stream_key,
                credential.group,
                group_info.stream_epoch,
                entry_id,
            )
            pending = self.pel.get(key)
            if pending is None:
                raise EntryStateError(
                    "XCLAIM target is not pending in the current group epoch",
                    code="pending_entry_not_found",
                    details={"pel_key": key, "entry_id": entry_id},
                )
            if pending.current is None or pending.state != "active":
                raise EntryStateError(
                    "entry is waiting for redelivery and has no active claim generation",
                    code="entry_not_claimable",
                    details={"state": pending.state},
                )
            idle_ms = max(0, now_ms - pending.last_delivery_ms)
            if idle_ms < min_idle_ms:
                raise EntryStateError(
                    "XCLAIM MINIDLE threshold not reached",
                    code="claim_min_idle_not_reached",
                    details={"idle_ms": idle_ms, "min_idle_ms": min_idle_ms},
                )
            if expected_token is not None and pending.current.token != expected_token:
                raise StaleDeliveryError(
                    "optimistic claim expected an older generation",
                    code="claim_cas_conflict",
                    details={
                        "expected_token": expected_token,
                        "current_token": pending.current.token,
                    },
                )

            previous_token = pending.current.token
            pending.claim_version += 1
            delivery = self.issue_delivery(
                pending, credential, now_ms, reason="xclaim"
            )
            intent = ClaimIntent(
                claim_id=self.claim_ids.next(),
                pel_key=pending.key,
                entry_id=entry_id,
                claimant_credential_id=credential.credential_id,
                consumer_name=credential.consumer_name,
                previous_token=previous_token,
                delivery_token=delivery.token,
                requested_at_ms=now_ms,
            )
            self.claim_intents[intent.claim_id] = intent
            self.stats["claims"] += 1
            self.event(
                now_ms,
                "claim_applied",
                f"Claimed {entry_id} into generation {delivery.generation_seq}",
                claim_id=intent.claim_id,
                previous_token=previous_token,
                delivery_token=delivery.token,
                claim_version=pending.claim_version,
                request_id=request_id,
            )
            return delivery

    def report_failure(
        self,
        credential: Any,
        delivery: DeliveryGeneration,
        now_ms: int,
        *,
        reason: str = "worker_failure",
    ) -> RedeliveryTask:
        with self.lock:
            pending, current = self.validate_delivery(credential, delivery, now_ms)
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
                reason=reason,
                attempt=current.delivery_count,
                enqueued_at_ms=now_ms,
            )
            self.redelivery.push(task)
            self.delivery_tokens.pop(current.token, None)
            pending.current = None
            pending.state = "redelivery_wait"
            pending.failure_count += 1
            self.stats["failure_redeliveries"] += 1
            self.event(
                now_ms,
                "failure_requeued",
                f"Requeued {pending.entry_id} after {reason}",
                task_id=task.task_id,
                generation=current.generation_seq,
            )
            return task

    def deliver_redelivery(
        self, credential: Any, now_ms: int, *, limit: int = 100
    ) -> list[DeliveryGeneration]:
        with self.lock:
            self.authorize(credential, now_ms)
            delivered: list[DeliveryGeneration] = []
            for _ in range(min(max(0, limit), len(self.redelivery))):
                task = self.redelivery.pop()
                pending = self.pel.get(task.pel_key)
                if pending is None:
                    self.event(
                        now_ms,
                        "redelivery_task_skipped",
                        f"Skipped task {task.task_id}: PEL missing",
                        task_id=task.task_id,
                    )
                    continue
                delivery = self.issue_delivery(
                    pending, credential, now_ms, reason=f"redelivery:{task.reason}"
                )
                delivered.append(delivery)
            self.stats["redeliveries_delivered"] += len(delivered)
            return delivered

    def expire_ack_timeouts(
        self, now_ms: int, ack_timeout_ms: int
    ) -> list[RedeliveryTask]:
        with self.lock:
            tasks: list[RedeliveryTask] = []
            for pending in list(self.pel.values()):
                if pending.current is None or pending.state != "active":
                    continue
                if now_ms - pending.last_delivery_ms < ack_timeout_ms:
                    continue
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
                    reason="ack_timeout",
                    attempt=current.delivery_count,
                    enqueued_at_ms=now_ms,
                )
                self.redelivery.push(task)
                self.delivery_tokens.pop(current.token, None)
                pending.current = None
                pending.state = "redelivery_wait"
                pending.failure_count += 1
                tasks.append(task)
                self.stats["timeout_redeliveries"] += 1
                self.event(
                    now_ms,
                    "ack_timeout_requeued",
                    f"Timed out {pending.entry_id} generation {current.generation_seq}",
                    task_id=task.task_id,
                )
            return tasks

    def execute_business(
        self,
        credential: Any,
        delivery: DeliveryGeneration,
        request_id: str,
        now_ms: int,
        *,
        business_key: str | None = None,
    ) -> dict[str, Any]:
        with self.lock:
            pending, current = self.validate_delivery(credential, delivery, now_ms)
            stable_key = business_key or pending.content.get("business_key") or pending.entry_id
            commit_key = f"{pending.tenant_id}{SEP}{pending.stream_key}{SEP}{pending.stream_epoch}{SEP}{stable_key}"
            existing = self.business_commits.get(commit_key)
            if existing is not None:
                self.stats["duplicate_business_attempts_blocked"] += 1
                self.event(
                    now_ms,
                    "duplicate_business_blocked",
                    f"Blocked duplicate business effect for {stable_key}",
                    commit_key=commit_key,
                    presented_token=current.token,
                    first_token=existing.token,
                    request_id=request_id,
                )
                return {
                    "committed": False,
                    "replayed": True,
                    "commit": existing,
                    "business_key": stable_key,
                }
            commit = BusinessCommit(
                commit_key=commit_key,
                business_key=stable_key,
                tenant_id=pending.tenant_id,
                stream_key=pending.stream_key,
                stream_epoch=pending.stream_epoch,
                entry_id=pending.entry_id,
                token=current.token,
                request_id=request_id,
                committed_at_ms=now_ms,
            )
            self.business_commits[commit_key] = commit
            self.stats["accepted_business_commits"] += 1
            self.event(
                now_ms,
                "business_committed",
                f"Committed business effect {stable_key}",
                commit_key=commit_key,
                token=current.token,
                request_id=request_id,
            )
            return {
                "committed": True,
                "replayed": False,
                "commit": commit,
                "business_key": stable_key,
            }

    def ack(
        self,
        credential: Any,
        delivery: DeliveryGeneration | str,
        *,
        request_id: str | None = None,
        now_ms: int | None = None,
    ) -> dict[str, Any]:
        with self.lock:
            token = delivery.token if isinstance(delivery, DeliveryGeneration) else str(delivery)
            receipt = self.ack_receipts.get(token)
            if receipt is not None:
                self.stats["replayed_acks"] += 1
                self.event(
                    now_ms or receipt.acked_at_ms,
                    "ack_replayed",
                    "Returned idempotent acknowledgement receipt",
                    token=token,
                    request_id=request_id,
                )
                return {
                    "acknowledged": True,
                    "replayed": True,
                    "receipt": receipt,
                    "generation": receipt.delivery,
                }

            if isinstance(delivery, DeliveryGeneration):
                candidate = delivery
            else:
                pel_key = self.delivery_tokens.get(token)
                if pel_key is None:
                    raise EntryStateError(
                        "unknown active delivery token",
                        code="unknown_delivery_generation",
                        details={"token": token},
                    )
                pending = self.pel.get(pel_key)
                if pending is None or pending.current is None:
                    raise EntryStateError(
                        "delivery token has no current PEL binding",
                        code="delivery_binding_missing",
                        details={"token": token},
                    )
                candidate = pending.current

            try:
                pending, current = self.validate_delivery(credential, candidate, now_ms)
            except FenceError as exc:
                self.stats["rejected_acks"] += 1
                self.event(
                    now_ms or candidate.issued_at_ms,
                    "ack_rejected",
                    str(exc),
                    code=exc.code,
                    token=candidate.token,
                    details=exc.details,
                )
                raise

            acked_at = now_ms if now_ms is not None else current.issued_at_ms
            generation_key = f"{pending.key}#g{current.generation_seq}"
            self.pel.pop(pending.key)
            self.delivery_tokens.pop(current.token, None)
            receipt = AckReceipt(
                token=current.token,
                generation_key=generation_key,
                pel_key=pending.key,
                request_id=request_id,
                acked_at_ms=acked_at,
                delivery=current.to_binding(),
            )
            self.ack_receipts[current.token] = receipt
            self.stats["valid_acks"] += 1
            self.event(
                acked_at,
                "ack_accepted",
                f"Acknowledged generation {current.generation_seq} of {pending.entry_id}",
                token=current.token,
                generation_key=generation_key,
                request_id=request_id,
            )
            return {
                "acknowledged": True,
                "replayed": False,
                "receipt": receipt,
                "generation": current.to_binding(),
            }

    def xdel(self, credential: Any, entry_id: str, now_ms: int) -> dict[str, Any]:
        """Delete a non-pending stream entry while refusing to erase PEL state."""
        with self.lock:
            _, group_info = self.authorize(credential, now_ms)
            key = pel_key_for(
                credential.tenant_id,
                credential.stream_key,
                credential.group,
                group_info.stream_epoch,
                entry_id,
            )
            pending = self.pel.get(key)
            if pending is not None:
                raise EntryStateError(
                    "pending entries cannot be deleted by XDEL; acknowledge or redeliver their current generation",
                    code="pending_delete_refused",
                    details={"pel_key": key, "state": pending.state},
                )
            stream_key = entry_key_for_deletion(
                credential.tenant_id,
                credential.stream_key,
                group_info.stream_epoch,
                entry_id,
            )
            removed = self.entries.pop(stream_key, None) is not None
            self.event(
                now_ms,
                "entry_deleted",
                f"Deleted stream entry {entry_id}",
                deleted=removed,
            )
            return {"deleted": removed, "entry_id": entry_id}


def entry_key_for_deletion(
    tenant_id: str, stream_key: str, epoch: str, entry_id: str
) -> str:
    return f"{tenant_id}{SEP}{stream_key}{SEP}{epoch}{SEP}{entry_id}"
