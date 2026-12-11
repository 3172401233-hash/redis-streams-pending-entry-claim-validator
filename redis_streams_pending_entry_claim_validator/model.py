"""Immutable-ish domain records shared by the engine and reports."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass
class StreamInfo:
    tenant_id: str
    stream_key: str
    epoch: str
    created_at_ms: int
    trimmed_entries: int = 0

    @property
    def scope_key(self) -> str:
        return f"{self.tenant_id}\x1f{self.stream_key}"


@dataclass
class StreamEntry:
    tenant_id: str
    stream_key: str
    epoch: str
    entry_id: str
    fields: dict[str, str]
    digest: str
    created_at_ms: int

    @property
    def key(self) -> str:
        return f"{self.tenant_id}\x1f{self.stream_key}\x1f{self.epoch}\x1f{self.entry_id}"


@dataclass
class GroupInfo:
    tenant_id: str
    stream_key: str
    group: str
    stream_epoch: str
    created_at_ms: int
    last_delivered_id: str = "0-0"
    fence_epoch: int = 1
    current_owner_by_name: dict[str, str] = field(default_factory=dict)

    @property
    def key(self) -> str:
        return f"{self.tenant_id}\x1f{self.stream_key}\x1f{self.group}"


@dataclass(frozen=True)
class ConsumerCredential:
    credential_id: str
    tenant_id: str
    stream_key: str
    group: str
    consumer_name: str
    instance_id: str
    incarnation: str
    fence_epoch: int

    @property
    def scope_key(self) -> str:
        return f"{self.tenant_id}\x1f{self.stream_key}\x1f{self.group}"


@dataclass
class ConsumerState:
    credential: ConsumerCredential
    registered_at_ms: int
    last_seen_ms: int
    status: str = "active"
    replaced_by: str | None = None

    @property
    def key(self) -> str:
        return self.credential.credential_id


@dataclass
class DeliveryGeneration:
    token: str
    delivery_id: str
    generation_seq: int
    delivery_count: int
    tenant_id: str
    stream_key: str
    group: str
    stream_epoch: str
    entry_id: str
    consumer_credential_id: str
    consumer_name: str
    instance_id: str
    incarnation: str
    fence_epoch: int
    content_digest: str
    issued_at_ms: int

    @property
    def pel_key(self) -> str:
        return f"{self.tenant_id}\x1f{self.stream_key}\x1f{self.group}\x1f{self.stream_epoch}\x1f{self.entry_id}"

    def to_binding(self) -> dict[str, Any]:
        return {
            "token": self.token,
            "delivery_id": self.delivery_id,
            "generation_seq": self.generation_seq,
            "delivery_count": self.delivery_count,
            "tenant_id": self.tenant_id,
            "stream_key": self.stream_key,
            "group": self.group,
            "stream_epoch": self.stream_epoch,
            "entry_id": self.entry_id,
            "consumer_credential_id": self.consumer_credential_id,
            "consumer_name": self.consumer_name,
            "instance_id": self.instance_id,
            "incarnation": self.incarnation,
            "fence_epoch": self.fence_epoch,
            "content_digest": self.content_digest,
            "issued_at_ms": self.issued_at_ms,
        }


@dataclass
class PendingEntry:
    tenant_id: str
    stream_key: str
    group: str
    stream_epoch: str
    entry_id: str
    content: dict[str, str]
    content_digest: str
    first_seen_ms: int
    last_delivery_ms: int
    delivery_count: int = 1
    generation_seq: int = 1
    claim_version: int = 0
    state: str = "active"
    current: DeliveryGeneration | None = None
    trimmed_from_stream: bool = False
    recovery_id: str | None = None
    failure_count: int = 0

    @property
    def key(self) -> str:
        return f"{self.tenant_id}\x1f{self.stream_key}\x1f{self.group}\x1f{self.stream_epoch}\x1f{self.entry_id}"


@dataclass
class ClaimCandidate:
    candidate_id: str
    pel_key: str
    tenant_id: str
    stream_key: str
    group: str
    stream_epoch: str
    entry_id: str
    reason: str
    enqueued_at_ms: int
    idle_ms: int


@dataclass
class ClaimIntent:
    claim_id: str
    pel_key: str
    entry_id: str
    claimant_credential_id: str
    consumer_name: str
    previous_token: str | None
    delivery_token: str
    requested_at_ms: int
    applied: bool = True


@dataclass
class RedeliveryTask:
    task_id: str
    pel_key: str
    tenant_id: str
    stream_key: str
    group: str
    stream_epoch: str
    entry_id: str
    content: dict[str, str]
    content_digest: str
    reason: str
    attempt: int
    enqueued_at_ms: int
    recovery_id: str | None = None


@dataclass
class RecoveryRecord:
    recovery_id: str
    tenant_id: str
    stream_key: str
    group: str
    old_node_id: str
    new_node_id: str
    failover_epoch: int
    started_at_ms: int
    recovered_pel: list[dict[str, Any]]
    authoritative_stream_ids: list[str]
    completed_at_ms: int = 0
    status: str = "pending"
    actions: list[dict[str, Any]] = field(default_factory=list)
    conflicts: list[dict[str, Any]] = field(default_factory=list)
    resume_latency_ms: int | None = None


@dataclass
class AckReceipt:
    token: str
    generation_key: str
    pel_key: str
    request_id: str | None
    acked_at_ms: int
    delivery: dict[str, Any]
    replayed: bool = False


@dataclass
class BusinessCommit:
    commit_key: str
    business_key: str
    tenant_id: str
    stream_key: str
    stream_epoch: str
    entry_id: str
    token: str
    request_id: str
    committed_at_ms: int
    occurrence: int = 1
