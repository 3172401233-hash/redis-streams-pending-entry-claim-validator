"""Resource limits and fixed acceptance thresholds."""

from __future__ import annotations

from dataclasses import dataclass


RECOVERY_DEADLINE_MS = 3_000
ACK_TIMEOUT_MS = 1_000
DEFAULT_SEED = 82549


@dataclass(frozen=True)
class Limits:
    """Hard caps for every state registry and queue."""

    max_stream_infos: int = 256
    max_stream_entries: int = 20_000
    max_group_infos: int = 256
    max_pending_entries: int = 20_000
    max_consumer_states: int = 5_000
    max_claim_waiting: int = 10_000
    max_redelivery_queue: int = 20_000
    max_recovery_records: int = 1_000
    max_claim_intents: int = 20_000
    max_delivery_tokens: int = 20_000
    max_ack_receipts: int = 100_000
    max_business_commits: int = 100_000
    max_event_ring: int = 2_000

    max_stream_info_bytes: int = 1 * 1024 * 1024
    max_stream_entry_bytes: int = 32 * 1024 * 1024
    max_group_info_bytes: int = 1 * 1024 * 1024
    max_pending_bytes: int = 32 * 1024 * 1024
    max_consumer_bytes: int = 8 * 1024 * 1024
    max_claim_waiting_bytes: int = 8 * 1024 * 1024
    max_redelivery_bytes: int = 16 * 1024 * 1024
    max_recovery_bytes: int = 8 * 1024 * 1024
    max_claim_intent_bytes: int = 16 * 1024 * 1024
    max_token_index_bytes: int = 8 * 1024 * 1024
    max_ack_receipt_bytes: int = 32 * 1024 * 1024
    max_business_bytes: int = 32 * 1024 * 1024
    max_event_bytes: int = 4 * 1024 * 1024

    @classmethod
    def pressure(cls) -> "Limits":
        """Very small budgets used by explicit capacity rejection tests."""
        return cls(
            max_stream_infos=2,
            max_stream_entries=8,
            max_group_infos=2,
            max_pending_entries=8,
            max_consumer_states=6,
            max_claim_waiting=6,
            max_redelivery_queue=8,
            max_recovery_records=4,
            max_claim_intents=8,
            max_delivery_tokens=8,
            max_ack_receipts=8,
            max_business_commits=8,
            max_event_ring=8,
            max_stream_info_bytes=2_048,
            max_stream_entry_bytes=4_096,
            max_group_info_bytes=2_048,
            max_pending_bytes=4_096,
            max_consumer_bytes=2_048,
            max_claim_waiting_bytes=2_048,
            max_redelivery_bytes=4_096,
            max_recovery_bytes=4_096,
            max_claim_intent_bytes=4_096,
            max_token_index_bytes=2_048,
            max_ack_receipt_bytes=4_096,
            max_business_bytes=4_096,
            max_event_bytes=2_048,
        )


DEFAULT_LIMITS = Limits()
