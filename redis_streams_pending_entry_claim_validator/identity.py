"""Deterministic canonicalization, digests and identifier sequences."""

from __future__ import annotations

import hashlib
import json
from typing import Any


def canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def sha256_hex(value: str | bytes) -> str:
    if isinstance(value, str):
        value = value.encode("utf-8")
    return hashlib.sha256(value).hexdigest()


def content_digest(
    tenant_id: str,
    stream_key: str,
    stream_epoch: str,
    entry_id: str,
    fields: dict[str, str],
) -> str:
    return sha256_hex(
        canonical_json(
            [
                "redis-streams-entry-v1",
                tenant_id,
                stream_key,
                stream_epoch,
                entry_id,
                fields,
            ]
        )
    )


def delivery_token(
    tenant_id: str,
    stream_key: str,
    group: str,
    stream_epoch: str,
    entry_id: str,
    generation_seq: int,
    delivery_id: str,
) -> str:
    binding = canonical_json(
        [
            "redis-streams-delivery-v1",
            tenant_id,
            stream_key,
            group,
            stream_epoch,
            entry_id,
            generation_seq,
            delivery_id,
        ]
    )
    return f"dg-{sha256_hex(binding)[:32]}"


def compare_entry_id(left: str, right: str) -> int:
    """Compare Redis-style ``milliseconds-sequence`` IDs.

    Non-canonical explicit IDs are compared by their textual form as a safe
    fallback; all canonical scenarios use fixed numeric components.
    """
    def parse(entry_id: str) -> tuple[int, int] | None:
        if "-" not in entry_id:
            return None
        millis, sequence = entry_id.rsplit("-", 1)
        if millis.isdigit() and sequence.isdigit():
            return int(millis), int(sequence)
        return None

    left_parts = parse(left)
    right_parts = parse(right)
    if left_parts is not None and right_parts is not None:
        return (left_parts > right_parts) - (left_parts < right_parts)
    return (left > right) - (left < right)


class Sequence:
    """Deterministic monotonic identifier factory."""

    def __init__(self, prefix: str, start: int = 0):
        self.prefix = prefix
        self.value = start

    def next(self) -> str:
        self.value += 1
        return f"{self.prefix}-{self.value:06d}"
