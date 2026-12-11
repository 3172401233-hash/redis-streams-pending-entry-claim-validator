"""Typed errors used by the safe state machine and acceptance reports."""

from __future__ import annotations

from typing import Any


class ValidatorError(Exception):
    """Base class for all deterministic validator failures."""

    code = "validator_error"

    def __init__(self, message: str, *, code: str | None = None, details: dict[str, Any] | None = None):
        super().__init__(message)
        if code is not None:
            self.code = code
        self.details = details or {}

    def to_dict(self) -> dict[str, Any]:
        return {"code": self.code, "message": str(self), "details": self.details}


class CapacityExceeded(ValidatorError):
    code = "memory_capacity_exceeded"


class FenceError(ValidatorError):
    code = "delivery_fence_violation"


class StaleDeliveryError(FenceError):
    code = "stale_delivery_generation"


class ConsumerFencedError(FenceError):
    code = "consumer_incarnation_fenced"


class ScopeMismatchError(FenceError):
    code = "tenant_stream_scope_mismatch"


class EntryStateError(ValidatorError):
    code = "entry_state_invalid"


class RecoveryConflictError(ValidatorError):
    code = "failover_recovery_conflict"
