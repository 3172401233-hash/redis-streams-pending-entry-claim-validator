"""Deterministic validator for fenced Redis Streams pending-entry claims.

The package is a executable semantic baseline, not a Redis client.  It models
the dangerous XCLAIM / failover / restart / trim interleaving and provides a
fail-closed coordinator plus a deliberately unsafe negative control.
"""

from .bounded import BoundedMap, BoundedQueue, BoundedRing, MemoryBudget
from .engine import SafeStreamsCoordinator
from .errors import (
    CapacityExceeded,
    ConsumerFencedError,
    FenceError,
    ScopeMismatchError,
    StaleDeliveryError,
    ValidatorError,
)
from .legacy import LegacyStreamsCampaign
from .scenario import run_canonical_campaign

__version__ = "1.0.0"

__all__ = [
    "BoundedMap",
    "BoundedQueue",
    "BoundedRing",
    "MemoryBudget",
    "SafeStreamsCoordinator",
    "LegacyStreamsCampaign",
    "run_canonical_campaign",
    "ValidatorError",
    "CapacityExceeded",
    "FenceError",
    "ConsumerFencedError",
    "ScopeMismatchError",
    "StaleDeliveryError",
    "__version__",
]
