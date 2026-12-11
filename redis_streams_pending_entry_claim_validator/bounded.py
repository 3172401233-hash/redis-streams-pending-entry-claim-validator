"""Hard-capped in-memory containers with deterministic byte accounting."""

from __future__ import annotations

from collections import deque
from dataclasses import asdict, is_dataclass
from typing import Any, Iterator, MutableMapping

from .errors import CapacityExceeded


def stable_byte_size(value: Any) -> int:
    """Return a deterministic UTF-8 canonical serialization size.

    The accounting is deliberately independent of Python hash randomization and
    gives every registry a real byte budget in addition to an entry count.
    """
    if value is None or isinstance(value, (bool, int, float)):
        return len(repr(value).encode("utf-8"))
    if isinstance(value, str):
        return len(value.encode("utf-8"))
    if isinstance(value, (bytes, bytearray)):
        return len(value)
    if is_dataclass(value):
        return stable_byte_size(asdict(value))
    if isinstance(value, dict):
        return sum(stable_byte_size(key) + stable_byte_size(item) for key, item in value.items())
    if isinstance(value, (list, tuple, set, frozenset)):
        return sum(stable_byte_size(item) for item in value)
    return len(repr(value).encode("utf-8"))


class MemoryBudget:
    """Aggregate snapshot of named bounded registries."""

    def __init__(self) -> None:
        self.registries: dict[str, Any] = {}

    def register(self, container: Any) -> Any:
        self.registries[container.name] = container
        return container

    def snapshot(self) -> dict[str, Any]:
        items = []
        total_bytes = 0
        total_entries = 0
        for name, container in sorted(self.registries.items()):
            info = container.memory_snapshot()
            items.append(info)
            total_bytes += int(info["accounted_bytes"])
            total_entries += int(info["entries"])
        return {
            "registries": items,
            "total_accounted_bytes": total_bytes,
            "total_entries": total_entries,
            "registry_count": len(items),
        }


class BoundedMap(MutableMapping[str, Any]):
    """Dictionary with simultaneous count and canonical-byte limits."""

    def __init__(self, name: str, max_entries: int, max_bytes: int, *, overhead_per_entry: int = 48):
        if max_entries <= 0 or max_bytes <= 0:
            raise ValueError("bounded container limits must be positive")
        self.name = name
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self.overhead_per_entry = overhead_per_entry
        self._data: dict[str, Any] = {}
        self._costs: dict[str, int] = {}
        self.accounted_bytes = 0
        self.rejection_count = 0

    def _cost(self, key: str, value: Any) -> int:
        return stable_byte_size(key) + stable_byte_size(value) + self.overhead_per_entry

    def _raise_capacity(self, reason: str, key: str, needed: int) -> None:
        self.rejection_count += 1
        raise CapacityExceeded(
            f"{self.name} memory limit exceeded: {reason}",
            details={
                "registry": self.name,
                "key": key,
                "needed_bytes": needed,
                "used_bytes": self.accounted_bytes,
                "max_bytes": self.max_bytes,
                "entries": len(self._data),
                "max_entries": self.max_entries,
            },
        )

    def __getitem__(self, key: str) -> Any:
        return self._data[key]

    def __setitem__(self, key: str, value: Any) -> None:
        new_cost = self._cost(key, value)
        old_cost = self._costs.get(key, 0)
        delta = new_cost - old_cost
        if key not in self._data and len(self._data) >= self.max_entries:
            self._raise_capacity("entry count", key, new_cost)
        if self.accounted_bytes + delta > self.max_bytes:
            self._raise_capacity("byte budget", key, max(new_cost, delta))
        self._data[key] = value
        self._costs[key] = new_cost
        self.accounted_bytes += delta

    def __delitem__(self, key: str) -> None:
        self.accounted_bytes -= self._costs.pop(key)
        del self._data[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._data)

    def __len__(self) -> int:
        return len(self._data)

    def memory_snapshot(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "kind": "map",
            "entries": len(self._data),
            "max_entries": self.max_entries,
            "accounted_bytes": self.accounted_bytes,
            "max_bytes": self.max_bytes,
            "rejection_count": self.rejection_count,
            "count_utilization": round(len(self._data) / self.max_entries, 6),
            "byte_utilization": round(self.accounted_bytes / self.max_bytes, 6),
        }


class BoundedQueue:
    """FIFO queue with count and byte caps."""

    def __init__(self, name: str, max_items: int, max_bytes: int, *, overhead_per_item: int = 48):
        self.name = name
        self.max_items = max_items
        self.max_bytes = max_bytes
        self.overhead_per_item = overhead_per_item
        self._items: deque[Any] = deque()
        self._costs: deque[int] = deque()
        self.accounted_bytes = 0
        self.rejection_count = 0

    def _cost(self, item: Any) -> int:
        return stable_byte_size(item) + self.overhead_per_item

    def push(self, item: Any) -> None:
        cost = self._cost(item)
        if len(self._items) >= self.max_items:
            self.rejection_count += 1
            raise CapacityExceeded(
                f"{self.name} queue count limit exceeded",
                details={"registry": self.name, "items": len(self._items), "max_items": self.max_items},
            )
        if self.accounted_bytes + cost > self.max_bytes:
            self.rejection_count += 1
            raise CapacityExceeded(
                f"{self.name} queue byte limit exceeded",
                details={
                    "registry": self.name,
                    "needed_bytes": cost,
                    "used_bytes": self.accounted_bytes,
                    "max_bytes": self.max_bytes,
                },
            )
        self._items.append(item)
        self._costs.append(cost)
        self.accounted_bytes += cost

    def pop(self) -> Any:
        cost = self._costs.popleft()
        self.accounted_bytes -= cost
        return self._items.popleft()

    def peek(self) -> Any:
        return self._items[0]

    def clear(self) -> None:
        self._items.clear()
        self._costs.clear()
        self.accounted_bytes = 0

    def __len__(self) -> int:
        return len(self._items)

    def __iter__(self) -> Iterator[Any]:
        return iter(self._items)

    def memory_snapshot(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "kind": "queue",
            "entries": len(self._items),
            "max_entries": self.max_items,
            "accounted_bytes": self.accounted_bytes,
            "max_bytes": self.max_bytes,
            "rejection_count": self.rejection_count,
            "count_utilization": round(len(self._items) / self.max_items, 6),
            "byte_utilization": round(self.accounted_bytes / self.max_bytes, 6),
        }


class BoundedRing:
    """Lossy-oldest ring for trace events; it still has a hard byte cap."""

    def __init__(self, name: str, max_items: int, max_bytes: int):
        self.name = name
        self.max_items = max_items
        self.max_bytes = max_bytes
        self._items: deque[Any] = deque()
        self._costs: deque[int] = deque()
        self.accounted_bytes = 0
        self.eviction_count = 0

    def append(self, item: Any) -> None:
        cost = stable_byte_size(item) + 32
        while self._items and (len(self._items) >= self.max_items or self.accounted_bytes + cost > self.max_bytes):
            self.accounted_bytes -= self._costs.popleft()
            self._items.popleft()
            self.eviction_count += 1
        self._items.append(item)
        self._costs.append(cost)
        self.accounted_bytes += cost

    def __len__(self) -> int:
        return len(self._items)

    def __iter__(self) -> Iterator[Any]:
        return iter(self._items)

    def memory_snapshot(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "kind": "ring",
            "entries": len(self._items),
            "max_entries": self.max_items,
            "accounted_bytes": self.accounted_bytes,
            "max_bytes": self.max_bytes,
            "eviction_count": self.eviction_count,
        }
