"""Real in-memory bounded maps and queues with entry and byte budgets."""

from __future__ import annotations

import sys
from collections import OrderedDict, deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Iterator

from .errors import CapacityExceeded


def deep_size(value: Any, seen: set[int] | None = None) -> int:
    """Approximate the live Python memory occupied by an immutable graph."""

    if seen is None:
        seen = set()
    value_id = id(value)
    if value_id in seen:
        return 0
    seen.add(value_id)

    size = sys.getsizeof(value)
    if isinstance(value, Enum) or isinstance(value, type):
        return size
    if isinstance(value, dict):
        for key, item in value.items():
            size += deep_size(key, seen) + deep_size(item, seen)
    elif isinstance(value, (list, tuple, set, frozenset)):
        for item in value:
            size += deep_size(item, seen)
    elif hasattr(value, "__dataclass_fields__"):
        for field_info in value.__dataclass_fields__.values():
            try:
                item = getattr(value, field_info.name)
            except AttributeError:
                continue
            size += deep_size(item, seen)
    elif hasattr(value, "__dict__"):
        for item in vars(value).values():
            size += deep_size(item, seen)
    return size


@dataclass
class BoundedMap:
    name: str
    max_entries: int
    max_bytes: int
    overflow: str = "reject"
    _data: OrderedDict[str, Any] = field(default_factory=OrderedDict, repr=False)
    _sizes: dict[str, int] = field(default_factory=dict, repr=False)
    used_bytes: int = 0
    peak_bytes: int = 0
    peak_entries: int = 0
    rejected: int = 0
    evicted: int = 0

    def __post_init__(self) -> None:
        if self.max_entries <= 0 or self.max_bytes <= 0:
            raise ValueError("bounded container limits must be positive")
        if self.overflow not in {"reject", "lru"}:
            raise ValueError("overflow must be 'reject' or 'lru'")

    @staticmethod
    def _measure(key: str, value: Any) -> int:
        return deep_size(key) + deep_size(value)

    def put(self, key: str, value: Any) -> Any:
        if key in self._data:
            old_size = self._sizes[key]
            new_size = self._measure(key, value)
            self.used_bytes += new_size - old_size
            self._data[key] = value
            self._sizes[key] = new_size
            self._data.move_to_end(key)
            self.peak_bytes = max(self.peak_bytes, self.used_bytes)
            return value

        size = self._measure(key, value)
        while len(self._data) >= self.max_entries or self.used_bytes + size > self.max_bytes:
            if self.overflow != "lru" or not self._data:
                self.rejected += 1
                raise CapacityExceeded(
                    f"{self.name} reached hard limit: "
                    f"entries={len(self._data)}/{self.max_entries}, "
                    f"bytes={self.used_bytes + size}/{self.max_bytes}"
                )
            oldest_key, _ = self._data.popitem(last=False)
            self.used_bytes -= self._sizes.pop(oldest_key)
            self.evicted += 1

        self._data[key] = value
        self._sizes[key] = size
        self.used_bytes += size
        self.peak_entries = max(self.peak_entries, len(self._data))
        self.peak_bytes = max(self.peak_bytes, self.used_bytes)
        return value

    def get(self, key: str, default: Any = None) -> Any:
        if key not in self._data:
            return default
        self._data.move_to_end(key)
        return self._data[key]

    def require(self, key: str) -> Any:
        if key not in self._data:
            raise KeyError(f"{self.name} missing key {key!r}")
        self._data.move_to_end(key)
        return self._data[key]

    def __getitem__(self, key: str) -> Any:
        return self.require(key)

    def __contains__(self, key: object) -> bool:
        return key in self._data

    def __len__(self) -> int:
        return len(self._data)

    def __iter__(self) -> Iterator[str]:
        return iter(self._data)

    def keys(self) -> KeysView[str]:
        return self._data.keys()

    def values(self) -> ValuesView[Any]:
        return self._data.values()

    def items(self) -> ItemsView[str, Any]:
        return self._data.items()

    def pop(self, key: str) -> Any:
        value = self._data.pop(key)
        self.used_bytes -= self._sizes.pop(key)
        return value

    def snapshot(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "entries": len(self._data),
            "max_entries": self.max_entries,
            "used_bytes": self.used_bytes,
            "peak_bytes": self.peak_bytes,
            "max_bytes": self.max_bytes,
            "peak_entries": self.peak_entries,
            "rejected": self.rejected,
            "evicted": self.evicted,
            "within_limits": len(self._data) <= self.max_entries
            and self.used_bytes <= self.max_bytes,
        }


# Typed aliases kept simple to avoid importing collections.abc at runtime.
KeysView = Any
ValuesView = Any
ItemsView = Any


@dataclass
class BoundedQueue:
    name: str
    max_items: int
    max_bytes: int
    _items: deque[Any] = field(default_factory=deque, repr=False)
    _sizes: deque[int] = field(default_factory=deque, repr=False)
    used_bytes: int = 0
    peak_bytes: int = 0
    peak_items: int = 0
    total_added: int = 0
    total_completed: int = 0
    total_rejected: int = 0

    def __post_init__(self) -> None:
        if self.max_items <= 0 or self.max_bytes <= 0:
            raise ValueError("queue limits must be positive")

    def put(self, item: Any) -> None:
        size = deep_size(item)
        if len(self._items) >= self.max_items or self.used_bytes + size > self.max_bytes:
            self.total_rejected += 1
            raise CapacityExceeded(
                f"{self.name} queue reached hard limit: "
                f"items={len(self._items)}/{self.max_items}, "
                f"bytes={self.used_bytes + size}/{self.max_bytes}"
            )
        self._items.append(item)
        self._sizes.append(size)
        self.used_bytes += size
        self.total_added += 1
        self.peak_items = max(self.peak_items, len(self._items))
        self.peak_bytes = max(self.peak_bytes, self.used_bytes)

    def put_nowait(self, item: Any) -> bool:
        try:
            self.put(item)
        except CapacityExceeded:
            return False
        return True

    def get(self) -> Any:
        if not self._items:
            raise IndexError(f"{self.name} queue is empty")
        item = self._items.popleft()
        size = self._sizes.popleft()
        self.used_bytes -= size
        self.total_completed += 1
        return item

    def peek(self) -> Any:
        if not self._items:
            raise IndexError(f"{self.name} queue is empty")
        return self._items[0]

    def __len__(self) -> int:
        return len(self._items)

    def snapshot(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "length": len(self._items),
            "max_items": self.max_items,
            "used_bytes": self.used_bytes,
            "peak_bytes": self.peak_bytes,
            "max_bytes": self.max_bytes,
            "peak_items": self.peak_items,
            "total_added": self.total_added,
            "total_completed": self.total_completed,
            "total_rejected": self.total_rejected,
            "within_limits": len(self._items) <= self.max_items
            and self.used_bytes <= self.max_bytes,
        }
