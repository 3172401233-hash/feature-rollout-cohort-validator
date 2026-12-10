"""Deterministic canonical JSON, digests, and stable bucket selection."""

from __future__ import annotations

import hashlib
import json
from dataclasses import is_dataclass
from enum import Enum
from typing import Any


def canonical_json(value: Any) -> str:
    def default(item: Any) -> Any:
        if isinstance(item, Enum):
            return item.value
        if is_dataclass(item):
            return {
                field.name: getattr(item, field.name)
                for field in item.__dataclass_fields__.values()
            }
        if isinstance(item, (bytes, bytearray)):
            return bytes(item).hex()
        if hasattr(item, "to_dict"):
            return item.to_dict()
        raise TypeError(f"cannot canonicalize {type(item)!r}")

    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        default=default,
    )


def sha256_hex(data: str | bytes | bytearray | memoryview) -> str:
    if isinstance(data, str):
        data = data.encode("utf-8")
    return hashlib.sha256(bytes(data)).hexdigest()


def digest_value(value: Any) -> str:
    return sha256_hex(canonical_json(value))


def stable_bucket(*parts: str, modulus: int = 10_000) -> int:
    """Return a stable integer bucket in ``[0, modulus)``.

    Python's built-in ``hash`` is salted per process and therefore must not be
    used for cohort assignment.
    """

    material = "\x1f".join(str(part) for part in parts)
    digest = hashlib.sha256(material.encode("utf-8")).hexdigest()
    return int(digest[:16], 16) % modulus
