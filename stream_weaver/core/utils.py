"""General-purpose helpers used across the Stream-Weaver core."""

from __future__ import annotations

from enum import Enum
from typing import Any


def enum_value(raw: Any) -> Any:
    """Return the underlying value for enums while leaving other objects unchanged."""

    return raw.value if isinstance(raw, Enum) else raw
