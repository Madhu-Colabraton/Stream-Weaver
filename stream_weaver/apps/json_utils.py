"""Utilities for rendering JSON-safe payloads across applications."""

from __future__ import annotations

import base64
from collections import OrderedDict
from collections.abc import Mapping, Sequence
from datetime import date, datetime, time
from decimal import Decimal
from typing import Any
from uuid import UUID

_JSON_SAFE_PRIMITIVE_TYPES = (str, int, float, bool, type(None))
_JSON_SAFE_BYTES_TYPES = (bytes, bytearray, memoryview)
_JSON_SAFE_TEMPORAL_TYPES = (datetime, date, time)
_JSON_SAFE_SCALAR_FALLBACK_TYPES = (Decimal, UUID)


def _encode_bytes(value: bytes) -> str:
    if not value:
        return ""
    return base64.b64encode(value).decode("ascii")


def _json_safe(value: Any) -> Any:
    if isinstance(value, _JSON_SAFE_PRIMITIVE_TYPES):
        return value

    if isinstance(value, _JSON_SAFE_BYTES_TYPES):
        return _encode_bytes(bytes(value))

    if isinstance(value, _JSON_SAFE_TEMPORAL_TYPES):
        return value.isoformat()

    if isinstance(value, _JSON_SAFE_SCALAR_FALLBACK_TYPES):
        return str(value)

    if isinstance(value, OrderedDict):
        return OrderedDict(
            (str(key), _json_safe(child)) for key, child in value.items()
        )

    if isinstance(value, Mapping):
        return {str(key): _json_safe(child) for key, child in value.items()}

    if isinstance(value, Sequence) and not isinstance(
        value, (str, bytes, bytearray, memoryview)
    ):
        return [_json_safe(child) for child in value]

    if isinstance(value, (set, frozenset)):
        return [_json_safe(child) for child in value]

    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")


def json_safe_data(value: Any) -> Any:
    """Return a JSON-friendly representation of ``value``."""

    return _json_safe(value)


def json_safe_populated(value: Any) -> Any:
    """Backwards-compatible helper used by Schema-Studio responses."""

    return _json_safe(value)
