"""Helpers for coercing instances based on field specifications."""
from __future__ import annotations

import base64
import json
from datetime import date, datetime, time, timezone
from typing import Any, Dict, Optional, Tuple


_EPOCH_DATE = date(1970, 1, 1)
_EPOCH_DATETIME_UTC = datetime(1970, 1, 1, tzinfo=timezone.utc)
_EPOCH_DATETIME_LOCAL = datetime(1970, 1, 1)
_UNSET = object()


def _decimal_spec(spec: Dict[str, Any]) -> Optional[Tuple[Optional[int], int]]:
    logical = str(spec.get("logicalType") or "").lower()
    if logical != "decimal":
        return None

    precision_val = spec.get("precision")
    try:
        precision = int(precision_val)
        if precision <= 0:
            precision = None
    except (TypeError, ValueError):
        precision = None

    scale_val = spec.get("scale")
    try:
        scale = int(scale_val)
    except (TypeError, ValueError):
        scale = 0
    if scale < 0:
        scale = 0
    if precision is not None and scale > precision:
        scale = precision
    return (precision, scale)


def _normalize_decimal_string(value: Any, scale: int, precision: Optional[int]) -> Optional[str]:
    if value is None:
        return None

    if isinstance(value, (bytes, bytearray, memoryview)):
        s = bytes(value).decode("utf-8", errors="ignore")
    elif isinstance(value, (list, tuple)):
        try:
            s = bytes(int(v) & 0xFF for v in value).decode("utf-8", errors="ignore")
        except Exception:  # pragma: no cover - defensive
            s = ""
    else:
        s = str(value)

    stripped = s.strip()
    if stripped == "":
        return None

    negative = False
    if stripped[0] in "+-":
        negative = stripped[0] == "-"
        stripped = stripped[1:]

    if stripped == "":
        return None

    if stripped.count(".") > 1:
        return None

    whole, _, frac = stripped.partition(".")
    if whole == "":
        whole = "0"
    if not whole.isdigit():
        return None

    frac = frac or ""
    if frac and not frac.isdigit():
        return None

    if len(frac) > scale:
        return None

    padded_frac = frac + "0" * max(0, scale - len(frac))
    if scale == 0:
        padded_frac = ""

    unscaled = (whole + padded_frac).lstrip("0") or "0"
    if precision is not None and len(unscaled) > precision:
        return None

    normalized_whole = whole.lstrip("0") or "0"
    normalized = normalized_whole
    if padded_frac:
        normalized = f"{normalized}.{padded_frac}"

    if negative and unscaled != "0":
        normalized = f"-{normalized}"

    return normalized


def _decimal_string_to_unscaled(value: str, scale: int) -> int:
    negative = value.startswith("-")
    if negative:
        value = value[1:]
    whole, _, frac = value.partition(".")
    frac = frac or ""
    if scale > 0 and len(frac) < scale:
        frac = frac + "0" * (scale - len(frac))
    elif scale == 0:
        frac = ""
    unscaled = int((whole + frac) or "0")
    return -unscaled if negative else unscaled


def _encode_decimal_unscaled(unscaled: int, size: Optional[int] = None) -> bytes:
    if size is None:
        length = 1
        while True:
            try:
                return unscaled.to_bytes(length, "big", signed=True)
            except OverflowError:  # pragma: no cover - defensive
                length += 1
    if size <= 0:
        return b""
    try:
        return unscaled.to_bytes(size, "big", signed=True)
    except OverflowError:  # pragma: no cover - defensive
        return b""


def _coerce_decimal_bytes(value: Any, spec: Dict[str, Any], base_type: str) -> bytes:
    info = _decimal_spec(spec)
    if not info:
        return b""
    precision, scale = info
    scale = scale or 0
    size = int(spec.get("size")) if base_type == "fixed" and isinstance(spec.get("size"), int) else None

    if isinstance(value, (bytes, bytearray, memoryview)):
        data = bytes(value)
    elif isinstance(value, list):
        try:
            data = bytes(int(v) & 0xFF for v in value)
        except Exception:  # pragma: no cover - defensive
            data = b""
    else:
        normalized = _normalize_decimal_string(value, scale, precision)
        if normalized is None:
            normalized = _normalize_decimal_string("0", scale, precision)
        if normalized is None:
            return b""
        unscaled = _decimal_string_to_unscaled(normalized, scale)
        return _encode_decimal_unscaled(unscaled, size)

    if size is not None:
        if len(data) < size:
            pad_byte = b"\xFF" if (len(data) > 0 and (data[0] & 0x80)) else b"\x00"
            data = pad_byte * (size - len(data)) + data
        elif len(data) > size:
            data = data[-size:]
    return data


def _hex_string_to_bytes(value: str) -> Optional[bytes]:
    stripped = (value or "").strip()
    if stripped == "":
        return b""
    compact = "".join(stripped.split())
    if len(compact) % 2 != 0:
        return None
    try:
        return bytes.fromhex(compact)
    except ValueError:
        return None


def _ensure_bytes_value(value: Any) -> bytes:
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    if isinstance(value, (list, tuple)):
        try:
            return bytes(int(v) & 0xFF for v in value)
        except Exception:  # pragma: no cover - defensive
            return b""
    if isinstance(value, int):
        if value == 0:
            return b"\x00"
        length = max(1, (value.bit_length() + 8) // 8)
        try:
            return value.to_bytes(length, "big", signed=True)
        except OverflowError:  # pragma: no cover - defensive
            return b""
    if isinstance(value, str):
        stripped = value.strip()
        if stripped == "":
            return b""
        hex_bytes = _hex_string_to_bytes(stripped)
        if hex_bytes is not None:
            return hex_bytes
        try:
            return base64.b64decode(stripped, validate=True)
        except Exception:  # pragma: no cover - defensive
            return b""
    return b""


def _coerce_date_logical(value: Any) -> Any:
    if isinstance(value, datetime):
        value = value.date()
    if isinstance(value, date) and not isinstance(value, datetime):
        delta = value - _EPOCH_DATE
        return delta.days
    return _UNSET


def _coerce_time_logical(value: Any, logical_type: str) -> Any:
    if isinstance(value, datetime):
        value = value.time()
    if isinstance(value, time):
        if value.tzinfo is not None:
            value = value.replace(tzinfo=None)
        total_seconds = value.hour * 3600 + value.minute * 60 + value.second
        micros = value.microsecond
        if logical_type.endswith("nanos"):
            return total_seconds * 1_000_000_000 + micros * 1_000
        if logical_type.endswith("micros"):
            return total_seconds * 1_000_000 + micros
        return total_seconds * 1_000 + micros // 1_000
    return _UNSET


def _normalize_timestamp_input(value: datetime, is_local: bool) -> datetime:
    if is_local:
        if value.tzinfo is not None:
            return value.astimezone(timezone.utc).replace(tzinfo=None)
        return value
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _coerce_timestamp_logical(value: Any, logical_type: str) -> Any:
    if isinstance(value, datetime):
        is_local = logical_type.startswith("local-")
        normalized = _normalize_timestamp_input(value, is_local)
        epoch = _EPOCH_DATETIME_LOCAL if is_local else _EPOCH_DATETIME_UTC
        delta = normalized - epoch
        total_seconds = delta.days * 86400 + delta.seconds
        if logical_type.endswith("nanos"):
            return total_seconds * 1_000_000_000 + delta.microseconds * 1_000
        if logical_type.endswith("micros"):
            return total_seconds * 1_000_000 + delta.microseconds
        return total_seconds * 1_000 + delta.microseconds // 1_000
    return _UNSET


def _ensure_avro_integer_range(value: int, spec: Dict[str, Any] | None) -> None:
    if not spec:
        return

    type_label = str(spec.get("type") or "").lower()
    if type_label == "int":
        low, high = -2**31, 2**31 - 1
    elif type_label == "long":
        low, high = -2**63, 2**63 - 1
    else:
        return

    if value < low or value > high:
        field_label = spec.get("name") or spec.get("path") or "value"
        raise ValueError(
            (
                f"Avro validation error at '{field_label}': {value} is outside the valid range "
                f"for Avro '{type_label}' ({low} to {high})."
            )
        )


from server.field_spec import build_json_field_specs, build_avro_field_specs


def coerce_instance_by_fields(kind: str, schema: Dict[str, Any], instance: Dict[str, Any]) -> Dict[str, Any]:
    """Defensive server-side type coercion using ordered field specs."""

    fields = build_json_field_specs(schema) if kind == "json" else build_avro_field_specs(schema)
    by_name = {field["name"]: field for field in fields}

    out: Dict[str, Any] = {}
    for key, value in instance.items():
        spec = by_name.get(key)
        out[key] = _coerce_value(value, spec)
    return out


def _coerce_value(value: Any, spec: Dict[str, Any] | None) -> Any:
    if not spec:
        return value

    t = str(spec.get("type", "")).lower()
    allow_null = bool(spec.get("nullable")) or t == "null"

    logical_type = str(spec.get("logicalType") or "").lower()
    if logical_type == "decimal" and t in {"bytes", "fixed"}:
        return _coerce_decimal_bytes(value, spec, t)

    if logical_type == "date":
        converted = _coerce_date_logical(value)
        if converted is not _UNSET:
            value = converted

    if logical_type in {"time-millis", "time-micros", "time-nanos"}:
        converted = _coerce_time_logical(value, logical_type)
        if converted is not _UNSET:
            value = converted

    if logical_type in {
        "timestamp-millis",
        "timestamp-micros",
        "timestamp-nanos",
        "local-timestamp-millis",
        "local-timestamp-micros",
        "local-timestamp-nanos",
    }:
        converted = _coerce_timestamp_logical(value, logical_type)
        if converted is not _UNSET:
            value = converted

    if value is None:
        if allow_null:
            return None
        value = ""

    if isinstance(value, str):
        stripped = value.strip()
        if allow_null and (stripped == "" or stripped.lower() == "null"):
            return None
        value = stripped

    if t == "null":
        return None

    if t == "list":
        t = "array"
    if t in ("dictionary", "dict"):
        t = "map"

    if spec.get("enum"):
        return str(value)

    if t == "bytes":
        return _ensure_bytes_value(value)

    if t == "fixed" and isinstance(spec.get("size"), int) and spec["size"] > 0:
        size = int(spec["size"])
        logical_type = str(spec.get("logicalType") or "").lower()
        expects_hex = logical_type != "decimal"

        if expects_hex:
            data = _ensure_bytes_value(value)
            if len(data) < size:
                data = data.ljust(size, b"\x00")
            elif len(data) > size:
                data = data[:size]
            return data

        s = "" if value is None else str(value)
        if len(s) < size:
            s = s + ("x" * (size - len(s)))
        elif len(s) > size:
            s = s[:size]
        return s.encode("latin1", errors="ignore")

    if t in ("integer", "int", "long"):
        try:
            coerced = int(value)
        except Exception:  # pragma: no cover - defensive fallback
            return 0

        _ensure_avro_integer_range(coerced, spec)
        return coerced

    if t in ("number", "float", "double", "decimal"):
        try:
            return float(value)
        except Exception:  # pragma: no cover - defensive fallback
            return 0.0

    if t in ("boolean",):
        if isinstance(value, bool):
            return value
        return str(value).lower() == "true"

    if t in ("array",):
        return value if isinstance(value, list) else []

    if t in ("object", "map"):
        if isinstance(value, dict):
            return value
        if isinstance(value, str):
            trimmed = value.strip()
            if trimmed.startswith("{") or trimmed.startswith("["):
                try:
                    parsed = json.loads(trimmed)
                except json.JSONDecodeError:
                    return {}
                if isinstance(parsed, dict):
                    return parsed
                if t == "object" and isinstance(parsed, list):
                    return parsed
            return {}
        return {}

    if isinstance(value, str) and t not in ("string", "bytes", "fixed", "uuid"):
        trimmed = value.strip()
        if trimmed.startswith("{") or trimmed.startswith("["):
            try:
                parsed = json.loads(trimmed)
                return parsed
            except json.JSONDecodeError:
                pass

    s = str(value)
    return s if s != "" else (spec.get("name") or "val")
