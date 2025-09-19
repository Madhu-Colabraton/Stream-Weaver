"""Helpers for coercing instances based on field specifications."""
from __future__ import annotations

import base64
import json
from typing import Any, Dict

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
        if isinstance(value, (bytes, bytearray, memoryview)):
            return bytes(value)
        if isinstance(value, str):
            stripped = value.strip()
            if stripped == "":
                return b""
            try:
                return base64.b64decode(stripped, validate=True)
            except Exception:  # pragma: no cover - defensive fallback
                return b""
        if isinstance(value, (list, tuple)):
            try:
                return bytes(int(v) & 0xFF for v in value)
            except Exception:  # pragma: no cover - defensive fallback
                return b""
        return bytes(str(value), "utf-8", errors="ignore")

    if t == "fixed" and isinstance(spec.get("size"), int) and spec["size"] > 0:
        size = int(spec["size"])
        logical_type = str(spec.get("logicalType") or "").lower()
        expects_base64 = logical_type in {"decimal", "duration"}

        if expects_base64:
            if isinstance(value, (bytes, bytearray, memoryview)):
                data = bytes(value)
            else:
                s = "" if value is None else str(value).strip()
                if s == "":
                    data = b"\x00" * size
                else:
                    try:
                        data = base64.b64decode(s, validate=True)
                    except Exception:  # pragma: no cover - defensive fallback
                        data = b""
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
            return int(value)
        except Exception:  # pragma: no cover - defensive fallback
            return 0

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
        return value if isinstance(value, dict) else {}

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
