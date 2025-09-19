"""Helpers for coercing instances based on field specifications."""
from __future__ import annotations
import base64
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
        s = "" if value is None else str(value)
        if len(s) < spec["size"]:
            s = s + ("x" * (spec["size"] - len(s)))
        elif len(s) > spec["size"]:
            s = s[: spec["size"]]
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

    s = str(value)
    return s if s != "" else (spec.get("name") or "val")
