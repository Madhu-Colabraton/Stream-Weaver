"""Schema inference helpers for raw instance payloads."""

from __future__ import annotations

import json
import math
from collections import OrderedDict
from typing import Any, Iterable, Mapping, MutableMapping, Sequence


def infer_schema_from_payload(
    raw_text: str,
    *,
    source_name: str | None = None,
) -> tuple[str, OrderedDict[str, Any], Any] | None:
    """Infer a schema kind, flattened schema, and sample record from JSON data.

    The ``raw_text`` argument must contain JSON data representing either a single
    record or an array of records. When inference succeeds the returned schema is
    compatible with :func:`server.field_spec.build_json_field_specs` /
    :func:`server.field_spec.build_avro_field_specs`.
    """

    try:
        data = json.loads(raw_text, object_pairs_hook=OrderedDict)
    except json.JSONDecodeError:
        return None

    record = _first_record(data)
    if record is None:
        return None

    if _should_infer_avro(source_name):
        kind = "avro"
        schema = _build_avro_schema(record, source_name)
    else:
        kind = "json"
        schema = _build_json_schema(record)

    if schema is None:
        return None

    return kind, schema, record


def _first_record(data: Any) -> Any | None:
    if isinstance(data, Mapping):
        return data
    if isinstance(data, Sequence) and not isinstance(data, (str, bytes, bytearray)):
        for entry in data:
            if entry is None:
                continue
            if isinstance(entry, Mapping):
                return entry
            # Permit primitive entries for top-level arrays; fall back to the
            # first non-``None`` item.
            return entry
    return None


def _should_infer_avro(source_name: str | None) -> bool:
    if not source_name:
        return False
    lowered = source_name.lower()
    return lowered.endswith(".avro") or lowered.endswith(".avsc")


def _build_json_schema(record: Any) -> OrderedDict[str, Any] | None:
    schema = OrderedDict()
    node = _infer_json_node(record)
    if not isinstance(node, MutableMapping):
        return None
    schema.update(node)
    return schema


def _infer_json_node(value: Any) -> Any:
    if isinstance(value, Mapping):
        properties = OrderedDict()
        for key, child in value.items():
            properties[str(key)] = _infer_json_node(child)
        schema = OrderedDict([("type", "object")])
        schema["properties"] = properties
        return schema

    if isinstance(value, list):
        items_schema = None
        for item in value:
            if item is None:
                continue
            items_schema = _infer_json_node(item)
            break
        if items_schema is None:
            items_schema = {"type": "string"}
        schema = OrderedDict([("type", "array")])
        schema["items"] = items_schema
        return schema

    if isinstance(value, bool):
        return OrderedDict([("type", "boolean")])

    if isinstance(value, int) and not isinstance(value, bool):
        return OrderedDict([("type", "integer")])

    if isinstance(value, float) and not math.isinf(value) and not math.isnan(value):
        return OrderedDict([("type", "number")])

    if value is None:
        return OrderedDict([("type", ["null", "string"])])

    return OrderedDict([("type", "string")])


def _build_avro_schema(
    record: Any, source_name: str | None
) -> OrderedDict[str, Any] | None:
    if not isinstance(record, Mapping):
        return None

    fields = []
    for key, value in record.items():
        field_type = _infer_avro_type(value, path=(str(key),))
        if field_type is None:
            continue
        entry = OrderedDict([("name", str(key)), ("type", field_type)])
        if value is None:
            entry["default"] = None
        fields.append(entry)

    if not fields:
        return None

    record_name = _build_record_name(source_name)
    return OrderedDict([("type", "record"), ("name", record_name), ("fields", fields)])


def _infer_avro_type(value: Any, path: Sequence[str]) -> Any:
    if isinstance(value, Mapping):
        fields = []
        for key, child in value.items():
            child_type = _infer_avro_type(child, path=(*path, str(key)))
            if child_type is None:
                continue
            entry = OrderedDict([("name", str(key)), ("type", child_type)])
            if child is None:
                entry["default"] = None
            fields.append(entry)
        name = _build_nested_record_name(path)
        return OrderedDict(
            [("type", "record"), ("name", name), ("fields", fields or [])]
        )

    if isinstance(value, list):
        branch = None
        for item in value:
            if item is None:
                continue
            branch = _infer_avro_type(item, path=(*path, "items"))
            break
        if branch is None:
            branch = "string"
        return OrderedDict([("type", "array"), ("items", branch)])

    primitive = _infer_avro_primitive(value)
    if value is None:
        return ["null", primitive]
    return primitive


def _infer_avro_primitive(value: Any) -> Any:
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int) and not isinstance(value, bool):
        if -2147483648 <= value <= 2147483647:
            return "int"
        return "long"
    if isinstance(value, float) and not math.isinf(value) and not math.isnan(value):
        return "double"
    if isinstance(value, (bytes, bytearray)):
        return "bytes"
    if value is None:
        return "string"
    return "string"


def _build_record_name(source_name: str | None) -> str:
    if source_name:
        candidate = _sanitize_avro_name(source_name.rsplit(".", 1)[0])
        if candidate:
            return f"Inferred{candidate}Record"
    return "InferredRecord"


def _build_nested_record_name(path: Iterable[str]) -> str:
    segments = [segment for segment in path if segment]
    if not segments:
        return "InferredNestedRecord"
    candidate = "_".join(_sanitize_avro_name(seg) for seg in segments)
    if not candidate:
        return "InferredNestedRecord"
    return f"Inferred_{candidate}_Record"


def _sanitize_avro_name(name: str) -> str:
    cleaned = [ch if ch.isalnum() or ch == "_" else "_" for ch in str(name)]
    if not cleaned:
        return ""
    if cleaned[0].isdigit():
        cleaned.insert(0, "_")
    return "".join(cleaned)
