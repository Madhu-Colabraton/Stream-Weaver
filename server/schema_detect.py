from __future__ import annotations

from collections import OrderedDict
from typing import Any


JSON_TYPE_VALUES = {"object", "array", "string", "number", "integer", "boolean", "null"}
JSON_KEYWORDS = {
    "$schema",
    "$id",
    "$ref",
    "$defs",
    "definitions",
    "properties",
    "required",
    "patternProperties",
    "additionalProperties",
    "dependencies",
    "dependentSchemas",
    "dependentRequired",
    "propertyNames",
    "contains",
    "if",
    "then",
    "else",
    "allOf",
    "anyOf",
    "oneOf",
    "not",
    "unevaluatedProperties",
    "unevaluatedItems",
    "prefixItems",
    "minItems",
    "maxItems",
    "uniqueItems",
    "minLength",
    "maxLength",
    "pattern",
    "format",
    "minimum",
    "maximum",
    "exclusiveMinimum",
    "exclusiveMaximum",
    "multipleOf",
    "enum",
    "const",
}

JSON_NESTED_MAP_KEYS = {
    "properties",
    "patternProperties",
    "definitions",
    "$defs",
    "dependencies",
    "dependentSchemas",
}
JSON_NESTED_SCHEMA_KEYS = {
    "items",
    "contains",
    "if",
    "then",
    "else",
    "allOf",
    "anyOf",
    "oneOf",
    "not",
    "additionalProperties",
    "propertyNames",
    "unevaluatedProperties",
    "unevaluatedItems",
    "prefixItems",
}

JSON_METADATA_ONLY_KEYS = {
    "title",
    "description",
    "default",
    "examples",
    "deprecated",
    "readOnly",
    "writeOnly",
    "$comment",
}

AVRO_PRIMITIVES = {
    "null",
    "boolean",
    "int",
    "long",
    "float",
    "double",
    "bytes",
    "string",
}
AVRO_COMPLEX_TYPES = {"record", "enum", "fixed", "array", "map"}


def detect_schema_kind_or_fail(data: OrderedDict) -> str:
    """Best-effort schema kind detector for JSON Schema vs. Avro."""

    # JSON Schema permits boolean schemas (``true`` / ``false``). Treat these as
    # JSON without attempting heuristic scoring so they do not raise an
    # ``Unrecognized schema`` error.
    if isinstance(data, bool):
        return "json"

    json_score = _score_json_schema(data)
    avro_score = _score_avro_schema(data)

    if avro_score >= max(json_score + 2.0, 3.0):
        return "avro"
    if json_score >= max(avro_score + 1.0, 0.5):
        return "json"
    if json_score > 0 and avro_score == 0:
        return "json"
    if json_score > 0 and avro_score > 0:
        return "json"
    if avro_score > 0:
        return "avro"
    if isinstance(data, dict) and not set(data) - JSON_METADATA_ONLY_KEYS:
        return "json"

    if isinstance(data, dict):
        raise ValueError(
            "Unrecognized schema: does not conform to JSON Schema or Avro."
        )

    raise ValueError("Unrecognized schema: does not conform to JSON Schema or Avro.")


def _score_json_schema(node: Any) -> float:
    if not isinstance(node, dict):
        return 0.0

    score = 0.0
    keys = set(node.keys())

    score += float(len(keys & JSON_KEYWORDS)) * 2.0

    t = node.get("type")
    if isinstance(t, str) and t in JSON_TYPE_VALUES:
        score += 3.0
    elif isinstance(t, list):
        score += sum(
            1.0
            for branch in t
            if isinstance(branch, str) and branch in JSON_TYPE_VALUES
        )
    elif isinstance(t, dict):
        score += 0.5 * _score_json_schema(t)

    if "enum" in node and isinstance(node.get("enum"), list):
        score += 1.5
    if "const" in node:
        score += 1.0
    if "format" in node:
        score += 1.0
    if "pattern" in node:
        score += 1.0
    if any(
        k in node
        for k in (
            "minimum",
            "maximum",
            "exclusiveMinimum",
            "exclusiveMaximum",
            "multipleOf",
        )
    ):
        score += 1.5
    if any(k in node for k in ("minLength", "maxLength")):
        score += 1.0
    if any(k in node for k in ("minItems", "maxItems", "uniqueItems")):
        score += 1.0
    if any(k in node for k in ("minProperties", "maxProperties")):
        score += 1.0

    for key in JSON_NESTED_MAP_KEYS:
        value = node.get(key)
        if isinstance(value, dict):
            for child in value.values():
                score += 0.5 * _score_json_schema(child)

    for key in JSON_NESTED_SCHEMA_KEYS:
        value = node.get(key)
        if isinstance(value, list):
            for child in value:
                if isinstance(child, (dict, list)):
                    score += 0.5 * _score_json_schema(child)
        elif isinstance(value, dict):
            score += 0.5 * _score_json_schema(value)

    return score


def _score_avro_schema(node: Any) -> float:
    if isinstance(node, str):
        lowered = node.lower()
        if lowered in AVRO_PRIMITIVES:
            return 3.0
        if "." in node:
            return 2.0
        return 0.0

    if isinstance(node, list):
        if not node:
            return 0.0
        score = 2.0
        for branch in node:
            score += 0.5 * _score_avro_schema(branch)
        return score

    if not isinstance(node, dict):
        return 0.0

    score = 0.0
    t = node.get("type")

    if isinstance(t, str):
        lowered = t.lower()
        if lowered in AVRO_COMPLEX_TYPES:
            score += 4.0
            if lowered == "record":
                fields = node.get("fields")
                if isinstance(fields, list):
                    score += 3.0
                    for field in fields:
                        if isinstance(field, dict) and "type" in field:
                            score += 0.5 * _score_avro_schema(field["type"])
            elif lowered == "enum":
                if isinstance(node.get("symbols"), list):
                    score += 2.0
            elif lowered == "fixed":
                if isinstance(node.get("size"), int):
                    score += 2.0
            elif lowered == "array":
                items = node.get("items")
                if items is not None:
                    score += 1.5
                    score += 0.5 * _score_avro_schema(items)
            elif lowered == "map":
                values = node.get("values")
                if values is not None:
                    score += 1.5
                    score += 0.5 * _score_avro_schema(values)
        elif lowered in AVRO_PRIMITIVES:
            score += 1.5
        elif "." in t:
            score += 2.0
    elif isinstance(t, dict):
        score += 0.5 * _score_avro_schema(t)
    elif isinstance(t, list):
        score += 2.0
        for branch in t:
            score += 0.5 * _score_avro_schema(branch)

    if "fields" in node and not (isinstance(t, str) and t.lower() == "record"):
        fields = node.get("fields")
        if isinstance(fields, list):
            score += 1.0
            for field in fields:
                if isinstance(field, dict) and "type" in field:
                    score += 0.5 * _score_avro_schema(field["type"])

    if "symbols" in node and not (isinstance(t, str) and t.lower() == "enum"):
        score += 1.0

    if "values" in node and not (isinstance(t, str) and t.lower() == "map"):
        score += 0.5 * _score_avro_schema(node["values"])

    if "items" in node and not (isinstance(t, str) and t.lower() == "array"):
        score += 0.5 * _score_avro_schema(node["items"])

    for key in ("namespace", "logicalType", "aliases", "doc", "order"):
        if key in node:
            score += 1.0

    return score
