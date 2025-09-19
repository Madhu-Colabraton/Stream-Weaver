# server/validate_export.py
import traceback

from collections import OrderedDict

from jsonschema import Draft202012Validator, Draft7Validator, exceptions as js_exc
from fastavro.schema import parse_schema
from fastavro.validation import validate as avro_validate


def validate_and_render_export(kind: str, schema, instance):
    if kind == "json":
        return _validate_json_instance(schema, instance)
    return _validate_avro_instance(schema, instance)


def _validate_json_instance(schema, instance):
    try:
        Draft202012Validator(schema).validate(instance)
        return instance
    except js_exc.SchemaError:
        Draft7Validator(schema).validate(instance)
        return instance
    except ZeroDivisionError:
        cleaned = _strip_multiple_of_zero(schema)
        Draft202012Validator(cleaned).validate(instance)
        return instance
    except js_exc.ValidationError as e:
        path = "/".join(str(p) for p in e.path)
        where = path or "$"
        raise ValueError(f"JSON validation error at '{where}': {e.message}")


def _validate_avro_instance(schema, instance):
    try:
        parsed = parse_schema(schema)
    except Exception:
        raise ValueError(
            "Avro validation error: parse_schema failed\n" + traceback.format_exc()
        )

    try:
        normalized = _normalize_avro_nulls(parsed, instance)
        # 👇 Correct argument order: datum first, then schema
        avro_validate(normalized, parsed)
        return normalized
    except Exception:
        raise ValueError(
            "Avro validation error: validate() failed\n" + traceback.format_exc()
        )


def _normalize_avro_nulls(schema_node, datum):
    if isinstance(schema_node, (list, tuple)):
        has_null_branch = any(_is_null_branch(branch) for branch in schema_node)
        if has_null_branch and _is_nullish_value(datum):
            return None

        result = datum
        for branch in schema_node:
            if _is_null_branch(branch):
                continue
            result = _normalize_avro_nulls(branch, result)
        return result

    if isinstance(schema_node, dict):
        type_decl = schema_node.get("type")

        if isinstance(type_decl, (list, tuple)):
            return _normalize_avro_nulls(type_decl, datum)

        if isinstance(type_decl, dict):
            return _normalize_avro_nulls(type_decl, datum)

        if isinstance(type_decl, str):
            t = type_decl.lower()
        else:
            t = None

        if t == "record":
            if isinstance(datum, dict):
                for field in schema_node.get("fields", []):
                    name = field.get("name")
                    if name in datum:
                        datum[name] = _normalize_avro_nulls(field.get("type"), datum[name])
            return datum

        if t == "array":
            if isinstance(datum, list):
                item_schema = schema_node.get("items")
                for idx in range(len(datum)):
                    datum[idx] = _normalize_avro_nulls(item_schema, datum[idx])
            return datum

        if t == "map":
            if isinstance(datum, dict):
                value_schema = schema_node.get("values")
                for key in list(datum.keys()):
                    datum[key] = _normalize_avro_nulls(value_schema, datum[key])
            return datum

        if t == "null":
            return None

        return datum

    if isinstance(schema_node, str):
        if schema_node.lower() == "null":
            return None

    return datum


def _is_null_branch(branch):
    if isinstance(branch, str):
        return branch.lower() == "null"
    if isinstance(branch, dict):
        t = branch.get("type")
        if isinstance(t, str):
            return t.lower() == "null"
        if isinstance(t, dict):
            return _is_null_branch(t)
    return False


def _is_nullish_value(value):
    if value is None:
        return True
    if isinstance(value, str):
        stripped = value.strip()
        if stripped == "":
            return True
        lowered = stripped.lower()
        if lowered == "null":
            return True
        if lowered.startswith("<null") and lowered.endswith(">"):
            return True
        if lowered.startswith("null_") and lowered[5:].isdigit():
            return True
    return False


def _strip_multiple_of_zero(node):
    if isinstance(node, (dict, OrderedDict)):
        clone = node.__class__()
        for key, value in node.items():
            if key == "multipleOf":
                try:
                    numeric = float(value)
                except (TypeError, ValueError):
                    numeric = None
                if numeric == 0:
                    continue
            cleaned = _strip_multiple_of_zero(value)
            if key == "not" and isinstance(cleaned, (dict, OrderedDict)) and not cleaned:
                continue
            clone[key] = cleaned
        return clone
    if isinstance(node, list):
        return [_strip_multiple_of_zero(item) for item in node]
    return node
