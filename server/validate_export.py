# server/validate_export.py

from collections import OrderedDict
from copy import deepcopy
import traceback

from jsonschema import Draft202012Validator, Draft7Validator, exceptions as js_exc
from fastavro.schema import parse_schema
from fastavro.validation import validate as avro_validate
from fastavro._validate_common import ValidationError

from stream_weaver.core.coercion import coerce_instance_by_fields

from server.avro_schema import prepare_named_types_for_parsing
from server.constants import SCHEMA_REFERENCE_RECURSION_LIMIT


_MISSING = object()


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
        prepared = prepare_named_types_for_parsing(schema)
        parsed = parse_schema(prepared)
    except Exception:
        try:
            coerced = coerce_instance_by_fields("avro", schema, instance)
            return _normalize_avro_nulls(schema, coerced)
        except Exception:
            raise ValueError(
                "Avro validation error: schema parsing failed, and fallback coercion also failed.\n" + traceback.format_exc()
            )

    try:
        normalized = _normalize_avro_nulls(parsed, deepcopy(instance))
        # 👇 Correct argument order: datum first, then schema
        avro_validate(deepcopy(normalized), parsed)
        # Re-normalise a fresh copy of the coerced payload so placeholder
        # fallbacks are applied without propagating validator mutations.
        sanitized = _normalize_avro_nulls(parsed, deepcopy(instance))
        return sanitized
    except ValidationError as exc:
        raise ValueError(_format_avro_validation_error(exc)) from None
    except Exception:
        raise ValueError(
            "Avro validation error: validate() failed\n" + traceback.format_exc()
        )


def _format_avro_validation_error(exc: ValidationError) -> str:
    messages = []

    for err in getattr(exc, "errors", ()):
        message = _describe_validation_error_data(err)
        if message is not None:
            messages.append(message)
        else:
            messages.append(str(err))

    if messages:
        return "\n".join(messages)

    return "Avro validation error: validate() failed\n" + traceback.format_exc()


def _describe_validation_error_data(err) -> str | None:
    datum = getattr(err, "datum", None)
    schema = getattr(err, "schema", None)
    field = getattr(err, "field", "$") or "$"

    if schema == "int" and isinstance(datum, int):
        low, high = -2**31, 2**31 - 1
        if datum < low or datum > high:
            return (
                f"Avro validation error at '{field}': {datum} is outside the valid range "
                f"for Avro 'int' ({low} to {high})."
            )

    if schema == "long" and isinstance(datum, int):
        low, high = -2**63, 2**63 - 1
        if datum < low or datum > high:
            return (
                f"Avro validation error at '{field}': {datum} is outside the valid range "
                f"for Avro 'long' ({low} to {high})."
            )

    return None


def _normalize_avro_nulls(
    schema_node,
    datum,
    named_schemas=None,
    *,
    depth: int = 0,
):
    if depth >= SCHEMA_REFERENCE_RECURSION_LIMIT:
        return datum

    next_depth = depth + 1

    if isinstance(schema_node, (list, tuple)):
        has_null_branch = any(
            _is_null_branch(branch, named_schemas, depth=next_depth)
            for branch in schema_node
        )
        if has_null_branch and _is_nullish_value(datum):
            return None

        result = datum
        for branch in schema_node:
            if _is_null_branch(branch, named_schemas, depth=next_depth):
                continue
            result = _normalize_avro_nulls(
                branch,
                result,
                named_schemas,
                depth=next_depth,
            )
        return result

    if isinstance(schema_node, dict):
        type_decl = schema_node.get("type")

        if named_schemas is None and "__named_schemas" in schema_node:
            named_schemas = schema_node.get("__named_schemas")

        if isinstance(type_decl, (list, tuple)):
            return _normalize_avro_nulls(
                type_decl,
                datum,
                named_schemas,
                depth=next_depth,
            )

        if isinstance(type_decl, dict):
            return _normalize_avro_nulls(
                type_decl,
                datum,
                named_schemas,
                depth=next_depth,
            )

        if isinstance(type_decl, str):
            t = type_decl.lower()
        else:
            t = None

        if t == "record":
            if isinstance(datum, dict):
                for field in schema_node.get("fields", []):
                    name = field.get("name")
                    if name in datum:
                        value = datum[name]
                        if _is_placeholder_value(value):
                            if "default" in field:
                                datum[name] = deepcopy(field.get("default"))
                                continue
                            fallback = _enum_placeholder_fallback(
                                field.get("type"), named_schemas
                            )
                            if fallback is not _MISSING:
                                datum[name] = fallback
                                continue
                        datum[name] = _normalize_avro_nulls(
                            field.get("type"),
                            value,
                            named_schemas,
                            depth=next_depth,
                        )
                    else:
                        fallback = _missing_field_fallback(
                            field,
                            named_schemas,
                            depth=next_depth,
                        )
                        if fallback is not _MISSING:
                            datum[name] = fallback
            return datum

        if t == "array":
            if isinstance(datum, list):
                item_schema = schema_node.get("items")
                for idx in range(len(datum)):
                    datum[idx] = _normalize_avro_nulls(
                        item_schema,
                        datum[idx],
                        named_schemas,
                        depth=next_depth,
                    )
            return datum

        if t == "map":
            if isinstance(datum, dict):
                value_schema = schema_node.get("values")
                for key in list(datum.keys()):
                    datum[key] = _normalize_avro_nulls(
                        value_schema,
                        datum[key],
                        named_schemas,
                        depth=next_depth,
                    )
            return datum

        if t == "null":
            return None

        return datum

    if isinstance(schema_node, str):
        if schema_node.lower() == "null":
            return None
        if named_schemas and schema_node in named_schemas:
            return _normalize_avro_nulls(
                named_schemas[schema_node],
                datum,
                named_schemas,
                depth=next_depth,
            )

    return datum

def _is_null_branch(branch, named_schemas=None, *, depth: int = 0):
    if depth >= SCHEMA_REFERENCE_RECURSION_LIMIT:
        return False

    next_depth = depth + 1
    if isinstance(branch, str):
        if branch.lower() == "null":
            return True
        if named_schemas and branch in named_schemas:
            return _is_null_branch(
                named_schemas[branch], named_schemas, depth=next_depth
            )
        return False
    if isinstance(branch, dict):
        t = branch.get("type")
        if isinstance(t, str):
            if t.lower() == "null":
                return True
            if named_schemas and t in named_schemas:
                return _is_null_branch(
                    named_schemas[t], named_schemas, depth=next_depth
                )
            return False
        if isinstance(t, dict):
            return _is_null_branch(t, named_schemas, depth=next_depth)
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
        if _is_placeholder_literal(lowered):
            return True
        if lowered.startswith("<null") and lowered.endswith(">"):
            return True
        if lowered.startswith("null_") and lowered[5:].isdigit():
            return True
    return False


def _is_placeholder_value(value):
    if not isinstance(value, str):
        return False
    return _is_placeholder_literal(value.strip().lower())


def _is_placeholder_literal(lowered: str) -> bool:
    return lowered in {"<ne>"}


def _enum_placeholder_fallback(schema_node, named_schemas):
    symbols = _enum_symbols(schema_node, named_schemas)
    if symbols:
        return symbols[0]
    return _MISSING


def _enum_symbols(schema_node, named_schemas, *, depth: int = 0):
    if depth >= SCHEMA_REFERENCE_RECURSION_LIMIT:
        return []

    next_depth = depth + 1

    if isinstance(schema_node, list):
        for branch in schema_node:
            symbols = _enum_symbols(branch, named_schemas, depth=next_depth)
            if symbols:
                return symbols
        return []

    if isinstance(schema_node, dict):
        type_decl = schema_node.get("type")
        if isinstance(type_decl, str):
            if type_decl.lower() == "enum":
                symbols = schema_node.get("symbols")
                return symbols if isinstance(symbols, list) else []
            if named_schemas and type_decl in named_schemas:
                return _enum_symbols(
                    named_schemas[type_decl], named_schemas, depth=next_depth
                )
        elif isinstance(type_decl, dict):
            return _enum_symbols(type_decl, named_schemas, depth=next_depth)
        return []

    if isinstance(schema_node, str):
        if named_schemas and schema_node in named_schemas:
            return _enum_symbols(
                named_schemas[schema_node], named_schemas, depth=next_depth
            )
    return []


def _missing_field_fallback(field, named_schemas, *, depth: int = 0):
    if not isinstance(field, dict):
        return _MISSING

    if "default" in field:
        return deepcopy(field.get("default"))

    field_type = field.get("type")

    if _is_null_branch(field_type, named_schemas, depth=depth):
        return None

    fallback = _enum_placeholder_fallback(field_type, named_schemas)
    if fallback is not _MISSING:
        return fallback

    return _MISSING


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
