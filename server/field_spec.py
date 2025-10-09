import base64
from collections import OrderedDict
from collections.abc import Mapping, Sequence
from datetime import date, datetime, time
from decimal import Decimal
from uuid import UUID


AVRO_INT_MIN = -(2**31)
AVRO_INT_MAX = (2**31) - 1
AVRO_LONG_MIN = -(2**63)
AVRO_LONG_MAX = (2**63) - 1


def _decode_hex_string(value):
    if not isinstance(value, str):
        return None
    stripped = value.strip()
    if stripped == "":
        return b""
    compact = "".join(stripped.split())
    if len(compact) % 2 != 0:
        return None
    try:
        return bytes.fromhex(compact)
    except ValueError:
        return None


def _bytes_to_hex_string(data):
    if not data:
        return ""
    return " ".join(f"{b:02X}" for b in data)


_JSON_SAFE_PRIMITIVE_TYPES = (str, int, float, bool, type(None))
_JSON_SAFE_BYTES_TYPES = (bytes, bytearray, memoryview)
_JSON_SAFE_TEMPORAL_TYPES = (datetime, date, time)
_JSON_SAFE_SCALAR_FALLBACK_TYPES = (Decimal, UUID)


def _json_field_value(value):
    if isinstance(value, _JSON_SAFE_PRIMITIVE_TYPES):
        return value

    if isinstance(value, _JSON_SAFE_BYTES_TYPES):
        payload = bytes(value)
        encoded = base64.b64encode(payload).decode("ascii")
        return f"base64:{encoded}"

    if isinstance(value, _JSON_SAFE_TEMPORAL_TYPES):
        return value.isoformat()

    if isinstance(value, _JSON_SAFE_SCALAR_FALLBACK_TYPES):
        return str(value)

    if isinstance(value, OrderedDict):
        return OrderedDict(
            (str(key), _json_field_value(child)) for key, child in value.items()
        )

    if isinstance(value, Mapping):
        return {str(key): _json_field_value(child) for key, child in value.items()}

    if isinstance(value, Sequence) and not isinstance(
        value, (str, bytes, bytearray, memoryview)
    ):
        return [_json_field_value(child) for child in value]

    if isinstance(value, (set, frozenset)):
        return [_json_field_value(child) for child in value]

    return str(value)


def _safe_int(value, *, minimum=None):
    try:
        ivalue = int(value)
    except (TypeError, ValueError):
        return None
    if minimum is not None and ivalue < minimum:
        return minimum
    return ivalue


def _decimal_params(ftype):
    if not isinstance(ftype, dict):
        return (None, None)

    logical_type = str(ftype.get("logicalType") or "").lower()
    if logical_type != "decimal":
        return (None, None)

    precision = _safe_int(ftype.get("precision"), minimum=1)
    scale = _safe_int(ftype.get("scale"), minimum=0)
    if scale is None:
        scale = 0
    if precision is not None and scale > precision:
        scale = precision
    return (precision, scale)


def _escape_path_segment(segment):
    if isinstance(segment, str):
        value = segment
    elif segment is None:
        value = ""
    else:
        value = str(segment)
    return value.replace("\\", "\\\\").replace(".", "\\.")


def _join_path(prefix_display: str, prefix_escaped: str, name) -> tuple[str, str]:
    label = name if isinstance(name, str) else ("" if name is None else str(name))
    escaped = _escape_path_segment(label)
    if prefix_display:
        display_path = f"{prefix_display}.{label}"
    else:
        display_path = label
    if prefix_escaped:
        escaped_path = f"{prefix_escaped}.{escaped}"
    else:
        escaped_path = escaped
    return display_path, escaped_path


def _coerce_default_to_bytes(value):
    if isinstance(value, (bytes, bytearray)):
        return bytes(value)

    if isinstance(value, list):
        try:
            return bytes(value)
        except (TypeError, ValueError):
            return None

    if isinstance(value, str):
        stripped = value.strip()
        if stripped == "":
            return b""
        hex_bytes = _decode_hex_string(stripped)
        if hex_bytes is not None:
            return hex_bytes
        try:
            return base64.b64decode(stripped, validate=True)
        except Exception:
            pass
        try:
            return value.encode("latin1", errors="strict")
        except UnicodeEncodeError:
            return value.encode("utf-8", errors="ignore")

    if isinstance(value, int):
        if value == 0:
            return b"\x00"
        length = max(1, (value.bit_length() + 8) // 8)
        try:
            return value.to_bytes(length, "big", signed=True)
        except OverflowError:
            return None

    return None


def _decimal_bytes_to_string(data, scale):
    if not data:
        return _format_decimal_unscaled(0, scale)
    unscaled = int.from_bytes(data, byteorder="big", signed=True)
    return _format_decimal_unscaled(unscaled, scale)


def _format_decimal_unscaled(unscaled, scale):
    scale = max(0, int(scale or 0))
    sign = "-" if unscaled < 0 else ""
    magnitude = abs(int(unscaled))
    digits = f"{magnitude:d}"
    if scale > 0:
        digits = digits.rjust(scale + 1, "0")
        whole = digits[:-scale] or "0"
        frac = digits[-scale:]
        value = f"{whole}.{frac}"
    else:
        value = digits
    if sign and set(value.replace(".", "")) == {"0"}:
        sign = ""
    return f"{sign}{value}"


JSON_FACET_KEYS = (
    "minimum",
    "maximum",
    "exclusiveMinimum",
    "exclusiveMaximum",
    "minLength",
    "maxLength",
    "pattern",
    "format",
    "multipleOf",
)

JSON_UNION_KEYS = ("anyOf", "allOf", "oneOf")

# ---------- JSON Schema field specs ----------


def build_json_field_specs(schema: OrderedDict):
    """
    Produce an ordered, flattened list of field specs for the right-pane form and left-pane pretty tree.
    Keeps author order of 'properties'. Handles nested objects by dot-path (parent.child).
    """
    out = []
    if not isinstance(schema, dict):
        return out
    _walk_json_properties(schema, prefix_display="", prefix_escaped="", out=out)
    return out


def _walk_json_properties(node, prefix_display, prefix_escaped, out):
    if not isinstance(node, dict):
        return
    if node.get("type") == "object" and isinstance(
        node.get("properties"), (dict, OrderedDict)
    ):
        props = node["properties"]
        req = set(node.get("required", []))
        for name, subschema in props.items():
            path_display, path_escaped = _join_path(
                prefix_display, prefix_escaped, name
            )
            subschema_dict = subschema if isinstance(subschema, dict) else {}
            if (
                isinstance(subschema_dict, dict)
                and subschema_dict.get("type") == "object"
                and isinstance(subschema_dict.get("properties"), (dict, OrderedDict))
            ):
                _walk_json_properties(subschema_dict, path_display, path_escaped, out)
            else:
                ftype, nullable = _extract_type_and_nullability(subschema_dict)
                field = {
                    "path": path_escaped,
                    "name": path_display,
                    "type": ftype or "string",
                    "enum": _json_field_value(subschema_dict.get("enum")),
                    "pattern": subschema_dict.get("pattern"),
                    "required": name in req,
                    "nullable": nullable,
                }
                if "default" in subschema_dict:
                    field["default"] = _json_field_value(subschema_dict.get("default"))
                if isinstance(subschema_dict, dict) and "const" in subschema_dict:
                    field["const"] = _json_field_value(subschema_dict["const"])
                field.update(_collect_json_facets(subschema_dict))
                out.append(field)


def _extract_type_and_nullability(subschema):
    if not isinstance(subschema, dict):
        return (None, False)
    t = subschema.get("type")
    if isinstance(t, list):
        nullable = any(_is_json_null(branch) for branch in t)
        prim = next((x for x in t if not _is_json_null(x)), None)
        return _json_type_label(prim), nullable
    if isinstance(t, dict):
        return _json_type_label(t), False
    return (t, False)


def _json_type_label(branch):
    if isinstance(branch, dict):
        return branch.get("type")
    return branch


def _is_json_null(branch):
    if branch == "null":
        return True
    if isinstance(branch, dict):
        return branch.get("type") == "null"
    return False


def _collect_json_facets(subschema):
    facets = {}

    def merge_from(node):
        if not isinstance(node, dict):
            return
        for key in JSON_FACET_KEYS:
            if key in node and key not in facets:
                facets[key] = node[key]

    merge_from(subschema)
    if not isinstance(subschema, dict):
        return facets

    t = subschema.get("type")
    if isinstance(t, dict):
        merge_from(t)
    elif isinstance(t, list):
        for branch in t:
            merge_from(branch)

    for key in JSON_UNION_KEYS:
        branches = subschema.get(key)
        if isinstance(branches, list):
            for branch in branches:
                merge_from(branch)

    return facets


# ---------- Avro field specs ----------


def build_avro_field_specs(schema: OrderedDict):
    """
    Flatten Avro record fields in order. Nested records become dot-paths.
    For unions: pick the first branch as active for default prefill;
    if 'null' is present, mark nullable (user can override).
    """
    out = []
    if isinstance(schema, list):
        _emit_or_recurse_avro_field(schema, "", "", out)
        return out

    if isinstance(schema, dict) and isinstance(schema.get("type"), list):
        _emit_or_recurse_avro_field(schema.get("type"), "", "", out, field_meta=schema)
        return out

    if (
        isinstance(schema, dict)
        and "name" in schema
        and "type" in schema
        and not isinstance(schema.get("fields"), list)
    ):
        name = schema.get("name")
        path_display, path_escaped = _join_path("", "", name)
        _emit_or_recurse_avro_field(
            schema.get("type"),
            path_display,
            path_escaped,
            out,
            field_meta=schema,
        )
        return out

    _walk_avro(
        schema,
        prefix_display="",
        prefix_escaped="",
        out=out,
        required=True,
        nullable=False,
    )
    return out


def _walk_avro(
    node,
    prefix_display,
    prefix_escaped,
    out,
    *,
    field_meta=None,
    required=True,
    nullable=False,
):
    if not isinstance(node, dict):
        return
    if node.get("type") == "record" and isinstance(node.get("fields"), list):
        if prefix_display:
            out.append(
                _build_avro_leaf_spec(
                    "object",
                    prefix_display,
                    prefix_escaped,
                    required=required,
                    nullable=nullable,
                    field_meta=field_meta,
                    container_type="record",
                )
            )
        for f in node["fields"]:
            name = f.get("name")
            ftype = f.get("type")
            path_display, path_escaped = _join_path(
                prefix_display, prefix_escaped, name
            )
            _emit_or_recurse_avro_field(
                ftype, path_display, path_escaped, out, field_meta=f
            )
    elif node.get("type") == "array":
        next_display = f"{prefix_display}[]" if prefix_display else "[]"
        next_escaped = f"{prefix_escaped}[]" if prefix_escaped else "[]"
        _emit_or_recurse_avro_field(node.get("items"), next_display, next_escaped, out)
    elif node.get("type") == "map":
        next_display = f"{prefix_display}{{}}" if prefix_display else "{}"
        next_escaped = f"{prefix_escaped}{{}}" if prefix_escaped else "{}"
        _emit_or_recurse_avro_field(node.get("values"), next_display, next_escaped, out)


def _prefer_non_null_default(branches, field_meta):
    if not isinstance(branches, list) or not branches:
        return False
    if not any(not _is_null_branch(branch) for branch in branches):
        return False
    first_branch = branches[0]
    if not _is_null_branch(first_branch):
        return False
    if not isinstance(field_meta, dict) or "default" not in field_meta:
        return False
    return field_meta.get("default") is None


def _emit_or_recurse_avro_field(
    ftype, path_display, path_escaped, out, *, field_meta=None
):
    if isinstance(ftype, list):  # union
        nullable = any(_is_null_branch(branch) for branch in ftype)
        primary = next(
            (branch for branch in ftype if not _is_null_branch(branch)),
            ftype[0] if ftype else "null",
        )
        prefer_non_null_default = _prefer_non_null_default(ftype, field_meta)
        if isinstance(primary, dict) and primary.get("type") == "record":
            _walk_avro(
                primary,
                path_display,
                path_escaped,
                out,
                field_meta=field_meta,
                required=not nullable,
                nullable=nullable,
            )
        else:
            out.append(
                _build_avro_leaf_spec(
                    primary,
                    path_display,
                    path_escaped,
                    required=not nullable,
                    nullable=nullable,
                    field_meta=field_meta,
                    prefer_non_null_default=prefer_non_null_default,
                )
            )
        return

    if isinstance(ftype, dict) and ftype.get("type") == "record":
        _walk_avro(
            ftype,
            path_display,
            path_escaped,
            out,
            field_meta=field_meta,
            required=True,
            nullable=False,
        )
        return

    out.append(
        _build_avro_leaf_spec(
            ftype,
            path_display,
            path_escaped,
            required=True,
            nullable=False,
            field_meta=field_meta,
        )
    )


def _build_avro_leaf_spec(
    ftype,
    path_display,
    path_escaped,
    *,
    required,
    nullable,
    field_meta=None,
    container_type=None,
    prefer_non_null_default=False,
):
    entry = {
        "path": path_escaped,
        "name": path_display,
        "type": _avro_type_label(ftype),
        "enum": None,
        "pattern": None,
        "required": required,
        "nullable": nullable,
    }

    avro_type = None
    if isinstance(ftype, str):
        avro_type = ftype.lower()
    elif isinstance(ftype, dict):
        inner_type = ftype.get("type")
        if isinstance(inner_type, str):
            avro_type = inner_type.lower()

    if avro_type in {"int", "long"}:
        entry["avroType"] = avro_type
        if avro_type == "int":
            entry.setdefault("min", AVRO_INT_MIN)
            entry.setdefault("max", AVRO_INT_MAX)
            entry.setdefault("avroMin", str(AVRO_INT_MIN))
            entry.setdefault("avroMax", str(AVRO_INT_MAX))
        else:
            entry.setdefault("avroMin", str(AVRO_LONG_MIN))
            entry.setdefault("avroMax", str(AVRO_LONG_MAX))

    if container_type == "record":
        entry["avroRecordPlaceholder"] = True

    avro_null_default = False

    if isinstance(field_meta, dict) and "default" in field_meta:
        raw_default = field_meta["default"]
        default_value = _normalize_avro_default(ftype, raw_default)
        if raw_default is None:
            avro_null_default = True
            if not prefer_non_null_default:
                entry["default"] = None
        else:
            if not (prefer_non_null_default and default_value is None):
                entry["default"] = default_value

    if isinstance(ftype, dict):
        if ftype.get("type") == "enum":
            entry["enum"] = ftype.get("symbols")
        if "default" in ftype:
            default_value = ftype.get("default")
            if default_value is None:
                avro_null_default = True
                if not prefer_non_null_default:
                    entry["default"] = None
            elif not (prefer_non_null_default and default_value is None):
                entry["default"] = default_value
        for facet in ("logicalType", "min", "max", "minLength", "maxLength", "size"):
            if facet in ftype:
                entry[facet] = ftype[facet]

        logical_label = str(ftype.get("logicalType") or "").lower()
        if logical_label == "duration":
            size = ftype.get("size")
            if isinstance(size, int):
                entry.setdefault("size", size)
                entry["logicalSize"] = size
            else:
                entry["logicalSize"] = 12

        precision, scale = _decimal_params(ftype)
        if precision is not None:
            entry["precision"] = precision
        if scale is not None:
            entry["scale"] = scale

    if avro_null_default:
        entry["avroNullDefault"] = True
    return entry


def _normalize_avro_default(ftype, value):
    if value is None:
        return None

    logical_type = None
    avro_type = None
    scale = 0
    if isinstance(ftype, dict):
        logical_type = ftype.get("logicalType")
        inner_type = ftype.get("type")
        avro_type = inner_type if isinstance(inner_type, str) else None
        _, scale = _decimal_params(ftype)
    else:
        avro_type = ftype if isinstance(ftype, str) else None

    avro_type = (avro_type or "").lower()
    logical_type = (logical_type or "").lower()

    if logical_type == "decimal" and avro_type in {"bytes", "fixed"}:
        data = _coerce_default_to_bytes(value)
        if data is None and isinstance(value, str):
            data = value.encode("latin1", errors="ignore")
        if data is None:
            return value
        return _bytes_to_hex_string(data)

    if avro_type in {"bytes", "fixed"} and logical_type != "decimal":
        data = _coerce_default_to_bytes(value)
        if data is not None:
            return _bytes_to_hex_string(data)
    return value


def _is_null_branch(branch):
    if branch == "null":
        return True
    if isinstance(branch, dict) and branch.get("type") == "null":
        return True
    return False


def _avro_type_label(t):
    if isinstance(t, str):
        return t
    if isinstance(t, dict):
        tt = t.get("type")
        if tt == "enum":
            return "enum"
        if tt in ("array", "map", "fixed", "record"):
            return tt
        if tt in (
            "string",
            "bytes",
            "int",
            "long",
            "float",
            "double",
            "boolean",
            "null",
        ):
            return tt
        return str(tt)
    return "unknown"
