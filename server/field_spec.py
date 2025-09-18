from collections import OrderedDict

# ---------- JSON Schema field specs ----------

def build_json_field_specs(schema: OrderedDict):
    """
    Produce an ordered, flattened list of field specs for the right-pane form and left-pane pretty tree.
    Keeps author order of 'properties'. Handles nested objects by dot-path (parent.child).
    """
    out = []
    if not isinstance(schema, dict):
        return out
    _walk_json_properties(schema, prefix="", out=out)
    return out

def _walk_json_properties(node, prefix, out):
    if not isinstance(node, dict):
        return
    if node.get("type") == "object" and isinstance(node.get("properties"), (dict, OrderedDict)):
        props = node["properties"]
        req = set(node.get("required", []))
        for name, subschema in props.items():
            path_name = f"{prefix}.{name}" if prefix else name
            if isinstance(subschema, dict) and subschema.get("type") == "object" and isinstance(subschema.get("properties"), (dict, OrderedDict)):
                _walk_json_properties(subschema, path_name, out)
            else:
                ftype, nullable = _extract_type_and_nullability(subschema)
                out.append({
                    "path": path_name,
                    "name": path_name,
                    "type": ftype or "string",
                    "enum": subschema.get("enum"),
                    "default": subschema.get("default"),
                    "pattern": subschema.get("pattern"),
                    "required": name in req,
                    "nullable": nullable
                })

def _extract_type_and_nullability(subschema):
    t = subschema.get("type")
    if isinstance(t, list):
        nullable = "null" in t
        prim = next((x for x in t if x != "null"), "null")
        return prim, nullable
    return (t, False)

# ---------- Avro field specs ----------

def build_avro_field_specs(schema: OrderedDict):
    """
    Flatten Avro record fields in order. Nested records become dot-paths.
    For unions: pick the first branch as active for default prefill;
    if 'null' is present, mark nullable (user can override).
    """
    out = []
    _walk_avro(schema, prefix="", out=out)
    return out

def _walk_avro(node, prefix, out):
    if not isinstance(node, dict):
        return
    if node.get("type") == "record" and isinstance(node.get("fields"), list):
        for f in node["fields"]:
            name = f.get("name")
            ftype = f.get("type")
            path_name = f"{prefix}.{name}" if prefix else name
            _emit_or_recurse_avro_field(ftype, path_name, out)
    elif node.get("type") == "array":
        _emit_or_recurse_avro_field(node.get("items"), f"{prefix}[]", out)
    elif node.get("type") == "map":
        _emit_or_recurse_avro_field(node.get("values"), f"{prefix}{{}}", out)

def _emit_or_recurse_avro_field(ftype, path_name, out):
    if isinstance(ftype, list):  # union
        nullable = any(_is_null_branch(branch) for branch in ftype)
        primary = next((branch for branch in ftype if not _is_null_branch(branch)), ftype[0] if ftype else "null")
        if isinstance(primary, dict) and primary.get("type") == "record":
            _walk_avro(primary, path_name, out)
        else:
            out.append(_build_avro_leaf_spec(primary, path_name, required=not nullable, nullable=nullable))
        return

    if isinstance(ftype, dict) and ftype.get("type") == "record":
        _walk_avro(ftype, path_name, out)
        return

    out.append(_build_avro_leaf_spec(ftype, path_name, required=True, nullable=False))


def _build_avro_leaf_spec(ftype, path_name, *, required, nullable):
    entry = {
        "path": path_name,
        "name": path_name,
        "type": _avro_type_label(ftype),
        "enum": None,
        "default": None,
        "pattern": None,
        "required": required,
        "nullable": nullable
    }

    if isinstance(ftype, dict):
        if ftype.get("type") == "enum":
            entry["enum"] = ftype.get("symbols")
        if "default" in ftype:
            entry["default"] = ftype.get("default")
        for facet in ("logicalType", "min", "max", "minLength", "maxLength", "size"):
            if facet in ftype:
                entry[facet] = ftype[facet]
    return entry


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
        if tt in ("array","map","fixed","record"):
            return tt
        if tt in ("string","bytes","int","long","float","double","boolean","null"):
            return tt
        return str(tt)
    return "unknown"

