from collections import OrderedDict


def normalize_to_ordered_ast(schema: OrderedDict, kind: str):
    """
    Simple ordered AST for pretty tree rendering.
    JSON: object->properties in insertion order; arrays keep order.
    Avro: record->fields keep order.
    """
    return _json_ast(schema) if kind == "json" else _avro_ast(schema)


# ---- JSON ----


def _json_ast(node, path=""):
    if isinstance(node, dict):
        out = OrderedDict()
        out["kind"] = "object"
        out["path"] = path
        out["keys"] = []
        for k, v in node.items():
            child = _json_ast(v, f"{path}/{k}" if path else k)
            out["keys"].append({"key": k, "node": child})
        return out
    if isinstance(node, list):
        return {
            "kind": "array",
            "path": path,
            "items": [_json_ast(v, f"{path}[]") for v in node],
        }
    return {"kind": "value", "path": path, "value": node}


# ---- Avro ----


def _avro_ast(node, path=""):
    if (
        isinstance(node, dict)
        and node.get("type") == "record"
        and isinstance(node.get("fields"), list)
    ):
        return {
            "kind": "avro-record",
            "path": path or (node.get("name") or ""),
            "name": node.get("name", ""),
            "fields": [
                {
                    "name": f.get("name"),
                    "schema": _avro_ast(f.get("type"), f"{path}/{f.get('name')}"),
                }
                for f in node["fields"]
            ],
        }
    if isinstance(node, dict) and node.get("type") == "array":
        return {
            "kind": "avro-array",
            "path": path,
            "items": _avro_ast(node.get("items"), f"{path}[]"),
        }
    if isinstance(node, dict) and node.get("type") == "map":
        return {
            "kind": "avro-map",
            "path": path,
            "values": _avro_ast(node.get("values"), f"{path}{{}}"),
        }
    if isinstance(node, list):  # union
        return {
            "kind": "avro-union",
            "path": path,
            "options": [_avro_ast(x, path) for x in node],
        }
    if isinstance(node, dict):
        return {"kind": "avro-type", "path": path, "schema": node}
    if isinstance(node, str):
        return {"kind": "avro-primitive", "path": path, "type": node}
    return {"kind": "avro-unknown", "path": path, "value": node}
