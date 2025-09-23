import json
from collections import OrderedDict
from copy import deepcopy
from urllib.parse import urldefrag

from server.constants import SCHEMA_REFERENCE_RECURSION_LIMIT
from server.utils import fetch_text_limit

MAX_DEPTH = SCHEMA_REFERENCE_RECURSION_LIMIT
MAX_PASSES = SCHEMA_REFERENCE_RECURSION_LIMIT
FETCH_LIMIT = 5 * 1024 * 1024  # 5 MB

# ---------- Public ----------

def flatten_refs_or_fail(schema: OrderedDict, kind: str) -> OrderedDict:
    """
    JSON: inline http(s) $ref (no auth), abort if unreachable or unresolved after ≤5 passes.
    Avro: inline named types from same doc or embedded definitions; abort if unresolved after ≤5 passes.
    """
    work = deepcopy(schema)

    if kind == "json":
        passes = 0
        while passes < MAX_PASSES:
            progress, work = _resolve_json_refs_once(work)
            if not progress:
                break
            passes += 1
        if _contains_json_ref(work):
            raise ValueError(
                f"Unresolved $ref remain after {MAX_PASSES} passes (possible cycles or local fragments)."
            )
        return work

    # avro
    passes = 0
    resolved_names: set[str] = set()
    while passes < MAX_PASSES:
        progress, work, expanded_names = _resolve_avro_named_once(work)
        if expanded_names:
            resolved_names.update(expanded_names)
        if not progress:
            break
        passes += 1
    if _contains_avro_refs(work):
        unresolved = _gather_avro_unresolved_refs(work)
        if unresolved:
            defined = _collect_defined_avro_names(work)
            missing = sorted({name for name in unresolved if name not in defined})
            if missing:
                detail = ", ".join(missing)
                error_msg = f"Unresolved Avro named references: {detail}."
                raise ValueError(error_msg)
            remaining = sorted({name for name in unresolved if name not in resolved_names})
            if remaining:
                detail = ", ".join(remaining)
                error_msg = (
                    f"Unresolved Avro named references remain after {MAX_PASSES} passes: "
                    f"{detail}."
                )
                raise ValueError(error_msg)
    return work

# ---------- JSON Schema ----------

def _contains_json_ref(obj) -> bool:
    if isinstance(obj, dict):
        if "$ref" in obj: return True
        return any(_contains_json_ref(v) for v in obj.values())
    if isinstance(obj, list):
        return any(_contains_json_ref(x) for x in obj)
    return False

def _resolve_json_refs_once(schema: OrderedDict, depth=0, base_uri=None, document_root=None):
    progress = False
    if document_root is None:
        document_root = schema

    def deref(node, depth, base_uri, root):
        nonlocal progress
        if depth >= MAX_DEPTH:
            return node
        if isinstance(node, dict):
            if "$ref" in node:
                ref = node["$ref"]
                target, target_root, next_base = _fetch_json_ref(ref, base_uri, root)
                progress = True
                merged = _merge_override(target, {k: v for k, v in node.items() if k != "$ref"})
                return deref(merged, depth + 1, next_base, target_root)
            return OrderedDict((k, deref(v, depth, base_uri, root)) for k, v in node.items())
        if isinstance(node, list):
            return [deref(x, depth, base_uri, root) for x in node]
        return node

    out = deref(schema, depth, base_uri, document_root)
    return progress, out

def _fetch_json_ref(ref: str, base_uri: str | None, document_root: OrderedDict):
    if ref.startswith("#"):
        target = _resolve_local_fragment(document_root, ref)
        return target, document_root, base_uri

    if ref.startswith("http://") or ref.startswith("https://"):
        url, fragment = urldefrag(ref)
        raw = fetch_text_limit(url, max_bytes=FETCH_LIMIT)
        remote_root = json.loads(raw, object_pairs_hook=OrderedDict)
        if fragment:
            target = _resolve_local_fragment(remote_root, f"#{fragment}")
        else:
            target = remote_root
        return target, remote_root, url

    raise ValueError(f"Unreachable $ref (only http/https or local fragments supported): {ref}")


def _resolve_local_fragment(document: OrderedDict, ref: str):
    if ref == "#":
        return deepcopy(document)
    if not ref.startswith("#/"):
        raise ValueError(f"Unreachable $ref: fragment must start with '#/' or be '#': {ref}")

    pointer = ref[1:]
    try:
        return _resolve_json_pointer(document, pointer)
    except ValueError as exc:
        raise ValueError(f"Unreachable $ref: fragment '{ref}' not found ({exc}).") from exc


def _resolve_json_pointer(document, pointer: str):
    if pointer == "":
        return deepcopy(document)
    if not pointer.startswith("/"):
        raise ValueError(f"Invalid JSON Pointer: '{pointer}'")

    current = document
    tokens = pointer.lstrip("/").split("/") if pointer != "/" else [""]
    for raw_token in tokens:
        token = raw_token.replace("~1", "/").replace("~0", "~")
        if isinstance(current, dict):
            if token not in current:
                raise ValueError(f"missing key '{token}'")
            current = current[token]
        elif isinstance(current, list):
            if token == "":
                raise ValueError("empty index is not allowed for arrays")
            try:
                index = int(token)
            except ValueError as exc:
                raise ValueError(f"invalid list index '{token}'") from exc
            if index < 0 or index >= len(current):
                raise ValueError(f"list index '{token}' out of range")
            current = current[index]
        else:
            raise ValueError(f"cannot descend into non-container node for token '{token}'")

    return deepcopy(current)

def _merge_override(base: OrderedDict, override: OrderedDict) -> OrderedDict:
    out = deepcopy(base)
    for k, v in override.items():
        out[k] = v
    return out

# ---------- Avro ----------

# server/schema_ref.py — safer unresolved reference detector
PRIMITIVES = {"record","enum","array","map","fixed","string","bytes","int","long","float","double","boolean","null"}


def _namespace_hint(node) -> str | None:
    if isinstance(node, dict):
        raw = node.get("namespace")
        if isinstance(raw, str):
            trimmed = raw.strip()
            if trimmed:
                return trimmed
    return None


def _resolve_avro_fullname(name: str, namespace, enclosing_namespace: str | None) -> str:
    if not isinstance(name, str) or name == "":
        return name
    if "." in name:
        return name

    ns = None
    if isinstance(namespace, str) and namespace != "":
        ns = namespace
    elif enclosing_namespace:
        ns = enclosing_namespace
    return f"{ns}.{name}" if ns else name


def _namespace_for_children(node, full_name: str | None, enclosing_namespace: str | None) -> str | None:
    namespace = None
    if isinstance(node, dict):
        raw = node.get("namespace")
        if isinstance(raw, str) and raw != "":
            namespace = raw
    if namespace is not None:
        return namespace
    if isinstance(full_name, str) and "." in full_name:
        return full_name.rsplit(".", 1)[0]
    return enclosing_namespace


def _normalize_avro_fullname(name: str, enclosing_namespace: str | None) -> str:
    if not isinstance(name, str):
        return name
    trimmed = name.strip()
    if trimmed == "":
        return trimmed
    if "." in trimmed or not enclosing_namespace:
        return trimmed
    return f"{enclosing_namespace}.{trimmed}"

def _contains_avro_refs(node) -> bool:
    """
    Only look in type-bearing positions: 'type', union branches, 'items', 'values'.
    Ignore strings in other keys like 'name', 'doc', 'symbols'.
    """
    if isinstance(node, dict):
        node_type = node.get("type")

        if isinstance(node_type, str):
            if node_type not in PRIMITIVES:
                return True
            if node_type == "array":
                return _contains_avro_refs(node.get("items"))
            if node_type == "map":
                return _contains_avro_refs(node.get("values"))
            if node_type == "record":
                fields = node.get("fields")
                if isinstance(fields, list):
                    return any(_contains_avro_refs(field) for field in fields)
            return False

        if isinstance(node_type, dict):
            return _contains_avro_refs(node_type)

        if isinstance(node_type, list):  # union
            for branch in node_type:
                if isinstance(branch, str):
                    if branch not in PRIMITIVES:
                        return True
                else:
                    if _contains_avro_refs(branch):
                        return True
            return False

        if "items" in node and _contains_avro_refs(node.get("items")):
            return True
        if "values" in node and _contains_avro_refs(node.get("values")):
            return True

        type_defs = node.get("types")
        if isinstance(type_defs, list):
            return any(_contains_avro_refs(item) for item in type_defs)
        if isinstance(type_defs, dict):
            return any(_contains_avro_refs(item) for item in type_defs.values())

        fields = node.get("fields")
        if isinstance(fields, list):
            return any(_contains_avro_refs(field) for field in fields)

        return False

    if isinstance(node, list):
        for item in node:
            if isinstance(item, str):
                if item not in PRIMITIVES:
                    return True
            elif _contains_avro_refs(item):
                return True
        return False

    if isinstance(node, str):
        return node not in PRIMITIVES

    return False


def _collect_defined_avro_names(schema) -> set[str]:
    names: set[str] = set()
    for node, full_name, _ in _index_named_types(schema).values():
        if isinstance(full_name, str) and full_name:
            names.add(full_name)
            names.add(full_name.rsplit(".", 1)[-1])
        if isinstance(node, dict):
            raw = node.get("name")
            if isinstance(raw, str) and raw:
                names.add(raw)
                names.add(raw.rsplit(".", 1)[-1])
    return names


def _gather_avro_unresolved_refs(node, enclosing_namespace: str | None = None) -> set[str]:
    refs: set[str] = set()

    def visit(current, namespace: str | None):
        if isinstance(current, dict):
            node_type = current.get("type")
            is_named = (
                isinstance(node_type, str)
                and node_type in ("record", "enum", "fixed")
                and isinstance(current.get("name"), str)
                and current["name"] != ""
            )
            child_namespace = namespace
            if is_named:
                full_name = _resolve_avro_fullname(current["name"], current.get("namespace"), namespace)
                child_namespace = _namespace_for_children(current, full_name, namespace)
            else:
                hinted = _namespace_hint(current)
                if hinted is not None:
                    child_namespace = hinted

            if isinstance(node_type, str):
                if node_type not in PRIMITIVES:
                    normalized = _normalize_avro_fullname(node_type, namespace)
                    if isinstance(normalized, str) and normalized:
                        refs.add(normalized)
                elif node_type == "array":
                    visit(current.get("items"), child_namespace)
                elif node_type == "map":
                    visit(current.get("values"), child_namespace)
                elif node_type == "record":
                    fields = current.get("fields")
                    if isinstance(fields, list):
                        for field in fields:
                            visit(field, child_namespace)
            elif isinstance(node_type, dict):
                visit(node_type, namespace)
            elif isinstance(node_type, list):
                for branch in node_type:
                    visit(branch, namespace)

            fields = current.get("fields")
            if isinstance(fields, list) and not (
                isinstance(node_type, str) and node_type == "record"
            ):
                for field in fields:
                    visit(field, child_namespace)

            if "items" in current and not (
                isinstance(node_type, str) and node_type == "array"
            ):
                visit(current.get("items"), child_namespace)
            if "values" in current and not (
                isinstance(node_type, str) and node_type == "map"
            ):
                visit(current.get("values"), child_namespace)
            if "type" in current and not isinstance(node_type, (str, dict, list)):
                visit(current.get("type"), namespace)

            type_defs = current.get("types")
            if isinstance(type_defs, list):
                for item in type_defs:
                    visit(item, child_namespace)
            elif isinstance(type_defs, dict):
                for item in type_defs.values():
                    visit(item, child_namespace)
            return

        if isinstance(current, list):
            for item in current:
                visit(item, namespace)
            return

        if isinstance(current, str):
            if current not in PRIMITIVES:
                normalized = _normalize_avro_fullname(current, namespace)
                if isinstance(normalized, str) and normalized:
                    refs.add(normalized)

    visit(node, enclosing_namespace)
    return {name for name in refs if isinstance(name, str) and name}

def _index_named_types(schema):
    idx: dict[str, tuple[dict, str | None, str | None]] = {}

    def walk(node, enclosing_namespace: str | None = None):
        if isinstance(node, dict):
            node_type = node.get("type")
            child_namespace = enclosing_namespace
            if (
                isinstance(node_type, str)
                and node_type in ("record", "enum", "fixed")
                and isinstance(node.get("name"), str)
                and node["name"] != ""
            ):
                full_name = _resolve_avro_fullname(node["name"], node.get("namespace"), enclosing_namespace)
                child_namespace = _namespace_for_children(node, full_name, enclosing_namespace)
                entry = (node, full_name, child_namespace)
                simple = node["name"].split(".")[-1]
                idx[simple] = entry
                if isinstance(full_name, str):
                    idx[full_name] = entry
            else:
                hinted = _namespace_hint(node)
                if hinted is not None:
                    child_namespace = hinted
            for value in node.values():
                walk(value, child_namespace)
        elif isinstance(node, list):
            for item in node:
                walk(item, enclosing_namespace)

    walk(schema, None)
    return idx

def _resolve_avro_named_once(schema: OrderedDict):
    idx = _index_named_types(schema)
    progress = False
    resolved: set[str] = set()

    def resolve_type(value, depth: int, enclosing_namespace: str | None):
        nonlocal progress
        if depth >= MAX_DEPTH:
            return value
        if isinstance(value, str):
            if value in PRIMITIVES:
                return value
            normalized = _normalize_avro_fullname(value, enclosing_namespace)
            entry = idx.get(normalized)
            if entry is None and value != normalized:
                entry = idx.get(value)
            if entry is None and isinstance(value, str) and "." in value:
                entry = idx.get(value.rsplit(".", 1)[-1])
            if entry is None:
                return value
            node_def, full_name, child_ns = entry
            progress = True
            if isinstance(full_name, str) and full_name:
                resolved.add(full_name)
            if isinstance(normalized, str) and normalized:
                resolved.add(normalized)
            return deref(node_def, depth + 1, child_ns)
        if isinstance(value, list):
            return [resolve_type(branch, depth + 1, enclosing_namespace) for branch in value]
        if isinstance(value, dict):
            return deref(value, depth + 1, enclosing_namespace)
        return value

    def deref(node, depth=0, enclosing_namespace: str | None = None):
        nonlocal progress
        if depth >= MAX_DEPTH:
            return node
        if isinstance(node, dict):
            node_type = node.get("type")
            is_named = (
                isinstance(node_type, str)
                and node_type in ("record", "enum", "fixed")
                and isinstance(node.get("name"), str)
                and node["name"] != ""
            )
            child_namespace = enclosing_namespace
            if is_named:
                full_name = _resolve_avro_fullname(node["name"], node.get("namespace"), enclosing_namespace)
                child_namespace = _namespace_for_children(node, full_name, enclosing_namespace)
            else:
                hinted = _namespace_hint(node)
                if hinted is not None:
                    child_namespace = hinted

            out = node.__class__()
            for key, value in node.items():
                if key == "type":
                    out[key] = resolve_type(value, depth + 1, enclosing_namespace)
                elif key == "fields" and is_named and isinstance(value, list):
                    fields = []
                    for field in value:
                        if isinstance(field, dict):
                            fields.append(deref(field, depth + 1, child_namespace))
                        else:
                            fields.append(field)
                    out[key] = fields
                elif key == "items":
                    out[key] = resolve_type(value, depth + 1, child_namespace)
                elif key == "values":
                    out[key] = resolve_type(value, depth + 1, child_namespace)
                elif key == "types":
                    if isinstance(value, list):
                        out[key] = [deref(x, depth + 1, child_namespace) for x in value]
                    elif isinstance(value, dict):
                        out[key] = value.__class__(
                            (k, deref(v, depth + 1, child_namespace)) for k, v in value.items()
                        )
                    else:
                        out[key] = value
                else:
                    out[key] = value
            return out
        if isinstance(node, list):
            return [resolve_type(x, depth + 1, enclosing_namespace) for x in node]
        return node

    out = deref(schema, 0, None)
    return progress, out, resolved

