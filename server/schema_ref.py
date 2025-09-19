import json
from collections import OrderedDict
from copy import deepcopy
from urllib.parse import urldefrag

from server.utils import fetch_text_limit

MAX_DEPTH = 3
MAX_PASSES = 3
FETCH_LIMIT = 5 * 1024 * 1024  # 5 MB

# ---------- Public ----------

def flatten_refs_or_fail(schema: OrderedDict, kind: str) -> OrderedDict:
    """
    JSON: inline http(s) $ref (no auth), abort if unreachable or unresolved after ≤3 passes.
    Avro: inline named types from same doc or embedded definitions; abort if unresolved after ≤3 passes.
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
            raise ValueError("Unresolved $ref remain after 3 passes (possible cycles or local fragments).")
        return work

    # avro
    passes = 0
    while passes < MAX_PASSES:
        progress, work = _resolve_avro_named_once(work)
        if not progress:
            break
        passes += 1
    if _contains_avro_refs(work):
        raise ValueError("Unresolved Avro named references remain after 3 passes.")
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
        if depth > MAX_DEPTH:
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

def _contains_avro_refs(node) -> bool:
    """
    Only look in type-bearing positions: 'type', union branches, 'items', 'values'.
    Ignore strings in other keys like 'name', 'doc', 'symbols'.
    """
    if isinstance(node, dict):
        t = node.get("type")

        if isinstance(t, str):
            if t not in PRIMITIVES:
                return True
            if t == "array":
                return _contains_avro_refs(node.get("items"))
            if t == "map":
                return _contains_avro_refs(node.get("values"))
            return False

        if isinstance(t, dict):
            return _contains_avro_refs(t)

        if isinstance(t, list):  # union
            return any(_contains_avro_refs(b) for b in t)

        if "items" in node and _contains_avro_refs(node.get("items")):
            return True
        if "values" in node and _contains_avro_refs(node.get("values")):
            return True

        return False

    if isinstance(node, list):
        return any(_contains_avro_refs(x) for x in node)

    return False

def _index_named_types(schema):
    idx = {}
    def walk(node):
        if isinstance(node, dict):
            if node.get("type") in ("record","enum","fixed") and "name" in node:
                idx[node["name"]] = node
            for v in node.values():
                walk(v)
        elif isinstance(node, list):
            for x in node:
                walk(x)
    walk(schema)
    return idx

def _resolve_avro_named_once(schema: OrderedDict):
    idx = _index_named_types(schema)
    progress = False

    def deref(node, depth=0):
        nonlocal progress
        if depth > MAX_DEPTH:
            return node
        if isinstance(node, dict):
            t = node.get("type")
            if isinstance(t, str):
                if t in idx:
                    progress = True
                    return deref(idx[t], depth + 1)
                return node
            elif isinstance(t, list):  # union
                new_union = []
                for branch in t:
                    if isinstance(branch, str) and branch in idx:
                        progress = True
                        new_union.append(deref(idx[branch], depth + 1))
                    else:
                        new_union.append(deref(branch, depth + 1))
                node["type"] = new_union
                return node
            else:
                out = OrderedDict()
                for k, v in node.items():
                    out[k] = deref(v, depth + 1)
                return out
        elif isinstance(node, list):
            return [deref(x, depth + 1) for x in node]
        return node

    out = deref(schema, 0)
    return progress, out

