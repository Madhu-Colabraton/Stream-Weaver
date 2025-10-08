import json
from collections import OrderedDict, defaultdict
from collections.abc import Mapping
from copy import deepcopy
from dataclasses import dataclass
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
            remaining = sorted(
                {name for name in unresolved if name not in resolved_names}
            )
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
        if "$ref" in obj:
            return True
        return any(_contains_json_ref(v) for v in obj.values())
    if isinstance(obj, list):
        return any(_contains_json_ref(x) for x in obj)
    return False


def _resolve_json_refs_once(
    schema: OrderedDict, depth=0, base_uri=None, document_root=None
):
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
                merged = _merge_override(
                    target, {k: v for k, v in node.items() if k != "$ref"}
                )
                return deref(merged, depth + 1, next_base, target_root)
            return OrderedDict(
                (k, deref(v, depth, base_uri, root)) for k, v in node.items()
            )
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

    raise ValueError(
        f"Unreachable $ref (only http/https or local fragments supported): {ref}"
    )


def _resolve_local_fragment(document: OrderedDict, ref: str):
    if ref == "#":
        return deepcopy(document)
    if not ref.startswith("#/"):
        raise ValueError(
            f"Unreachable $ref: fragment must start with '#/' or be '#': {ref}"
        )

    pointer = ref[1:]
    try:
        return _resolve_json_pointer(document, pointer)
    except ValueError as exc:
        raise ValueError(
            f"Unreachable $ref: fragment '{ref}' not found ({exc})."
        ) from exc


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
            raise ValueError(
                f"cannot descend into non-container node for token '{token}'"
            )

    return deepcopy(current)


def _merge_override(base: OrderedDict, override: OrderedDict) -> OrderedDict:
    if not override:
        return deepcopy(base)

    if isinstance(base, Mapping):
        container = base.__class__(deepcopy(base))
    elif isinstance(base, bool):
        if base is False:
            container = OrderedDict([("allOf", [False])])
        else:
            container = OrderedDict()
    else:
        container = OrderedDict()

    for k, v in override.items():
        container[k] = v
    return container


# ---------- Avro ----------


# server/schema_ref.py — safer unresolved reference detector
PRIMITIVES = {
    "record",
    "enum",
    "array",
    "map",
    "fixed",
    "string",
    "bytes",
    "int",
    "long",
    "float",
    "double",
    "boolean",
    "null",
}


@dataclass(frozen=True)
class AvroScope:
    """Tracks the namespace and logical path for the current traversal scope."""

    namespace: str | None = None
    path: tuple[str, ...] = ()

    def qualify(self, name: str) -> str:
        if not isinstance(name, str):
            return name
        trimmed = name.strip()
        if not trimmed or "." in trimmed:
            return trimmed
        if self.namespace:
            return f"{self.namespace}.{trimmed}"
        return trimmed

    def with_namespace(self, namespace: str | None) -> "AvroScope":
        if isinstance(namespace, str):
            trimmed = namespace.strip()
            if trimmed:
                return AvroScope(trimmed, self.path)
        return self

    def push(self, segment: str | None) -> "AvroScope":
        if isinstance(segment, str):
            trimmed = segment.strip()
            if trimmed:
                return AvroScope(self.namespace, self.path + (trimmed,))
        return self


@dataclass(frozen=True)
class NamedTypeEntry:
    node: dict
    full_name: str
    scope: AvroScope

    @property
    def simple_name(self) -> str:
        if "." in self.full_name:
            return self.full_name.rsplit(".", 1)[-1]
        return self.full_name


class AvroSymbolTable:
    """Indexes named Avro definitions by fully qualified and simple names."""

    def __init__(self) -> None:
        self._by_fullname: dict[str, NamedTypeEntry] = {}
        self._by_simple: dict[str, list[NamedTypeEntry]] = defaultdict(list)

    def register(self, entry: NamedTypeEntry) -> None:
        self._by_fullname[entry.full_name] = entry
        self._by_simple[entry.simple_name].append(entry)

    def lookup(self, name: str, scope: AvroScope) -> tuple[NamedTypeEntry | None, str]:
        if not isinstance(name, str):
            return None, name
        trimmed = name.strip()
        if not trimmed:
            return None, trimmed

        normalized = scope.qualify(trimmed)
        entry = self._by_fullname.get(normalized)
        if entry is not None:
            return entry, normalized

        entry = self._by_fullname.get(trimmed)
        if entry is not None:
            return entry, normalized

        candidate_key = trimmed.rsplit(".", 1)[-1]
        candidates = self._by_simple.get(candidate_key)
        if candidates:
            if len(candidates) == 1:
                return candidates[0], normalized
            desired_namespace = scope.namespace
            for candidate in candidates:
                candidate_ns = (
                    candidate.full_name.rsplit(".", 1)[0]
                    if "." in candidate.full_name
                    else None
                )
                if candidate_ns == desired_namespace:
                    return candidate, normalized
            return candidates[0], normalized

        return None, normalized

    def iter_entries(self):
        return self._by_fullname.values()


def _build_avro_symbol_table(schema) -> AvroSymbolTable:
    table = AvroSymbolTable()

    def walk(node, scope: AvroScope) -> None:
        if isinstance(node, dict):
            scope_with_hint = scope
            hinted = _namespace_hint(node)
            if hinted is not None:
                scope_with_hint = scope_with_hint.with_namespace(hinted)

            node_type = node.get("type")
            is_named = (
                isinstance(node_type, str)
                and node_type in ("record", "enum", "fixed")
                and isinstance(node.get("name"), str)
                and node["name"].strip() != ""
            )

            named_scope = scope_with_hint
            if is_named:
                full_name = _resolve_avro_fullname(
                    node["name"], node.get("namespace"), scope_with_hint.namespace
                )
                child_namespace = _namespace_for_children(
                    node, full_name, scope_with_hint.namespace
                )
                named_scope = AvroScope(
                    child_namespace,
                    scope_with_hint.path + (node["name"].split(".")[-1],),
                )
                table.register(NamedTypeEntry(node, full_name, named_scope))

            for key, value in node.items():
                if key == "fields" and isinstance(value, list):
                    field_scope_base = named_scope if is_named else scope_with_hint
                    for field in value:
                        if isinstance(field, dict):
                            walk(field, field_scope_base.push(field.get("name")))
                        else:
                            walk(field, field_scope_base)
                    continue

                if key == "items":
                    walk(value, named_scope)
                    continue

                if key == "values":
                    walk(value, named_scope)
                    continue

                if key == "types":
                    if isinstance(value, list):
                        for item in value:
                            walk(item, named_scope)
                    elif isinstance(value, dict):
                        for item in value.values():
                            walk(item, named_scope)
                    else:
                        walk(value, named_scope)
                    continue

                walk(value, scope_with_hint)
            return

        if isinstance(node, list):
            for item in node:
                walk(item, scope)

    walk(schema, AvroScope())
    return table


def _namespace_hint(node) -> str | None:
    if isinstance(node, dict):
        raw = node.get("namespace")
        if isinstance(raw, str):
            trimmed = raw.strip()
            if trimmed:
                return trimmed
    return None


def _resolve_avro_fullname(
    name: str, namespace, enclosing_namespace: str | None
) -> str:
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


def _namespace_for_children(
    node, full_name: str | None, enclosing_namespace: str | None
) -> str | None:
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
    table = _build_avro_symbol_table(schema)
    for entry in table.iter_entries():
        names.add(entry.full_name)
        names.add(entry.simple_name)
    return names


def _gather_avro_unresolved_refs(node, scope: AvroScope | None = None) -> set[str]:
    refs: set[str] = set()
    initial_scope = scope or AvroScope()

    def visit(current, current_scope: AvroScope) -> None:
        if isinstance(current, dict):
            scope_with_hint = current_scope
            hinted = _namespace_hint(current)
            if hinted is not None:
                scope_with_hint = scope_with_hint.with_namespace(hinted)

            node_type = current.get("type")
            is_named = (
                isinstance(node_type, str)
                and node_type in ("record", "enum", "fixed")
                and isinstance(current.get("name"), str)
                and current["name"].strip() != ""
            )

            named_scope = scope_with_hint
            if is_named:
                full_name = _resolve_avro_fullname(
                    current["name"], current.get("namespace"), scope_with_hint.namespace
                )
                child_namespace = _namespace_for_children(
                    current, full_name, scope_with_hint.namespace
                )
                named_scope = AvroScope(
                    child_namespace,
                    scope_with_hint.path + (current["name"].split(".")[-1],),
                )

            if isinstance(node_type, str):
                if node_type not in PRIMITIVES:
                    normalized = scope_with_hint.qualify(node_type)
                    if isinstance(normalized, str) and normalized:
                        refs.add(normalized)
                elif node_type == "array":
                    visit(current.get("items"), named_scope)
                elif node_type == "map":
                    visit(current.get("values"), named_scope)
                elif node_type == "record":
                    fields = current.get("fields")
                    if isinstance(fields, list):
                        for field in fields:
                            visit(field, named_scope)
            elif isinstance(node_type, dict):
                visit(node_type, scope_with_hint)
            elif isinstance(node_type, list):
                for branch in node_type:
                    visit(branch, scope_with_hint)

            fields = current.get("fields")
            if isinstance(fields, list) and not (
                isinstance(node_type, str) and node_type == "record"
            ):
                for field in fields:
                    visit(field, named_scope)

            if "items" in current and not (
                isinstance(node_type, str) and node_type == "array"
            ):
                visit(current.get("items"), named_scope)
            if "values" in current and not (
                isinstance(node_type, str) and node_type == "map"
            ):
                visit(current.get("values"), named_scope)
            if "type" in current and not isinstance(node_type, (str, dict, list)):
                visit(current.get("type"), scope_with_hint)

            type_defs = current.get("types")
            if isinstance(type_defs, list):
                for item in type_defs:
                    visit(item, named_scope)
            elif isinstance(type_defs, dict):
                for item in type_defs.values():
                    visit(item, named_scope)
            return

        if isinstance(current, list):
            for item in current:
                visit(item, current_scope)
            return

        if isinstance(current, str):
            if current not in PRIMITIVES:
                normalized = current_scope.qualify(current)
                if isinstance(normalized, str) and normalized:
                    refs.add(normalized)

    visit(node, initial_scope)
    return {name for name in refs if isinstance(name, str) and name}


def _resolve_avro_named_once(schema: OrderedDict):
    table = _build_avro_symbol_table(schema)
    progress = False
    resolved: set[str] = set()

    def resolve_type(value, depth: int, scope: AvroScope):
        nonlocal progress
        if depth > MAX_DEPTH:
            return value
        if isinstance(value, str):
            if value in PRIMITIVES:
                return value
            entry, normalized = table.lookup(value, scope)
            if entry is None:
                return value
            progress = True
            if entry.full_name:
                resolved.add(entry.full_name)
            if isinstance(normalized, str) and normalized:
                resolved.add(normalized)
            return deref(entry.node, depth + 1, entry.scope)
        if isinstance(value, list):
            return [resolve_type(branch, depth + 1, scope) for branch in value]
        if isinstance(value, dict):
            return deref(value, depth + 1, scope)
        return value

    def deref(node, depth=0, scope: AvroScope | None = None):
        nonlocal progress
        if depth > MAX_DEPTH:
            return node
        current_scope = scope or AvroScope()
        if isinstance(node, dict):
            scope_with_hint = current_scope
            hinted = _namespace_hint(node)
            if hinted is not None:
                scope_with_hint = scope_with_hint.with_namespace(hinted)

            node_type = node.get("type")
            is_named = (
                isinstance(node_type, str)
                and node_type in ("record", "enum", "fixed")
                and isinstance(node.get("name"), str)
                and node["name"].strip() != ""
            )

            named_scope = scope_with_hint
            if is_named:
                full_name = _resolve_avro_fullname(
                    node["name"], node.get("namespace"), scope_with_hint.namespace
                )
                child_namespace = _namespace_for_children(
                    node, full_name, scope_with_hint.namespace
                )
                named_scope = AvroScope(
                    child_namespace,
                    scope_with_hint.path + (node["name"].split(".")[-1],),
                )

            out = node.__class__()
            for key, value in node.items():
                if key == "type":
                    out[key] = resolve_type(value, depth + 1, scope_with_hint)
                elif key == "fields" and isinstance(value, list):
                    field_scope_base = named_scope if is_named else scope_with_hint
                    fields = []
                    for field in value:
                        if isinstance(field, dict):
                            fields.append(
                                deref(
                                    field,
                                    depth,
                                    field_scope_base.push(field.get("name")),
                                )
                            )
                        else:
                            fields.append(field)
                    out[key] = fields
                elif key == "items":
                    out[key] = resolve_type(value, depth + 1, named_scope)
                elif key == "values":
                    out[key] = resolve_type(value, depth, named_scope)
                elif key == "types":
                    if isinstance(value, list):
                        out[key] = [deref(x, depth + 1, named_scope) for x in value]
                    elif isinstance(value, dict):
                        out[key] = value.__class__(
                            (k, deref(v, depth + 1, named_scope))
                            for k, v in value.items()
                        )
                    else:
                        out[key] = value
                else:
                    out[key] = value
            return out
        if isinstance(node, list):
            return [resolve_type(x, depth + 1, current_scope) for x in node]
        return node

    out = deref(schema, 0, AvroScope())
    return progress, out, resolved
