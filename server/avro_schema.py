"""Helpers for working with Avro schemas used across the backend."""
from __future__ import annotations

import json
from collections import OrderedDict
from collections.abc import Mapping
from copy import deepcopy
from typing import Any, Dict

from server.constants import SCHEMA_REFERENCE_RECURSION_LIMIT


_SENTINEL = object()
_NAMED_TYPES = {"record", "enum", "fixed"}
_PRIMITIVE_TYPES = {
    "null",
    "boolean",
    "int",
    "long",
    "float",
    "double",
    "bytes",
    "string",
}
_DROP_DEFAULT = object()
_UNWRAP_UNION_KEYS = {
    "null",
    "boolean",
    "int",
    "long",
    "float",
    "double",
    "bytes",
    "string",
}


def dedupe_named_types(schema: Any) -> Any:
    """Return a copy of *schema* with duplicate named type definitions replaced.

    ``flatten_refs_or_fail`` expands Avro named type references into fully
    inlined dictionaries so the UI can inspect nested fields. When those
    expanded schemas are handed to :func:`fastavro.schema.parse_schema`, the
    parser sees the repeated ``name`` entries and raises ``SchemaParseException``
    for "redefined named type". Before we parse for validation or writing we
    collapse repeat definitions back into string references using their fully
    qualified names.
    """

    clone = deepcopy(schema)
    seen: Dict[str, Any] = {}
    return _walk_node(clone, seen, enclosing_namespace=None, depth=0)


def prepare_named_types_for_parsing(schema: Any) -> Any:
    """Collapse duplicate named types and scrub invalid defaults."""

    deduped = dedupe_named_types(schema)
    return _scrub_invalid_defaults(deduped)


def _scrub_invalid_defaults(node: Any, *, field_name: str | None = None):
    if isinstance(node, list):
        return [
            _scrub_invalid_defaults(branch, field_name=field_name)
            for branch in node
        ]

    if isinstance(node, (dict, OrderedDict)):
        clone = node.__class__(node)

        if "type" in clone:
            clone["type"] = _scrub_invalid_defaults(
                clone.get("type"), field_name=field_name
            )

        node_type = clone.get("type")
        if isinstance(node_type, list):
            clone["type"] = [
                _scrub_invalid_defaults(branch, field_name=field_name)
                for branch in node_type
            ]
            node_type = clone.get("type")

        if isinstance(node_type, Mapping):
            clone["type"] = _scrub_invalid_defaults(
                node_type, field_name=field_name
            )
            node_type = clone.get("type")

        if clone.get("type") == "array" and "items" in clone:
            clone["items"] = _scrub_invalid_defaults(
                clone.get("items"), field_name=field_name
            )

        if clone.get("type") == "map" and "values" in clone:
            clone["values"] = _scrub_invalid_defaults(
                clone.get("values"), field_name=field_name
            )

        if clone.get("type") == "record" and isinstance(clone.get("fields"), list):
            new_fields = []
            for field in clone.get("fields", []):
                if not isinstance(field, (dict, OrderedDict)):
                    new_fields.append(field)
                    continue

                sanitized = field.__class__(field)
                name = sanitized.get("name")
                sanitized_type = _scrub_invalid_defaults(
                    sanitized.get("type"), field_name=name
                )
                if sanitized_type is not None:
                    sanitized["type"] = sanitized_type

                if "default" in sanitized:
                    normalized = _normalize_union_default(
                        sanitized.get("type"), sanitized.get("default"), name
                    )
                    if normalized is _DROP_DEFAULT:
                        sanitized.pop("default", None)
                    else:
                        sanitized["default"] = normalized

                new_fields.append(sanitized)
            clone["fields"] = new_fields

        return clone

    return node


def _normalize_union_default(field_type: Any, default: Any, field_name: str | None):
    if isinstance(field_type, (dict, OrderedDict)):
        type_decl = field_type.get("type")
        if isinstance(type_decl, list):
            branches = type_decl
        else:
            return default
    elif isinstance(field_type, list):
        branches = field_type
    else:
        return default

    if not branches:
        return default

    cleaned = default
    if isinstance(cleaned, dict) and len(cleaned) == 1:
        key, value = next(iter(cleaned.items()))
        if key == field_name or key in _UNWRAP_UNION_KEYS:
            cleaned = value

    if _is_null_literal(cleaned):
        cleaned = None

    primary = branches[0] if branches else None
    if _is_null_type(primary):
        if cleaned is None:
            return None
        return _DROP_DEFAULT

    return cleaned


def _is_null_type(branch: Any) -> bool:
    if branch is None:
        return True
    if isinstance(branch, str):
        return branch.lower() == "null"
    if isinstance(branch, (dict, OrderedDict)):
        type_decl = branch.get("type")
        if isinstance(type_decl, str):
            return type_decl.lower() == "null"
    return False


def _is_null_literal(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, str):
        stripped = value.strip().lower()
        return stripped == "" or stripped == "null"
    return False


def _walk_node(
    node: Any,
    seen: Dict[str, Any],
    enclosing_namespace: str | None,
    *,
    depth: int,
):
    if depth >= SCHEMA_REFERENCE_RECURSION_LIMIT:
        return node

    next_depth = depth + 1

    if isinstance(node, list):
        return [
            _walk_node(item, seen, enclosing_namespace, depth=next_depth)
            for item in node
        ]

    if isinstance(node, (dict, OrderedDict)):
        container = node.__class__(node)
        node_type = container.get("type")

        if isinstance(node_type, list):
            container["type"] = [
                _walk_node(branch, seen, enclosing_namespace, depth=next_depth)
                for branch in node_type
            ]
            return container

        if isinstance(node_type, Mapping):
            container["type"] = _walk_node(
                node_type, seen, enclosing_namespace, depth=next_depth
            )
            return container

        if isinstance(node_type, str):
            lowered = node_type.lower()
            if lowered in _NAMED_TYPES:
                return _handle_named_type(
                    container,
                    lowered,
                    seen,
                    enclosing_namespace,
                    depth=next_depth,
                )
            if lowered == "array" and "items" in container:
                container["items"] = _walk_node(
                    container.get("items"),
                    seen,
                    enclosing_namespace,
                    depth=next_depth,
                )
            elif lowered == "map" and "values" in container:
                container["values"] = _walk_node(
                    container.get("values"),
                    seen,
                    enclosing_namespace,
                    depth=next_depth,
                )
            return container

        return container

    return node


def _handle_named_type(
    node: Mapping[str, Any],
    node_type: str,
    seen: Dict[str, Any],
    enclosing_namespace: str | None,
    *,
    depth: int,
):
    if depth >= SCHEMA_REFERENCE_RECURSION_LIMIT:
        return node

    next_depth = depth + 1
    name = node.get("name")
    if not isinstance(name, str) or name == "":
        return _dedupe_named_children(
            node,
            node_type,
            seen,
            enclosing_namespace,
            depth=next_depth,
        )

    namespace = node.get("namespace") if isinstance(node, Mapping) else None
    full_name = _resolve_fullname(name, namespace, enclosing_namespace)
    child_namespace = _namespace_for_children(node, full_name, enclosing_namespace)

    existing = seen.get(full_name)
    if existing is _SENTINEL:
        return full_name
    if existing is not None:
        candidate_materialized = _dedupe_named_children(
            node,
            node_type,
            seen,
            child_namespace,
            depth=next_depth,
        )
        candidate_fingerprint, _ = _fingerprint_named_type(
            candidate_materialized,
            seen,
            full_name,
            child_namespace,
            depth=next_depth,
        )
        if not isinstance(existing, Mapping):
            raise ValueError(
                f"Conflicting Avro named type definition: {full_name}"
            )
        if candidate_fingerprint != existing["fingerprint"]:
            raise ValueError(
                _format_named_type_conflict(
                    full_name,
                    existing["definition"],
                    candidate_materialized,
                )
            )
        return full_name

    seen[full_name] = _SENTINEL
    materialized = _dedupe_named_children(
        node,
        node_type,
        seen,
        child_namespace,
        depth=next_depth,
    )
    fingerprint, canonical = _fingerprint_named_type(
        materialized,
        seen,
        full_name,
        child_namespace,
        depth=next_depth,
    )
    seen[full_name] = {
        "fingerprint": fingerprint,
        "definition": materialized,
        "canonical": canonical,
    }
    return materialized


def _dedupe_named_children(
    node: Mapping[str, Any],
    node_type: str,
    seen: Dict[str, Any],
    enclosing_namespace: str | None,
    *,
    depth: int,
):
    if depth >= SCHEMA_REFERENCE_RECURSION_LIMIT:
        return node

    next_depth = depth + 1
    container = node.__class__(node)
    if node_type == "record":
        fields = container.get("fields")
        if isinstance(fields, (list, tuple)):
            new_fields = []
            for field in fields:
                if isinstance(field, (dict, OrderedDict)):
                    cloned_field = field.__class__(field)
                    if "type" in cloned_field:
                        cloned_field["type"] = _walk_node(
                            cloned_field["type"],
                            seen,
                            enclosing_namespace,
                            depth=next_depth,
                        )
                    new_fields.append(cloned_field)
                else:
                    new_fields.append(field)
            container["fields"] = new_fields
    return container


def _resolve_fullname(name: str, namespace: Any, enclosing_namespace: str | None) -> str:
    if "." in name:
        return name

    ns = None
    if isinstance(namespace, str) and namespace != "":
        ns = namespace
    elif enclosing_namespace:
        ns = enclosing_namespace

    return f"{ns}.{name}" if ns else name


def _namespace_for_children(
    node: Mapping[str, Any],
    full_name: str,
    enclosing_namespace: str | None,
) -> str | None:
    namespace = node.get("namespace") if isinstance(node, Mapping) else None
    if isinstance(namespace, str) and namespace != "":
        return namespace
    if "." in full_name:
        return full_name.rsplit(".", 1)[0]
    return enclosing_namespace


def _fingerprint_named_type(
    node: Mapping[str, Any],
    seen: Dict[str, Any],
    full_name: str,
    enclosing_namespace: str | None,
    *,
    depth: int,
) -> tuple[str, Any]:
    canonical = _canonicalize_node(
        node,
        seen,
        enclosing_namespace,
        depth=depth,
        stack=set(),
        skip_reuse={full_name},
        allow_reuse=False,
    )
    fingerprint = json.dumps(
        canonical, sort_keys=True, separators=(",", ":")
    )
    return fingerprint, canonical


def _canonicalize_node(
    node: Any,
    seen: Dict[str, Any],
    enclosing_namespace: str | None,
    *,
    depth: int,
    stack: set[str],
    skip_reuse: set[str] | None,
    allow_reuse: bool,
) -> Any:
    if depth >= SCHEMA_REFERENCE_RECURSION_LIMIT:
        return node

    next_depth = depth + 1

    if isinstance(node, list):
        return [
                _canonicalize_node(
                    item,
                    seen,
                    enclosing_namespace,
                    depth=next_depth,
                    stack=stack,
                    skip_reuse=skip_reuse,
                    allow_reuse=allow_reuse,
                )
            for item in node
        ]

    if isinstance(node, (dict, OrderedDict)):
        container = node.__class__(node)
        node_type = container.get("type")

        if isinstance(node_type, list):
            container["type"] = [
                _canonicalize_node(
                    branch,
                    seen,
                    enclosing_namespace,
                    depth=next_depth,
                    stack=stack,
                    skip_reuse=skip_reuse,
                    allow_reuse=allow_reuse,
                )
                for branch in node_type
            ]
            return container

        if isinstance(node_type, Mapping):
            container["type"] = _canonicalize_node(
                node_type,
                seen,
                enclosing_namespace,
                depth=next_depth,
                stack=stack,
                skip_reuse=skip_reuse,
                allow_reuse=allow_reuse,
            )
            return container

        if isinstance(node_type, str):
            lowered = node_type.lower()
            if lowered in _NAMED_TYPES:
                return _canonicalize_named_type(
                    container,
                    lowered,
                    seen,
                    enclosing_namespace,
                    depth=next_depth,
                    stack=stack,
                    skip_reuse=skip_reuse,
                    allow_reuse=allow_reuse,
                )
            if lowered == "array" and "items" in container:
                container["items"] = _canonicalize_node(
                    container.get("items"),
                    seen,
                    enclosing_namespace,
                    depth=next_depth,
                    stack=stack,
                    skip_reuse=skip_reuse,
                    allow_reuse=allow_reuse,
                )
            elif lowered == "map" and "values" in container:
                container["values"] = _canonicalize_node(
                    container.get("values"),
                    seen,
                    enclosing_namespace,
                    depth=next_depth,
                    stack=stack,
                    skip_reuse=skip_reuse,
                    allow_reuse=allow_reuse,
                )
            return container

        return container

    if isinstance(node, str):
        full_name = _maybe_resolve_named_reference(node, enclosing_namespace, seen)
        if full_name is None:
            return node

        if not allow_reuse:
            return full_name

        if full_name not in stack and (skip_reuse is None or full_name not in skip_reuse):
            existing = seen.get(full_name)
            if isinstance(existing, Mapping):
                canonical = existing.get("canonical")
                if canonical is not None:
                    return deepcopy(canonical)
        return full_name

    return node


def _canonicalize_named_type(
    node: Mapping[str, Any],
    node_type: str,
    seen: Dict[str, Any],
    enclosing_namespace: str | None,
    *,
    depth: int,
    stack: set[str],
    skip_reuse: set[str] | None,
    allow_reuse: bool,
):
    name = node.get("name")
    if not isinstance(name, str) or name == "":
        container = node.__class__(node)
        if node_type == "record" and isinstance(container.get("fields"), list):
            new_fields = []
            for field in container.get("fields", []):
                if isinstance(field, (dict, OrderedDict)) and "type" in field:
                    cloned_field = field.__class__(field)
                    cloned_field["type"] = _canonicalize_node(
                        cloned_field.get("type"),
                        seen,
                        enclosing_namespace,
                        depth=depth + 1,
                        stack=stack,
                        skip_reuse=skip_reuse,
                        allow_reuse=allow_reuse,
                    )
                    new_fields.append(cloned_field)
                else:
                    new_fields.append(field)
            container["fields"] = new_fields
        return container

    namespace = node.get("namespace") if isinstance(node, Mapping) else None
    full_name = _resolve_fullname(name, namespace, enclosing_namespace)

    existing = seen.get(full_name)
    if (
        allow_reuse
        and isinstance(existing, Mapping)
        and existing is not _SENTINEL
        and existing.get("canonical") is not None
        and full_name not in stack
        and (skip_reuse is None or full_name not in skip_reuse)
    ):
        return deepcopy(existing["canonical"])

    child_namespace = _namespace_for_children(node, full_name, enclosing_namespace)

    if full_name in stack:
        return {"type": node_type, "name": full_name}

    stack.add(full_name)
    try:
        container = node.__class__(node)

        if node_type == "record":
            fields = container.get("fields")
            if isinstance(fields, (list, tuple)):
                new_fields = []
                for field in fields:
                    if isinstance(field, (dict, OrderedDict)) and "type" in field:
                        cloned_field = field.__class__(field)
                        cloned_field["type"] = _canonicalize_node(
                            cloned_field.get("type"),
                            seen,
                            child_namespace,
                            depth=depth,
                            stack=stack,
                            skip_reuse=skip_reuse,
                            allow_reuse=allow_reuse,
                        )
                        new_fields.append(cloned_field)
                    else:
                        new_fields.append(field)
                container["fields"] = new_fields
        elif node_type == "enum":
            symbols = container.get("symbols")
            if isinstance(symbols, list):
                container["symbols"] = list(symbols)
        elif node_type == "fixed":
            size = container.get("size")
            if size is not None:
                container["size"] = size

        container["type"] = node_type
        container["name"] = full_name
        container.pop("namespace", None)
        return container
    finally:
        stack.remove(full_name)


def _maybe_resolve_named_reference(
    name: str,
    enclosing_namespace: str | None,
    seen: Mapping[str, Any],
) -> str | None:
    lowered = name.lower()
    if lowered in _PRIMITIVE_TYPES:
        return None

    full_name = _resolve_fullname(name, None, enclosing_namespace)
    if full_name in seen:
        return full_name
    return None


def _format_named_type_conflict(
    full_name: str,
    first: Mapping[str, Any],
    second: Mapping[str, Any],
) -> str:
    formatted_first = json.dumps(first, sort_keys=True, indent=2, ensure_ascii=False)
    formatted_second = json.dumps(second, sort_keys=True, indent=2, ensure_ascii=False)
    return (
        f"Conflicting Avro named type definition: {full_name}. First definition:\n"
        f"{formatted_first}\nConflicting definition:\n{formatted_second}"
    )


__all__ = ["dedupe_named_types"]
