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
        candidate = _fingerprint(candidate_materialized)
        if not isinstance(existing, Mapping):
            raise ValueError(
                f"Conflicting Avro named type definition: {full_name}"
            )
        if candidate != existing["fingerprint"]:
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
    seen[full_name] = {
        "fingerprint": _fingerprint(materialized),
        "definition": materialized,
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


def _fingerprint(node: Mapping[str, Any]) -> str:
    return json.dumps(node, sort_keys=True, separators=(",", ":"))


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
