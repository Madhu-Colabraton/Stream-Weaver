"""Shared helpers for serialising registry catalog data."""

from __future__ import annotations

from typing import Any, Dict

from stream_weaver.core.sw_server_core import (
    SchemasDictionary,
    SubjectsDictionary,
    TopicsDictionary,
)


def serialise_topic_entry(topic: TopicsDictionary) -> Dict[str, Any]:
    """Serialise a cached topic entry."""

    return {
        "id": topic.id,
        "name": topic.topic_name,
        "partitions": topic.partitions_count,
    }


def serialise_subject_entry(subject: SubjectsDictionary) -> Dict[str, Any]:
    """Serialise a cached subject entry."""

    return {
        "id": subject.id,
        "name": subject.subject_name,
    }


def serialise_schema_metadata(
    schema: SchemasDictionary, *, subject_id: int | None = None
) -> Dict[str, Any]:
    """Serialise schema metadata from the registry cache."""

    payload: Dict[str, Any] = {
        "schema_id": schema.schema_id,
        "version": schema.version,
        "schema_name": schema.schema_name,
        "schema_type": schema.schema_type,
    }
    if subject_id is not None:
        payload["subject_id"] = subject_id
    return payload


__all__ = [
    "serialise_topic_entry",
    "serialise_subject_entry",
    "serialise_schema_metadata",
]


def __getattr__(name: str) -> Any:
    """Provide a clear error for the removed lookup helper."""

    if name == "serialise_schema_metadata_lookup":
        raise AttributeError(
            "'serialise_schema_metadata_lookup' has been removed; use "
            "'serialise_schema_metadata' instead."
        )
    raise AttributeError(name)
