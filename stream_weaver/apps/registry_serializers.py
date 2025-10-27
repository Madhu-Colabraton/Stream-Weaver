"""Shared helpers for serialising registry catalog data."""

from __future__ import annotations

from typing import Any, Dict, List

from stream_weaver.core.sw_server_core import (
    SchemasDictionary,
    SubjectsDictionary,
    SubjectsSchemasMap,
    TopicsDictionary,
    TopicSubjectsMap,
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


def serialise_subjects_for_topic(topic_id: int) -> List[Dict[str, Any]]:
    """Serialise the subjects mapped to a topic."""

    subjects = TopicSubjectsMap.get_subjects_for_topic(topic_id)
    return [serialise_subject_entry(subject) for subject in subjects]


def serialise_schema_metadata_for_subject(subject_id: int) -> List[Dict[str, Any]]:
    """Serialise schema metadata for every schema mapped to a subject."""

    schemas = SubjectsSchemasMap.get_schemas_metadata_for_subject(subject_id)
    return [
        serialise_schema_metadata(schema, subject_id=subject_id) for schema in schemas
    ]


def serialise_schema_metadata_for_schema(
    schema_id: int, *, subject_id: int | None = None
) -> Dict[str, Any]:
    """Serialise metadata for a schema resolved by schema id."""

    schema = SchemasDictionary.get_schema_metadata(schema_id)
    return serialise_schema_metadata(schema, subject_id=subject_id)


def serialise_subjects_for_topic_and_schema(
    topic_id: int, schema_id: int
) -> List[Dict[str, Any]]:
    """Serialise subjects mapped to both a topic and a schema."""

    subjects = SubjectsSchemasMap.get_subjects_for_topic_and_schema(topic_id, schema_id)
    return [serialise_subject_entry(subject) for subject in subjects]


def serialise_schema_metadata_lookup(
    schema_id: int, *, subject_id: int | None = None
) -> Dict[str, Any]:
    """Alias helper for serialising schema metadata fetched by id."""

    return serialise_schema_metadata_for_schema(schema_id, subject_id=subject_id)


def serialise_schema_content(schema_id: int) -> Dict[str, Any]:
    """Serialise the raw schema text fetched by schema id."""

    schema_text = SchemasDictionary.get_schema(schema_id)
    return {"schema_id": schema_id, "schema": schema_text}


__all__ = [
    "serialise_topic_entry",
    "serialise_subject_entry",
    "serialise_schema_metadata",
    "serialise_subjects_for_topic",
    "serialise_schema_metadata_for_subject",
    "serialise_schema_metadata_for_schema",
    "serialise_subjects_for_topic_and_schema",
    "serialise_schema_metadata_lookup",
    "serialise_schema_content",
]


def __getattr__(name: str) -> Any:
    """Provide a clear error for the removed lookup helper."""

    if name == "serialise_schema_metadata_lookup":
        raise AttributeError(
            "'serialise_schema_metadata_lookup' has been removed; use "
            "'serialise_schema_metadata' instead."
        )
    raise AttributeError(name)
