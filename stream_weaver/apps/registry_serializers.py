"""Shared helpers for serialising registry catalog data."""

from __future__ import annotations

from typing import Any, Dict, List

from stream_weaver.core.sw_server_core import (
    SchemasDictionary,
    SubjectsDictionary,
    SubjectsSchemasMap,
    TopicSubjectsMap,
    TopicsDictionary,
)


def serialise_topic_entry() -> List[Dict[str, Any]]:
    """Serialise all cached topic entries."""

    topics = TopicsDictionary.get_all()
    return [
        {
            "topic_id": topic.id,
            "topic_name": topic.topic_name,
            "partitions_count": topic.partitions_count,
        }
        for topic in topics
    ]


def serialise_subject_entry() -> List[Dict[str, Any]]:
    """Serialise all cached subject entries."""

    subjects = SubjectsDictionary.get_all()
    return [
        {
            "subject_id": subject.id,
            "subject_name": subject.subject_name,
        }
        for subject in subjects
    ]


def serialise_schema_metadata(schema: SchemasDictionary) -> Dict[str, Any]:
    """Serialise schema metadata from the registry cache."""

    return {
        "schema_id": schema.schema_id,
        "schema_display_name": (
            f"{schema.schema_name}-v{schema.version}-{schema.schema_type}"
        ),
    }


def serialise_subjects_for_topic(topic_id: int) -> List[Dict[str, Any]]:
    """Serialise the subjects mapped to a topic."""

    subjects = TopicSubjectsMap.get_subjects_for_topic(topic_id)
    return [
        {
            "subject_id": subject.id,
            "subject_name": subject.subject_name,
        }
        for subject in subjects
    ]


def serialise_schema_metadata_for_subject(subject_id: int) -> List[Dict[str, Any]]:
    """Serialise schema metadata for every schema mapped to a subject."""

    schemas = SubjectsSchemasMap.get_schemas_metadata_for_subject(subject_id)
    return [serialise_schema_metadata(schema) for schema in schemas]


def serialise_schema_metadata_for_schema(schema_id: int) -> Dict[str, Any]:
    """Serialise metadata for a schema resolved by schema id."""

    schema = SchemasDictionary.get_schema_metadata(schema_id)
    return serialise_schema_metadata(schema)


def serialise_subjects_for_topic_and_schema(
    topic_id: int, schema_id: int
) -> List[Dict[str, Any]]:
    """Serialise subjects mapped to both a topic and a schema."""

    subjects = SubjectsSchemasMap.get_subjects_for_topic_and_schema(topic_id, schema_id)
    return [
        {
            "subject_id": subject.id,
            "subject_name": subject.subject_name,
        }
        for subject in subjects
    ]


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
    "serialise_schema_content",
]
