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


def serialise_topic_entries() -> List[Dict[str, Any]]:
    topics = TopicsDictionary.get_all()
    return [{
            "topic_id": topic.id,
            "topic_name": topic.topic_name,
            "partitions_count": topic.partitions_count,
        } for topic in topics ]

def serialise_subject_entries() -> List[Dict[str, Any]]:
    subjects = SubjectsDictionary.get_all()
    return [ {
            "subject_id": subject.id,
            "subject_name": subject.subject_name,
        } for subject in subjects ]

def serialise_schema_metadata(schema: SchemasDictionary) -> Dict[str, Any]:
    return {
        "schema_id": schema.schema_id,
        "schema_display_name": (f"{schema.schema_name}-v{schema.version}-{schema.schema_type}"),
    }

def serialise_subjects_for_topic(topic_id: int) -> List[Dict[str, Any]]:
    subjects = TopicSubjectsMap.get_subjects_for_topic(topic_id)
    return [ {
            "subject_id": subject.id,
            "subject_name": subject.subject_name,
        } for subject in subjects ]

def serialise_schema_metadata_for_subject(subject_id: int) -> List[Dict[str, Any]]:
    schemas = SubjectsSchemasMap.get_schemas_metadata_for_subject(subject_id)
    return [serialise_schema_metadata(schema) for schema in schemas]

def serialise_schema_metadata_for_schema(schema_id: int) -> Dict[str, Any]:
    schema = SchemasDictionary.get_schema_metadata(schema_id)
    return serialise_schema_metadata(schema)

def serialise_subjects_for_topic_and_schema(
    topic_id: int, schema_id: int) -> List[Dict[str, Any]]:
    subjects = SubjectsSchemasMap.get_subjects_for_topic_and_schema(topic_id, schema_id)
    return [{
            "subject_id": subject.id,
            "subject_name": subject.subject_name,
        } for subject in subjects]

def serialise_schema_content(schema_id: int) -> Dict[str, Any]:
    schema_text = SchemasDictionary.get_schema(schema_id)
    return {"schema_id": schema_id, "schema": schema_text}

def serialise_subjects_for_topic(topic_id: int) -> List[Dict[str, Any]]:
    subjects = TopicSubjectsMap.get_subjects_for_topic(topic_id)
    return [serialise_subject_entry(subject) for subject in subjects]

def serialise_schema_metadata_for_subject(subject_id: int) -> List[Dict[str, Any]]:
    schemas = SubjectsSchemasMap.get_schemas_metadata_for_subject(subject_id)
    return [ serialise_schema_metadata(schema, subject_id=subject_id) for schema in schemas ]

def serialise_schema_metadata_for_schema(
    schema_id: int, *, subject_id: int | None = None) -> Dict[str, Any]:
    schema = SchemasDictionary.get_schema_metadata(schema_id)
    return serialise_schema_metadata(schema, subject_id=subject_id)

def serialise_subjects_for_topic_and_schema(
    topic_id: int, schema_id: int) -> List[Dict[str, Any]]:
subjects = SubjectsSchemasMap.get_subjects_for_topic_and_schema(topic_id, schema_id)
    return [serialise_subject_entry(subject) for subject in subjects]

def serialise_schema_content(schema_id: int) -> Dict[str, Any]:
    schema_text = SchemasDictionary.get_schema(schema_id)
    return {"schema_id": schema_id, "schema": schema_text}

__all__ = [
    "serialise_topic_entries",
    "serialise_subject_entries",
    "serialise_schema_metadata",
    "serialise_subjects_for_topic",
    "serialise_schema_metadata_for_subject",
    "serialise_schema_metadata_for_schema",
    "serialise_subjects_for_topic_and_schema",
    "serialise_schema_content",
]
