"""Serialise cached topics, subjects, and schemas for registry-aware UIs."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, List

from stream_weaver.core.sw_server_core import (
    SchemasDictionary,
    SubjectsDictionary,
    SubjectsSchemasMap,
    TopicsDictionary,
)


def serialise_topic_entry(topic: TopicsDictionary) -> Dict[str, Any]:
    return {
        "id": topic.id,
        "name": topic.topic_name,
        "partitions": topic.partitions_count,
    }


def serialise_subject_entry(subject: SubjectsDictionary) -> Dict[str, Any]:
    return {
        "id": subject.id,
        "name": subject.subject_name,
    }


def serialise_schema_metadata(
    schema: SchemasDictionary, *, subject_id: int | None = None
) -> Dict[str, Any]:
    payload: Dict[str, Any] = {
        "schema_id": schema.schema_id,
        "id": schema.schema_id,
        "version": schema.version,
        "schema_name": schema.schema_name,
        "schema_type": schema.schema_type,
    }
    if subject_id is not None:
        payload["subject_id"] = subject_id
        try:
            payload["subject"] = SubjectsDictionary.get_subject_name(subject_id)
        except KeyError:
            pass
    return payload


def build_topic_bundle_payload() -> Dict[str, Any]:
    """Serialise the cached topics, subjects, and schema catalogue."""

    timestamp = datetime.now(timezone.utc).isoformat()

    topics = sorted(
        TopicsDictionary.get_all(), key=lambda entry: entry.topic_name.lower()
    )
    subjects = sorted(
        SubjectsDictionary.get_all(), key=lambda entry: entry.subject_name.lower()
    )
    schemas = sorted(
        SchemasDictionary.get_all(),
        key=lambda entry: (entry.schema_name or "", entry.schema_id),
    )

    catalog: List[Dict[str, Any]] = [serialise_topic_entry(topic) for topic in topics]
    topic_ids = {topic.topic_name: topic.id for topic in topics}
    topic_partitions: Dict[str, int] = {}
    for topic in topics:
        try:
            count = TopicsDictionary.get_topic_partitions_count_by_name(
                topic.topic_name
            )
        except KeyError:
            count = topic.partitions_count
        topic_partitions[topic.topic_name] = count

    subject_catalog = [serialise_subject_entry(subject) for subject in subjects]

    subject_schemas: Dict[str, List[Dict[str, Any]]] = {}
    for subject in subjects:
        try:
            schema_entries = SubjectsSchemasMap.get_schemas_metadata_for_subject(
                subject.id
            )
        except Exception:
            schema_entries = []
        subject_schemas[subject.subject_name] = [
            serialise_schema_metadata(schema_entry, subject_id=subject.id)
            for schema_entry in schema_entries
        ]

    schema_catalog = [serialise_schema_metadata(schema) for schema in schemas]

    return {
        "generated_at": timestamp,
        "topics": [topic.topic_name for topic in topics],
        "catalog": catalog,
        "topic_ids": topic_ids,
        "topic_partitions": topic_partitions,
        "subjects": subject_catalog,
        "schemas": schema_catalog,
        "subject_schemas": subject_schemas,
        "topic_subjects": {},
        "subject_topics": {},
        "subject_strategies": {},
    }


__all__ = [
    "serialise_topic_entry",
    "serialise_subject_entry",
    "serialise_schema_metadata",
    "build_topic_bundle_payload",
]
