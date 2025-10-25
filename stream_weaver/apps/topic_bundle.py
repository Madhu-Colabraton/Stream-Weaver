"""Shared helpers for building Kafka topic catalog payloads.

This module exposes :func:`build_topic_bundle_payload` so that the Kafka
producer and the schema-registry viewer can both serialise the in-memory
topic/subject caches without creating an import cycle between blueprints.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from stream_weaver.core.sw_server_core import (
    SchemasDictionary,
    SubjectsDictionary,
    SubjectsSchemasMap,
    TopicsDictionary,
    TopicSubjectsMap,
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
    """Serialise the cached topic/subject mapping for use in the UI."""

    topics = sorted(
        TopicsDictionary.get_all(), key=lambda entry: entry.topic_name.lower()
    )

    catalog: List[Dict[str, Any]] = []
    topic_partitions: Dict[str, int] = {}
    topic_ids: Dict[str, int] = {}
    topic_subject_records: Dict[str, List[Dict[str, Any]]] = {}

    for topic in topics:
        try:
            partitions = TopicsDictionary.get_topic_partitions_count(topic.id)
        except KeyError:
            partitions = topic.partitions_count
        catalog.append(serialise_topic_entry(topic))
        topic_partitions[topic.topic_name] = partitions
        topic_ids[topic.topic_name] = topic.id
        topic_subject_records.setdefault(topic.topic_name, [])

    subject_topic_map: Dict[str, List[str]] = {}
    subject_strategies: Dict[str, str] = {}

    subject_catalog_by_id: Dict[int, Dict[str, Any]] = {}
    subject_catalog_by_name: Dict[str, Dict[str, Any]] = {}
    subject_schema_cache: Dict[int, List[Dict[str, Any]]] = {}
    subject_schema_map: Dict[str, List[Dict[str, Any]]] = {}
    schema_catalog: Dict[int, Dict[str, Any]] = {}
    latest_schema_cache: Dict[int, SchemasDictionary | None] = {}

    def record_subject(subject_name: Any, subject_id_value: Any) -> str:
        name_hint = subject_name.strip() if isinstance(subject_name, str) else ""
        resolved_id: Optional[int]
        if isinstance(subject_id_value, int):
            resolved_id = subject_id_value
        elif isinstance(subject_id_value, str) and subject_id_value.strip():
            try:
                resolved_id = int(subject_id_value)
            except ValueError:
                resolved_id = None
        else:
            resolved_id = None

        if resolved_id is not None:
            if resolved_id not in subject_catalog_by_id:
                try:
                    subject_entry = SubjectsDictionary.get_subject(resolved_id)
                except KeyError:
                    subject_entry = None
                if subject_entry is not None:
                    payload = serialise_subject_entry(subject_entry)
                    name_hint_local = payload.get("name") or name_hint
                    subject_catalog_by_id[resolved_id] = payload
                    if name_hint_local:
                        name_hint = name_hint_local
                else:
                    if not name_hint:
                        name_hint = str(resolved_id)
                    subject_catalog_by_id[resolved_id] = {
                        "id": resolved_id,
                        "name": name_hint,
                    }
            else:
                if not name_hint:
                    name_hint = subject_catalog_by_id[resolved_id].get("name", "")

            if resolved_id not in subject_schema_cache:
                try:
                    schemas = SubjectsSchemasMap.get_schemas_metadata_for_subject(
                        resolved_id
                    )
                except Exception:
                    schemas = []
                serialised_schemas: List[Dict[str, Any]] = []
                for schema_entry in schemas:
                    metadata = serialise_schema_metadata(
                        schema_entry, subject_id=resolved_id
                    )
                    metadata.setdefault("available", True)
                    serialised_schemas.append(metadata)
                    schema_catalog[schema_entry.schema_id] = dict(metadata)
                subject_schema_cache[resolved_id] = serialised_schemas
            schema_payloads = subject_schema_cache.get(resolved_id) or []
            canonical_name = name_hint or subject_catalog_by_id[resolved_id].get(
                "name", ""
            )
            if canonical_name and schema_payloads:
                subject_schema_map.setdefault(canonical_name, list(schema_payloads))
            return canonical_name

        if not name_hint:
            return ""

        subject_catalog_by_name.setdefault(name_hint, {"id": None, "name": name_hint})
        return name_hint

    for mapping in TopicSubjectsMap.get_all_details():
        topic_name = mapping.get("topic_name") or ""
        subject_name = mapping.get("subject_name") or ""
        topic_id = mapping.get("topic_id")
        subject_id = mapping.get("subject_id")
        strategy = mapping.get("strategy") or ""

        if not topic_name:
            continue

        canonical_subject = record_subject(subject_name, subject_id)
        if not canonical_subject and not subject_name:
            continue

        record: Dict[str, Any] = {
            "topic": topic_name,
            "topic_id": topic_id,
            "subject": canonical_subject or subject_name,
            "subject_id": subject_id,
            "strategy": strategy,
            "qualifier": "topic-found",
        }

        if isinstance(subject_id, int):
            if subject_id not in latest_schema_cache:
                try:
                    latest_schema_cache[subject_id] = (
                        SubjectsSchemasMap.get_latest_schema_metadata_for_subject(
                            subject_id
                        )
                    )
                except KeyError:
                    latest_schema_cache[subject_id] = None
            schema_entry = latest_schema_cache.get(subject_id)
            if schema_entry is not None:
                record["schema_metadata"] = serialise_schema_metadata(
                    schema_entry, subject_id=subject_id
                )

        topic_subject_records.setdefault(topic_name, []).append(record)
        subject_topic_map.setdefault(canonical_subject or subject_name, []).append(
            topic_name
        )
        if strategy and (canonical_subject or subject_name):
            subject_strategies.setdefault(canonical_subject or subject_name, strategy)

    for subject_entry in TopicSubjectsMap.get_unmapped_subjects():
        record_subject(subject_entry.subject_name, subject_entry.id)

    for topic_name, records in topic_subject_records.items():
        records.sort(key=lambda entry: entry.get("subject", ""))

    subject_catalog = list(subject_catalog_by_id.values()) + list(
        subject_catalog_by_name.values()
    )
    subject_catalog.sort(key=lambda entry: (entry.get("name") or "").lower())

    for entry in subject_catalog:
        subject_name = entry.get("name")
        if isinstance(subject_name, str) and subject_name:
            subject_topic_map.setdefault(subject_name, [])

    schema_catalog_values = list(schema_catalog.values())
    schema_catalog_values.sort(
        key=lambda entry: (
            (entry.get("subject") or "").lower(),
            entry.get("schema_name") or "",
            entry.get("version") or 0,
            entry.get("schema_id") or 0,
        )
    )

    return {
        "topics": [entry["name"] for entry in catalog],
        "catalog": catalog,
        "topic_partitions": topic_partitions,
        "topic_ids": topic_ids,
        "subjects": subject_catalog,
        "subject_schemas": subject_schema_map,
        "schemas": schema_catalog_values,
        "topic_subjects": topic_subject_records,
        "subject_topics": subject_topic_map,
        "subject_strategies": subject_strategies,
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }


__all__ = [
    "build_topic_bundle_payload",
    "serialise_schema_metadata",
    "serialise_subject_entry",
    "serialise_topic_entry",
]

