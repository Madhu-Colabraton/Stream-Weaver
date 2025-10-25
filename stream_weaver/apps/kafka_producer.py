"""Stream-Weaver Kafka-Producer (App C)."""

from __future__ import annotations

import json
from copy import deepcopy
from datetime import datetime, timezone
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from flask import Blueprint, jsonify, render_template, request, url_for
from server.validate_export import _normalize_avro_preview_types

from stream_weaver.core import FieldValidationError, SchemaProcessingError
from stream_weaver.core.sw_server_core import (
    SchemasDictionary,
    SubjectsDictionary,
    SubjectsSchemasMap,
    TopicsDictionary,
    TopicSubjectsMap,
    get_kafka_client_properties,
)

from .json_utils import json_safe_data
from .utils import convert_app_properties_payload
from .workflows import ProducerWorkflow

kafka_producer = Blueprint("kafka_producer", __name__, url_prefix="/kafka-producer")
workflow = ProducerWorkflow()


def _normalise_json_field(value: Any) -> Any:
    """Coerce values so they are safe to emit via :func:`jsonify`."""

    if isinstance(value, dict):
        return {key: _normalise_json_field(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set, frozenset)):
        return [_normalise_json_field(item) for item in value]
    if isinstance(value, memoryview):
        value = value.tobytes()
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).decode("utf-8", errors="replace")
    return value


def _normalise_app_properties_payload(
    raw: Dict[str, Any] | None,
) -> Dict[str, Any] | None:
    if raw is None:
        return None

    if not isinstance(raw, dict):
        raise ValueError("app_properties must be a JSON object.")

    def _require_mapping(candidate: Any, label: str) -> Dict[str, Any]:
        if candidate is None:
            return {}
        if not isinstance(candidate, dict):
            raise ValueError(f"{label} must be a JSON object.")
        return dict(candidate)

    format_hint = str(raw.get("format") or "").strip().lower()

    json_entries: Dict[str, Any] | None = None
    avro_info: Dict[str, Any] | None = None

    if "json" in raw:
        json_entries = _require_mapping(raw.get("json"), "app_properties.json")

    if "entries" in raw:
        entries_map = _require_mapping(raw.get("entries"), "app_properties.entries")
        if format_hint == "avro":
            avro_info = avro_info or {}
            avro_info["entries"] = entries_map
        elif json_entries is None:
            json_entries = entries_map

    if "avro" in raw:
        avro_payload = raw.get("avro")
        avro_map = _require_mapping(avro_payload, "app_properties.avro")
        avro_info = avro_info or {}
        if "entries" in avro_map:
            avro_info["entries"] = _require_mapping(
                avro_map.get("entries"), "app_properties.avro.entries"
            )
        if "binary" in avro_map:
            binary_value = avro_map.get("binary")
            if binary_value is not None and not isinstance(binary_value, str):
                raise ValueError("app_properties.avro.binary must be a base64 string.")
            if binary_value is not None:
                avro_info["binary"] = binary_value
        if "schema" in avro_map:
            avro_info["schema"] = _require_mapping(
                avro_map.get("schema"), "app_properties.avro.schema"
            )
    else:
        binary_value = raw.get("binary")
        if binary_value is not None:
            if not isinstance(binary_value, str):
                raise ValueError("app_properties.binary must be a base64 string.")
            avro_info = avro_info or {}
            avro_info["binary"] = binary_value
        if "schema" in raw:
            avro_info = avro_info or {}
            avro_info["schema"] = _require_mapping(
                raw.get("schema"), "app_properties.schema"
            )

    recognised_keys = {"format", "entries", "json", "avro", "binary", "schema"}
    if json_entries is None and avro_info is None:
        legacy_entries = {
            key: value
            for key, value in raw.items()
            if key not in recognised_keys and isinstance(key, str)
        }
        if legacy_entries:
            json_entries = dict(legacy_entries)

    if format_hint == "avro":
        if avro_info is None:
            raise ValueError("Provide an Avro payload when format is 'avro'.")
        selected_format = "avro"
    elif format_hint == "json":
        selected_format = "json"
    else:
        selected_format = (
            "avro" if avro_info is not None and json_entries is None else "json"
        )

    if json_entries is not None:
        json_entries = dict(json_entries)

    if avro_info is not None:
        avro_copy = {}
        if "entries" in avro_info:
            avro_copy["entries"] = dict(avro_info.get("entries") or {})
        if "binary" in avro_info:
            avro_copy["binary"] = avro_info.get("binary")
        if "schema" in avro_info:
            avro_copy["schema"] = dict(avro_info.get("schema") or {})
        avro_info = avro_copy

    if selected_format == "json" and json_entries is None:
        json_entries = {}

    return {"format": selected_format, "json": json_entries, "avro": avro_info}


def _serialise_topic_entry(topic: TopicsDictionary) -> Dict[str, Any]:
    return {
        "id": topic.id,
        "name": topic.topic_name,
        "partitions": topic.partitions_count,
    }


def _serialise_subject_entry(subject: SubjectsDictionary) -> Dict[str, Any]:
    return {
        "id": subject.id,
        "name": subject.subject_name,
    }


def _serialise_schema_metadata(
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


def _resolve_subject_reference(
    subject_value: Any, subject_id_value: Any
) -> Tuple[str, int]:
    if subject_id_value not in (None, ""):
        try:
            subject_id = int(subject_id_value)
        except (TypeError, ValueError) as exc:
            raise ValueError("subject_id must be an integer.") from exc
        try:
            subject_entry = SubjectsDictionary.get_subject(subject_id)
        except KeyError as exc:
            raise ValueError("Unknown subject identifier.") from exc
        return subject_entry.subject_name, subject_entry.id

    if isinstance(subject_value, str):
        candidate = subject_value.strip()
        if candidate:
            try:
                subject_id = SubjectsDictionary.get_subject_id(candidate)
                subject_entry = SubjectsDictionary.get_subject(subject_id)
            except KeyError as exc:
                raise ValueError("Unknown subject.") from exc
            return subject_entry.subject_name, subject_entry.id

    raise ValueError("Provide a registry subject using 'subject' or 'subject_id'.")


def _resolve_topic_reference(
    topic_value: Any, topic_id_value: Any
) -> Tuple[Optional[str], Optional[int]]:
    if topic_id_value not in (None, ""):
        try:
            topic_id = int(topic_id_value)
        except (TypeError, ValueError) as exc:
            raise ValueError("topic_id must be an integer.") from exc
        try:
            topic_entry = TopicsDictionary.get_topic(topic_id)
        except KeyError as exc:
            raise ValueError("Unknown topic identifier.") from exc
        return topic_entry.topic_name, topic_entry.id

    if isinstance(topic_value, str):
        candidate = topic_value.strip()
        if candidate:
            try:
                topic_id = TopicsDictionary.get_topic_id(candidate)
            except KeyError:
                return candidate, None
            return TopicsDictionary.get_topic(topic_id).topic_name, topic_id

    return None, None


def _resolve_schema_metadata(
    payload: Mapping[str, Any] | None,
    *,
    subject_id: int | None = None,
) -> Dict[str, Any] | None:
    if not isinstance(payload, Mapping) or not payload:
        return None

    schema_id_value = payload.get("schema_id") or payload.get("id")
    subject_id_value = payload.get("subject_id") or subject_id
    version_value = payload.get("version") or payload.get("schema_version")

    resolved_schema: SchemasDictionary | None = None
    resolved_subject_id: int | None = None

    if schema_id_value not in (None, ""):
        try:
            schema_id = int(schema_id_value)
        except (TypeError, ValueError) as exc:
            raise ValueError("schema_metadata.schema_id must be an integer.") from exc
        try:
            resolved_schema = SchemasDictionary.get_schema_metadata(schema_id)
        except KeyError as exc:
            raise ValueError("schema_metadata schema_id was not recognised.") from exc

        if subject_id_value not in (None, ""):
            try:
                resolved_subject_id = int(subject_id_value)
            except (TypeError, ValueError) as exc:
                raise ValueError(
                    "schema_metadata.subject_id must be an integer."
                ) from exc
            try:
                SubjectsDictionary.get_subject(resolved_subject_id)
            except KeyError as exc:
                raise ValueError(
                    "schema_metadata subject_id was not recognised."
                ) from exc

    elif subject_id_value not in (None, ""):
        try:
            resolved_subject_id = int(subject_id_value)
        except (TypeError, ValueError) as exc:
            raise ValueError("schema_metadata.subject_id must be an integer.") from exc
        try:
            SubjectsDictionary.get_subject(resolved_subject_id)
        except KeyError as exc:
            raise ValueError("schema_metadata subject_id was not recognised.") from exc

        if version_value not in (None, ""):
            try:
                version_number = int(version_value)
            except (TypeError, ValueError) as exc:
                raise ValueError("schema_metadata.version must be an integer.") from exc
            try:
                resolved_schema = (
                    SubjectsSchemasMap.get_schema_metadata_for_subject_version(
                        resolved_subject_id, version_number
                    )
                )
            except KeyError as exc:
                raise ValueError(
                    "schema_metadata version was not available for the subject."
                ) from exc
        else:
            try:
                resolved_schema = (
                    SubjectsSchemasMap.get_latest_schema_metadata_for_subject(
                        resolved_subject_id
                    )
                )
            except KeyError as exc:
                raise ValueError(
                    "No schema metadata available for the subject."
                ) from exc

    if resolved_schema is None:
        return None

    metadata = _serialise_schema_metadata(
        resolved_schema, subject_id=resolved_subject_id
    )
    metadata.setdefault("available", True)
    return metadata


def _merge_producer_properties(
    overrides: Mapping[str, Any] | None,
) -> Dict[str, str] | None:
    base = {
        key: str(value)
        for key, value in get_kafka_client_properties().items()
        if isinstance(key, str) and value is not None
    }

    if overrides is None:
        return base or None

    if not isinstance(overrides, Mapping):
        raise ValueError("producer_properties must be a JSON object.")

    for key, value in overrides.items():
        if not isinstance(key, str):
            raise ValueError("producer_properties keys must be strings.")
        if value is None:
            base.pop(key, None)
            continue
        base[key] = value if isinstance(value, str) else str(value)

    return base or None


@kafka_producer.get("/")
def index():
    schema_endpoint = url_for(
        "kafka_registry_schema_viewer.fetch_schema_by_id", schema_id=0
    )
    if schema_endpoint.endswith("/0"):
        schema_endpoint = schema_endpoint[:-2]
    endpoints = {
        "load": url_for("kafka_registry_schema_viewer.api_load"),
        "export": url_for("kafka_registry_schema_viewer.api_export"),
        "session": url_for("kafka_registry_schema_viewer.create_session"),
        "subjects": url_for("kafka_registry_schema_viewer.list_subjects"),
        "versions": url_for(
            "kafka_registry_schema_viewer.list_subject_versions",
            subject="__SUBJECT__",
        ),
        "topics": url_for("kafka_producer.list_topics_catalogue"),
        "topic_bundle": url_for("kafka_producer.api_topic_bundle"),
        "send": url_for("kafka_producer.api_send"),
        "schema": schema_endpoint,
    }

    return render_template(
        "apps/kafka_producer.html",
        app_title="Stream-Weaver Kafka-Producer",
        subjects=[],
        endpoints=endpoints,
    )


@kafka_producer.route("/api/topics", methods=["GET", "POST"])
def list_topics_catalogue():
    topics = sorted(
        TopicsDictionary.get_all(), key=lambda entry: entry.topic_name.lower()
    )

    catalog: List[Dict[str, Any]] = []
    topic_partitions: Dict[str, int] = {}
    topic_ids: Dict[str, int] = {}

    for topic in topics:
        try:
            partitions = TopicsDictionary.get_topic_partitions_count(topic.id)
        except KeyError:
            partitions = topic.partitions_count
        entry = {
            "id": topic.id,
            "name": topic.topic_name,
            "partitions": partitions,
        }
        catalog.append(entry)
        topic_partitions[topic.topic_name] = partitions
        topic_ids[topic.topic_name] = topic.id

    payload = {
        "topics": [entry["name"] for entry in catalog],
        "catalog": catalog,
        "topic_partitions": topic_partitions,
        "topic_ids": topic_ids,
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }

    return jsonify(payload)


@kafka_producer.post("/api/topic-bundle")
def api_topic_bundle():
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
        catalog.append(
            {
                "id": topic.id,
                "name": topic.topic_name,
                "partitions": partitions,
            }
        )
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
                    payload = _serialise_subject_entry(subject_entry)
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
                    metadata = _serialise_schema_metadata(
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
                record["schema_metadata"] = _serialise_schema_metadata(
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

    bundle = {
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

    return jsonify(topic_bundle=bundle)


@kafka_producer.post("/api/app-properties")
def api_app_properties():
    file_storage = request.files.get("file")
    json_payload: Optional[Dict[str, Any]] = None
    avro_payload: Optional[Dict[str, Any]] = None
    source_format = "unknown"
    file_name = ""

    if file_storage:
        file_name = file_storage.filename or ""
        raw_bytes = file_storage.read()
        if not raw_bytes:
            return jsonify(error="App-properties file was empty."), 400

        mimetype = (file_storage.mimetype or "").lower()
        extension = file_name.lower().rsplit(".", 1)[-1] if "." in file_name else ""
        is_avro = mimetype in {"application/avro", "avro/binary"} or extension == "avro"

        if is_avro:
            try:
                json_payload, avro_payload = convert_app_properties_payload(
                    avro_bytes=raw_bytes
                )
            except ValueError as exc:
                return jsonify(error=str(exc)), 400
            source_format = "avro"
        else:
            try:
                text = raw_bytes.decode("utf-8")
            except UnicodeDecodeError as exc:
                return jsonify(error=f"App-properties file must be UTF-8: {exc}"), 400
            try:
                parsed = json.loads(text)
            except json.JSONDecodeError as exc:
                return jsonify(error=f"App-properties JSON is invalid: {exc}"), 400
            if not isinstance(parsed, dict):
                return (
                    jsonify(
                        error="App-properties JSON must contain an object of key/value pairs."
                    ),
                    400,
                )
            try:
                json_payload, avro_payload = convert_app_properties_payload(
                    json_source=parsed
                )
            except ValueError as exc:
                return jsonify(error=str(exc)), 400
            source_format = "json"
    else:
        try:
            payload = request.get_json(force=True, silent=False)
        except Exception:
            payload = None
        if not isinstance(payload, dict):
            return (
                jsonify(error="Provide a JSON body or file upload for app-properties."),
                400,
            )
        raw_json = payload.get("json")
        if not isinstance(raw_json, dict):
            return jsonify(error="JSON payload must include a 'json' object."), 400
        try:
            json_payload, avro_payload = convert_app_properties_payload(
                json_source=raw_json
            )
        except ValueError as exc:
            return jsonify(error=str(exc)), 400
        source_format = payload.get("format") or "json"

    response_body: Dict[str, Any] = {
        "json": json_payload or {},
        "avro": avro_payload or {},
        "source": {"format": source_format, "filename": file_name},
    }

    return jsonify(response_body)


@kafka_producer.post("/api/send")
def api_send():
    payload = request.get_json(force=True, silent=False)
    subject_value = payload.get("subject")
    subject_id_value = payload.get("subject_id")
    try:
        subject, subject_id = _resolve_subject_reference(
            subject_value, subject_id_value
        )
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    instance = payload.get("instance") or {}
    app_properties = payload.get("app_properties")
    kafka_payload = payload.get("kafka")
    schema_metadata_payload = payload.get("schema_metadata")
    session_value = payload.get("session")
    session_id = (
        session_value.strip()
        if isinstance(session_value, str) and session_value.strip()
        else None
    )
    topic_id_value = payload.get("topic_id")

    if app_properties is not None and not isinstance(app_properties, dict):
        return jsonify(error="app_properties must be a JSON object."), 400

    try:
        normalised_app_properties = _normalise_app_properties_payload(app_properties)
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    kafka_topic: Optional[str] = None
    kafka_partition: Optional[int] = None
    kafka_key: Optional[str] = None
    topic_id: Optional[int] = None

    if schema_metadata_payload is not None and not isinstance(
        schema_metadata_payload, dict
    ):
        return jsonify(error="schema_metadata must be a JSON object."), 400

    try:
        schema_metadata = _resolve_schema_metadata(
            schema_metadata_payload, subject_id=subject_id
        )
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    if kafka_payload is not None:
        if not isinstance(kafka_payload, dict):
            return jsonify(error="kafka must be a JSON object."), 400

        topic_value = kafka_payload.get("topic")
        topic_id_candidate = kafka_payload.get("topic_id") or topic_id_value
        try:
            resolved_topic, resolved_topic_id = _resolve_topic_reference(
                topic_value, topic_id_candidate
            )
        except ValueError as exc:
            return jsonify(error=str(exc)), 400
        if resolved_topic:
            kafka_topic = resolved_topic
        if resolved_topic_id is not None:
            topic_id = resolved_topic_id

        partition_value = kafka_payload.get("partition")
        if partition_value not in (None, ""):
            try:
                kafka_partition_candidate = int(partition_value)
            except (TypeError, ValueError):
                return (
                    jsonify(error="Kafka partition must be a non-negative integer."),
                    400,
                )
            if kafka_partition_candidate < 0:
                return (
                    jsonify(error="Kafka partition must be a non-negative integer."),
                    400,
                )
            kafka_partition = kafka_partition_candidate

        key_value = kafka_payload.get("key")
        if key_value is not None:
            if not isinstance(key_value, str):
                key_value = str(key_value)
            kafka_key_candidate = key_value.strip()
            if kafka_key_candidate:
                kafka_key = kafka_key_candidate
    elif topic_id_value not in (None, ""):
        try:
            resolved_topic, resolved_topic_id = _resolve_topic_reference(
                None, topic_id_value
            )
        except ValueError as exc:
            return jsonify(error=str(exc)), 400
        if resolved_topic:
            kafka_topic = resolved_topic
        if resolved_topic_id is not None:
            topic_id = resolved_topic_id

    version = payload.get("version")
    kind = (payload.get("kind") or "").strip()
    if not kind:
        return jsonify(error="Provide the schema kind from the tree pane."), 400
    kind_value = kind.lower()

    flattened_schema = payload.get("flattened_schema")
    if not isinstance(flattened_schema, dict):
        return jsonify(error="Provide the flattened schema from the tree pane."), 400

    dummy_envelope = payload.get("dummy_envelope")

    if not isinstance(instance, dict):
        return jsonify(error="Instance must be a JSON object."), 400

    producer_properties_payload = payload.get("producer_properties")
    if producer_properties_payload is not None and not isinstance(
        producer_properties_payload, Mapping
    ):
        return jsonify(error="producer_properties must be a JSON object."), 400

    try:
        merged_producer_properties = _merge_producer_properties(
            producer_properties_payload
        )
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    try:
        validated = workflow.prepare_instance(
            kind_value,
            flattened_schema,
            instance,
            dummy_envelope=dummy_envelope,
        )
    except FieldValidationError as exc:
        return jsonify(error=str(exc)), 400

    preview_validated = validated
    if kind_value == "avro":
        try:
            preview_validated = _normalize_avro_preview_types(
                flattened_schema,
                deepcopy(validated),
            )
        except Exception:  # pragma: no cover - defensive
            preview_validated = deepcopy(validated)
    safe_validated = json_safe_data(preview_validated)

    try:
        delivery = workflow.deliver(
            kind_value,
            flattened_schema,
            validated,
            dummy_envelope=dummy_envelope,
            app_properties=normalised_app_properties,
            transport_options={
                "session_id": session_id,
                "subject": subject,
                "subject_id": subject_id,
                "topic": kafka_topic,
                "topic_id": topic_id,
                "partition": kafka_partition,
                "key": kafka_key,
                "schema_metadata": schema_metadata,
                "producer_properties": merged_producer_properties,
            },
        )
    except SchemaProcessingError as exc:
        return jsonify(error=str(exc)), 400

    metadata = delivery.metadata if isinstance(delivery.metadata, dict) else {}
    ack_payload = metadata.get("ack")
    if ack_payload is not None:
        ack_payload = _normalise_json_field(ack_payload)
    transport_meta = metadata.get("transport")
    transport_payload = (
        _normalise_json_field(transport_meta) if transport_meta is not None else None
    )

    return jsonify(
        status=metadata.get("status", "queued"),
        ack=ack_payload,
        validated_instance=safe_validated,
        kind=kind_value,
        transport=transport_payload,
    )
