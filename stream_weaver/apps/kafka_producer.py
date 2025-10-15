"""Stream-Weaver Kafka-Producer (App C)."""

from __future__ import annotations

import json
import logging
import time
from copy import deepcopy
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Set

from flask import Blueprint, jsonify, render_template, request, url_for
from server.validate_export import _normalize_avro_preview_types

from stream_weaver.core import FieldValidationError, SchemaProcessingError

from .json_utils import json_safe_data
from .registry import SESSION_STORE, SchemaRegistryError, SchemaRegistryNotFound
from .session_helpers import extract_session_id, resolve_session_from_query
from .topic_mapping import (
    build_topic_subject_mapping,
    get_subject_schema_metadata,
    get_subject_schema_version,
)
from .utils import convert_app_properties_payload
from .workflows import ProducerWorkflow

kafka_producer = Blueprint("kafka_producer", __name__, url_prefix="/kafka-producer")
workflow = ProducerWorkflow(session_store=SESSION_STORE)
logger = logging.getLogger(__name__)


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


def _normalise_topic_subject_records(
    entries: Sequence[Mapping[str, Any]] | None,
) -> List[Dict[str, Any]]:
    normalised: List[Dict[str, Any]] = []
    if not entries:
        return normalised
    for entry in entries:
        if not isinstance(entry, Mapping):
            continue
        subject = entry.get("subject")
        if not isinstance(subject, str):
            continue
        subject_key = subject.strip()
        if not subject_key:
            continue
        subject_type = str(entry.get("type") or "").strip()
        qualifier = str(entry.get("qualifier") or "").strip()
        strategy = str(entry.get("strategy") or "").strip()
        candidates_raw = entry.get("candidates") or []
        candidate_list: List[Dict[str, str]] = []
        if isinstance(candidates_raw, Iterable):
            for candidate in candidates_raw:
                topic_value = ""
                strategy_value = ""
                if isinstance(candidate, Mapping):
                    topic_value = str(candidate.get("topic") or "").strip()
                    strategy_value = str(candidate.get("strategy") or "").strip()
                else:
                    try:
                        topic_raw, strategy_raw = candidate  # type: ignore[misc]
                    except Exception:
                        continue
                    topic_value = str(topic_raw or "").strip()
                    strategy_value = str(strategy_raw or "").strip()
                if not topic_value:
                    continue
                candidate_list.append(
                    {
                        "topic": topic_value,
                        "strategy": strategy_value,
                    }
                )
        normalised.append(
            {
                "subject": subject_key,
                "type": subject_type,
                "qualifier": qualifier,
                "strategy": strategy,
                "candidates": candidate_list,
            }
        )
    return normalised


def _bundle_to_payload(bundle) -> Dict[str, Any]:
    topic_records: Dict[str, List[Dict[str, Any]]] = {}
    for topic, entries in bundle.topic_subjects.items():
        topic_records[topic] = _normalise_topic_subject_records(entries)

    topic_subject_names = {
        topic: [record["subject"] for record in records]
        for topic, records in topic_records.items()
    }

    topic_strategies: Dict[str, Dict[str, str]] = {}
    for topic, records in topic_records.items():
        strategies: Dict[str, str] = {}
        for record in records:
            subject = record.get("subject")
            strategy = record.get("strategy")
            if subject and strategy:
                strategies[subject] = strategy
        if strategies:
            topic_strategies[topic] = strategies

    subject_strategies: Dict[str, str] = {}
    for records in topic_records.values():
        for record in records:
            subject = record.get("subject")
            strategy = record.get("strategy")
            qualifier = str(record.get("qualifier") or "").strip().lower()
            if not subject or not strategy:
                continue
            if qualifier == "topic-found" and subject not in subject_strategies:
                subject_strategies[subject] = strategy
    for subject, entries in bundle.subject_candidates.items():
        if subject in subject_strategies:
            continue
        for _topic, strategy in entries:
            strategy_text = str(strategy or "").strip()
            if strategy_text:
                subject_strategies[subject] = strategy_text
                break

    subject_candidates: Dict[str, List[Dict[str, str]]] = {}
    for subject, entries in bundle.subject_candidates.items():
        formatted: List[Dict[str, str]] = []
        for topic, strategy in entries:
            topic_key = str(topic or "").strip()
            if not topic_key:
                continue
            formatted.append(
                {"topic": topic_key, "strategy": str(strategy or "").strip()}
            )
        if formatted:
            subject_candidates[subject] = formatted

    dropped_subjects = {subject: "dropped" for subject in bundle.dropped_subjects}

    payload: Dict[str, Any] = {
        "registry_identifier": bundle.registry_id,
        "generated_at": time.time(),
        "topics": list(bundle.topics),
        "mapped_topics": list(bundle.mapped_topics),
        "generic_topics": list(bundle.generic_topics),
        "subject_topics": dict(bundle.subject_topics),
        "topic_subjects": topic_records,
        "topic_subject_names": topic_subject_names,
        "topic_partitions": dict(bundle.topic_partitions),
        "topic_strategies": topic_strategies,
        "subject_strategies": subject_strategies,
        "subject_topic_candidates": subject_candidates,
        "key_subjects": list(bundle.key_subjects),
        "value_subjects": list(bundle.value_subjects),
        "generic_subjects": list(bundle.generic_subjects),
        "dropped_subjects": dropped_subjects,
        "schema_scaffold": json_safe_data(bundle.schema_scaffold),
    }

    return payload


def _build_topic_details(bundle, topic: str) -> Optional[Dict[str, Any]]:
    topic_key = (topic or "").strip()
    if not topic_key:
        return None

    records = _normalise_topic_subject_records(bundle.topic_subjects.get(topic_key, []))
    subjects = sorted(
        {record["subject"] for record in records if record.get("subject")}
    )
    key_subjects = [
        subject for subject in subjects if subject in set(bundle.key_subjects)
    ]
    strategies = {
        record["subject"]: record.get("strategy", "")
        for record in records
        if record.get("subject")
    }

    return {
        "topic": topic_key,
        "subjects": subjects,
        "key_subjects": key_subjects,
        "strategies": strategies,
        "partition_count": bundle.topic_partitions.get(topic_key),
        "is_generic": topic_key in set(bundle.generic_topics),
    }


@kafka_producer.get("/")
def index():
    seen: Set[str] = set()
    subjects: List[str] = []
    for _session_id, session in SESSION_STORE.items():
        try:
            entries = session.list_subjects()
        except SchemaRegistryError:
            continue
        except Exception:
            continue

        for entry in entries or []:
            if not isinstance(entry, str):
                continue
            candidate = entry.strip()
            if not candidate or candidate in seen:
                continue
            seen.add(candidate)
            subjects.append(candidate)

    subjects.sort()

    endpoints = {
        "load": url_for("kafka_registry_schema_viewer.api_load"),
        "export": url_for("kafka_registry_schema_viewer.api_export"),
        "session": url_for("kafka_registry_schema_viewer.create_session"),
        "subjects": url_for("kafka_registry_schema_viewer.list_subjects"),
        "topics": url_for("kafka_producer.list_topics"),
        "topic_details": url_for("kafka_producer.topic_details", topic="__TOPIC__"),
        "subject_schemas": url_for(
            "kafka_producer.subject_schema_metadata", subject="__SUBJECT__"
        ),
        "subject_schema_version": url_for(
            "kafka_producer.subject_schema_version",
            subject="__SUBJECT__",
            version="__VERSION__",
        ),
        "versions": url_for(
            "kafka_registry_schema_viewer.list_subject_versions",
            subject="__SUBJECT__",
        ),
        "send": url_for("kafka_producer.api_send"),
    }

    return render_template(
        "apps/kafka_producer.html",
        app_title="Stream-Weaver Kafka-Producer",
        subjects=subjects,
        endpoints=endpoints,
    )


@kafka_producer.get("/api/topics")
def list_topics():
    try:
        session_id, session = resolve_session_from_query(SESSION_STORE)
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    try:
        bundle = build_topic_subject_mapping(session)
    except SchemaRegistryError as exc:
        return jsonify(error=str(exc)), 502
    except Exception:
        logger.exception("Failed to resolve Kafka topics")
        return jsonify(error="Failed to resolve Kafka topics."), 502

    payload = _bundle_to_payload(bundle)
    payload["session"] = session_id

    return jsonify(payload)


@kafka_producer.get("/api/topics/<path:topic>")
def topic_details(topic: str):
    try:
        session_id, session = resolve_session_from_query(SESSION_STORE)
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    try:
        bundle = build_topic_subject_mapping(session)
    except SchemaRegistryError as exc:
        return jsonify(error=str(exc)), 502
    except Exception:
        logger.exception("Failed to resolve Kafka topics")
        return jsonify(error="Failed to resolve Kafka topics."), 502

    details = _build_topic_details(bundle, topic)
    if not details:
        return jsonify(error="Topic not found."), 404

    response_body = {
        "session": session_id,
        **details,
        "registry_identifier": bundle.registry_id,
    }

    return jsonify(response_body)


@kafka_producer.get("/api/subjects/<path:subject>/schemas")
def subject_schema_metadata(subject: str):
    try:
        session_id, session = resolve_session_from_query(SESSION_STORE)
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    try:
        metadata = get_subject_schema_metadata(session, subject)
    except SchemaRegistryNotFound as exc:
        return jsonify(error=str(exc)), 404
    except SchemaRegistryError as exc:
        return jsonify(error=str(exc)), 502
    except Exception:
        logger.exception("Failed to load schema metadata for subject %s", subject)
        return jsonify(error="Failed to load schema metadata."), 502

    response_body = {
        "session": session_id,
        "subject": metadata.get("subject", subject),
        "registry_identifier": metadata.get("registry_identifier"),
        "versions": metadata.get("versions", []),
        "version_details": metadata.get("version_details", []),
        "latest": metadata.get("latest", {}),
        "schema_scaffold": metadata.get("schema_scaffold", {}),
    }

    return jsonify(response_body)


@kafka_producer.get("/api/subjects/<path:subject>/schemas/<version>")
def subject_schema_version(subject: str, version: str):
    try:
        session_id, session = resolve_session_from_query(SESSION_STORE)
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    try:
        payload = get_subject_schema_version(session, subject, version)
    except SchemaRegistryNotFound as exc:
        return jsonify(error=str(exc)), 404
    except SchemaRegistryError as exc:
        return jsonify(error=str(exc)), 502
    except ValueError as exc:
        return jsonify(error=str(exc)), 400
    except Exception:
        logger.exception(
            "Failed to load schema version %s for subject %s", version, subject
        )
        return jsonify(error="Failed to load schema version."), 502

    response_body = {
        "session": session_id,
        "subject": payload.get("subject", subject),
        "version": payload.get("version", version),
        "registry_identifier": payload.get("registry_identifier"),
        **{
            key: value
            for key, value in payload.items()
            if key not in {"subject", "version", "registry_identifier"}
        },
    }

    return jsonify(response_body)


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


# TSM_OLD
@kafka_producer.post("/api/send")
def api_send():
    payload = request.get_json(force=True, silent=False)
    subject = (payload.get("subject") or "").strip()
    instance = payload.get("instance") or {}
    app_properties = payload.get("app_properties")
    kafka_payload = payload.get("kafka")
    schema_metadata_payload = payload.get("schema_metadata")

    if not subject:
        return jsonify(error="Provide a registry subject."), 400

    try:
        session_id = extract_session_id(payload)
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    if app_properties is not None and not isinstance(app_properties, dict):
        return jsonify(error="app_properties must be a JSON object."), 400

    try:
        normalised_app_properties = _normalise_app_properties_payload(app_properties)
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    kafka_topic: Optional[str] = None
    kafka_partition: Optional[int] = None
    kafka_key: Optional[str] = None

    if schema_metadata_payload is not None and not isinstance(
        schema_metadata_payload, dict
    ):
        return jsonify(error="schema_metadata must be a JSON object."), 400

    schema_metadata: Optional[Dict[str, Any]] = None
    if isinstance(schema_metadata_payload, dict):
        schema_metadata = dict(schema_metadata_payload)

    if kafka_payload is not None:
        if not isinstance(kafka_payload, dict):
            return jsonify(error="kafka must be a JSON object."), 400

        topic_value = kafka_payload.get("topic")
        if topic_value is not None:
            if not isinstance(topic_value, str):
                return jsonify(error="Kafka topic must be a string."), 400
            topic_value = topic_value.strip()
            if topic_value:
                kafka_topic = topic_value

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
                "topic": kafka_topic,
                "partition": kafka_partition,
                "key": kafka_key,
                "schema_metadata": schema_metadata,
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
