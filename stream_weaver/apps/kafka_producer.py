"""Stream-Weaver Kafka-Producer (App C).

The producer shares the :mod:`tmpSchemas` cache directory managed by
``SESSION_STORE`` with the consumer and viewer modules so resolved schemas are
reused when the applications run concurrently.
"""

from __future__ import annotations

import json
import logging
from copy import deepcopy
from dataclasses import asdict
from datetime import datetime, timezone
from typing import Any, Dict, Mapping, Optional, Sequence

from flask import Blueprint, jsonify, render_template, request, url_for
from server.validate_export import _normalize_avro_preview_types

from stream_weaver.core import FetchError, FieldValidationError, SchemaProcessingError

from .json_utils import json_safe_data
from .registry import (
    SESSION_STORE,
    SchemaRegistryConfigError,
    SchemaRegistryError,
    parse_properties,
)
from .session_helpers import extract_session_id
from .session_store import create_session_store_binder
from .topic_mapping import build_topic_subject_mapping
from .transports import KafkaTransport
from .utils import convert_app_properties_payload
from .workflows import ProducerWorkflow

kafka_producer = Blueprint("kafka_producer", __name__, url_prefix="/kafka-producer")
workflow = ProducerWorkflow(session_store=SESSION_STORE)
logger = logging.getLogger(__name__)

bind_session_store = create_session_store_binder(globals())


def load_client_properties_payload() -> str:
    file_storage = request.files.get("file")
    if file_storage:
        raw_bytes = file_storage.read()
        if not raw_bytes:
            raise SchemaRegistryConfigError(
                "Uploaded client properties file was empty."
            )
        try:
            return raw_bytes.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise SchemaRegistryConfigError(
                "Client properties file must be UTF-8 encoded."
            ) from exc

    json_payload = request.get_json(silent=True) or {}
    properties_text = json_payload.get("properties")
    if isinstance(properties_text, str) and properties_text.strip():
        return properties_text

    raise SchemaRegistryConfigError(
        "Upload a client properties file using 'file' or provide a 'properties' string."
    )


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


@kafka_producer.post("/api/topics")
def list_topics_catalogue():
    try:
        raw_properties = load_client_properties_payload()
        properties = parse_properties(raw_properties)
    except SchemaRegistryConfigError as exc:
        return jsonify(error=str(exc)), 400

    transport = KafkaTransport()
    try:
        partition_map = transport.fetch_topic_partitions(
            None, client_properties=properties
        )
    except FetchError as exc:
        return jsonify(error=str(exc)), 502
    except Exception as exc:  # pragma: no cover - defensive
        logger.debug("Kafka topics lookup failed", exc_info=exc)
        return jsonify(error="Failed to fetch Kafka topics."), 502

    topics = sorted(partition_map)
    payload = {
        "topics": topics,
        "topic_partitions": partition_map,
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }

    return jsonify(payload)


@kafka_producer.post("/api/topic-bundle")
def api_topic_bundle():
    try:
        payload = request.get_json(force=True, silent=False)
    except Exception:
        payload = None

    try:
        session_id = extract_session_id(
            payload if isinstance(payload, Mapping) else None
        )
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    try:
        session = SESSION_STORE.get(session_id)
    except KeyError:
        return jsonify(error="Unknown Schema Registry session identifier."), 404

    try:
        mapping_bundle = build_topic_subject_mapping(session)
    except Exception as exc:  # pragma: no cover - defensive guard
        logger.warning("Failed to build topic-subject bundle: %s", exc)
        return jsonify(error="Failed to build topic-subject mapping."), 502

    try:
        topic_bundle_payload = asdict(mapping_bundle)
    except Exception as exc:  # pragma: no cover - defensive guard
        logger.warning("Unable to serialise topic bundle: %s", exc)
        return jsonify(error="Failed to serialise topic-subject mapping."), 500

    registry_identifier = topic_bundle_payload.pop("registry_id", None)
    if registry_identifier is not None:
        topic_bundle_payload["registry_identifier"] = registry_identifier

    topic_bundle_payload.setdefault(
        "generated_at", datetime.now(timezone.utc).isoformat()
    )

    return jsonify(topic_bundle=topic_bundle_payload)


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
