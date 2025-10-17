"""Stream-Weaver Kafka-Schema-Registry-Viewer (App B).

This module uses the shared :mod:`tmpSchemas` cache maintained by
``SESSION_STORE`` alongside the producer and consumer apps so they remain in
sync when running together.
"""

from __future__ import annotations

import logging
from dataclasses import asdict
from datetime import datetime, timezone
from typing import Any, Dict, Sequence, Tuple

from flask import Blueprint, jsonify, render_template, request

from stream_weaver.core import (
    FetchError,
    FieldValidationError,
    SchemaProcessingError,
    SchemaSource,
)

from .registry import (
    SESSION_STORE,
    SchemaRegistryAuthError,
    SchemaRegistryConfigError,
    SchemaRegistryError,
    SchemaRegistryNotFound,
    build_registry_settings,
    create_schema_registry_session,
    extract_schema_display_name,
    parse_properties,
)
from .session_store import create_session_store_binder
from .topic_mapping import build_topic_subject_mapping
from .transports import KafkaTransport
from .utils import send_delivery
from .workflows import RegistryWorkflow

kafka_registry_schema_viewer = Blueprint(
    "kafka_registry_schema_viewer", __name__, url_prefix="/kafka-registry-schema-viewer"
)
workflow = RegistryWorkflow(session_store=SESSION_STORE)
logger = logging.getLogger(__name__)


bind_session_store = create_session_store_binder(globals())


def _resolve_session_from_request(
    payload: Dict[str, Any] | None = None,
) -> Tuple[str, SchemaRegistrySessionProtocol]:
    session_id = (request.args.get("session") or "").strip()
    if not session_id and payload:
        maybe = payload.get("session")
        if isinstance(maybe, str):
            session_id = maybe.strip()

    if not session_id:
        raise ValueError(
            "Provide a Schema Registry session identifier using 'session'."
        )

    try:
        session = SESSION_STORE.get(session_id)
    except KeyError as exc:
        raise ValueError("Unknown Schema Registry session identifier.") from exc

    return session_id, session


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


@kafka_registry_schema_viewer.get("/")
def index():
    return render_template(
        "apps/kafka_registry_schema_viewer.html",
        app_title="Stream-Weaver Kafka-Schema-Registry-Viewer",
        subjects=[],
    )


@kafka_registry_schema_viewer.post("/api/session")
def create_session():
    try:
        raw_properties = load_client_properties_payload()
        properties = parse_properties(raw_properties)
        settings = build_registry_settings(properties)
    except SchemaRegistryConfigError as exc:
        return jsonify(error=str(exc)), 400

    try:
        session = create_schema_registry_session(
            settings,
            client_properties=properties,
            session_store=SESSION_STORE,
        )
    except SchemaRegistryError as exc:
        message = str(exc)
        status_code = 502
        if "confluent" in message.lower():
            status_code = 503
            message = (
                "Stream-Weaver requires the 'confluent-kafka' package to connect to "
                "the Schema Registry. Install 'confluent-kafka>=2.3.0' and try "
                "again."
            )
        return jsonify(error=message), status_code
    try:
        subjects = session.list_subjects()
    except SchemaRegistryAuthError as exc:
        session.close()
        return jsonify(error=str(exc)), 401
    except SchemaRegistryError as exc:
        session.close()
        return jsonify(error=str(exc)), 502

    topic_bundle_payload: Dict[str, Any] | None = None
    try:
        mapping_bundle = build_topic_subject_mapping(session)
    except Exception as exc:  # pragma: no cover - defensive guard
        logger.warning("Failed to build topic-subject bundle: %s", exc)
    else:
        if mapping_bundle is not None:
            try:
                topic_bundle_payload = asdict(mapping_bundle)
                registry_identifier = topic_bundle_payload.pop("registry_id", None)
                if registry_identifier is not None:
                    topic_bundle_payload["registry_identifier"] = registry_identifier
                topic_bundle_payload.setdefault(
                    "generated_at",
                    datetime.now(timezone.utc).isoformat(),
                )
            except Exception as asdict_exc:  # pragma: no cover - defensive
                logger.warning("Unable to serialise topic bundle: %s", asdict_exc)

    session_id = SESSION_STORE.create(session)
    return (
        jsonify(
            session={"id": session_id, **settings.describe()},
            subjects=subjects,
            topic_bundle=topic_bundle_payload,
        ),
        201,
    )


@kafka_registry_schema_viewer.post("/api/topics")
def list_topics_catalogue():
    try:
        raw_properties = _load_properties_payload()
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


@kafka_registry_schema_viewer.get("/api/subjects")
def list_subjects():
    try:
        session_id, session = _resolve_session_from_request()
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    try:
        subjects = session.list_subjects()
    except SchemaRegistryError as exc:
        return jsonify(error=str(exc)), 502

    return jsonify(session=session_id, subjects=subjects)


@kafka_registry_schema_viewer.get("/api/subjects/<path:subject>/versions")
def list_subject_versions(subject: str):
    try:
        session_id, session = _resolve_session_from_request()
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    try:
        versions = session.list_versions(subject)
    except SchemaRegistryNotFound as exc:
        return jsonify(error=str(exc)), 404
    except SchemaRegistryError as exc:
        return jsonify(error=str(exc)), 502

    fallback_versions: Sequence[int] = []
    try:
        fallback_versions = session.list_versions_via_schema(subject)
    except AttributeError:
        fallback_versions = []
    except SchemaRegistryError:
        fallback_versions = []
    except SchemaRegistryNotFound:
        fallback_versions = []

    combined_versions = list(versions) + list(fallback_versions)

    normalized_versions = []
    seen = set()
    for value in combined_versions:
        try:
            number = int(value)
        except (TypeError, ValueError):
            continue
        if number not in seen:
            seen.add(number)
            normalized_versions.append(number)
    normalized_versions.sort()

    version_details = []
    for version_number in normalized_versions:
        entry: Dict[str, Any] = {"version": version_number}
        try:
            payload = session.get_schema(subject, version=version_number)
        except SchemaRegistryNotFound:
            version_details.append(entry)
            continue
        except SchemaRegistryError as exc:
            logger.warning(
                "Failed to fetch schema metadata for subject %s version %s: %s",
                subject,
                version_number,
                exc,
            )
            version_details.append(entry)
            continue

        schema_name = extract_schema_display_name(
            payload.get("schema"), payload.get("schemaType")
        )
        if schema_name:
            entry["schema_name"] = schema_name

        schema_id = payload.get("id")
        if schema_id is not None:
            entry["schema_id"] = schema_id

        schema_type = payload.get("schemaType")
        if schema_type:
            entry["schema_type"] = schema_type

        if payload.get("references"):
            entry["references"] = payload.get("references")

        entry["subject"] = payload.get("subject", subject)
        version_details.append(entry)

    return jsonify(
        session=session_id,
        subject=subject,
        versions=normalized_versions,
        version_details=version_details,
    )


@kafka_registry_schema_viewer.get("/api/subjects/<path:subject>/versions/<version>")
def fetch_subject_version(subject: str, version: str):
    try:
        session_id, session = _resolve_session_from_request()
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    try:
        payload = session.get_schema(subject, version=version)
    except SchemaRegistryNotFound as exc:
        return jsonify(error=str(exc)), 404
    except SchemaRegistryAuthError as exc:
        return jsonify(error=str(exc)), 401
    except SchemaRegistryError as exc:
        return jsonify(error=str(exc)), 502

    return jsonify(session=session_id, **payload)


@kafka_registry_schema_viewer.post("/api/load")
def api_load():
    payload = request.get_json(force=True, silent=False)
    subject = (payload.get("subject") or "").strip()
    if not subject:
        return jsonify(error="Provide a registry subject."), 400

    version = payload.get("version")
    try:
        session_id, _session = _resolve_session_from_request(payload)
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    metadata: Dict[str, Any] = {"subject": subject, "session": session_id}
    if version is not None:
        metadata["version"] = version

    try:
        result = workflow.load(SchemaSource(metadata=metadata))
        data = result.as_dict()
        data.setdefault("metadata", {}).setdefault("session", session_id)
        return jsonify(data)
    except (FetchError, SchemaProcessingError) as exc:
        return jsonify(error=str(exc)), 400


@kafka_registry_schema_viewer.post("/api/export")
def api_export():
    payload = request.get_json(force=True, silent=False)
    kind = payload.get("kind")
    schema = payload.get("flattened_schema") or {}
    dummy_envelope = payload.get("dummy_envelope")
    instance = payload.get("instance") or {}
    raw_instances = payload.get("instances")
    instances = None
    if isinstance(raw_instances, list):
        instances = []
        for index, item in enumerate(raw_instances):
            if isinstance(item, dict):
                instances.append(dict(item))
            else:
                return (
                    jsonify(error=f"Invalid instance payload at index {index}."),
                    400,
                )
        if not instances:
            instances = None
    elif raw_instances is not None:
        return jsonify(error="'instances' must be an array of objects."), 400

    if kind not in {"json", "avro"}:
        return jsonify(error="Invalid 'kind'. Must be 'json' or 'avro'."), 400

    try:
        export_result = workflow.export(
            kind,
            schema,
            instance,
            dummy_envelope=dummy_envelope,
            instances=instances,
            bulk_count=payload.get("bulk_count"),
        )
    except FieldValidationError as exc:
        return jsonify(error=str(exc)), 400

    return send_delivery(export_result.delivery)
