from __future__ import annotations

import logging
from typing import Any, Dict, List
from uuid import uuid4

from flask import Blueprint, jsonify, render_template, request, url_for

from stream_weaver.core import (
    FetchError,
    FieldValidationError,
    SchemaProcessingError,
    SchemaSource,
    SchemaWorkflow,
)
from stream_weaver.core.sw_server_core import (
    SchemasDictionary,
    SubjectsDictionary,
    SubjectsSchemasMap,
)

from .registry import (
    SchemaRegistryConfigError,
    SchemaRegistrySessionProtocol,
    build_registry_settings,
    create_schema_registry_session,
    parse_properties,
)
from .registry_serializers import (
    serialise_schema_metadata,
    serialise_schema_metadata_for_subject,
    serialise_subject_entries,
)
from .utils import send_delivery

kafka_registry_schema_viewer = Blueprint(
    "kafka_registry_schema_viewer", __name__, url_prefix="/kafka-registry-schema-viewer"
)
workflow = SchemaWorkflow()
logger = logging.getLogger(__name__)


def _schema_display_metadata(schema: SchemasDictionary) -> Dict[str, Any]:
    metadata = serialise_schema_metadata(schema)
    metadata.update(
        {
            "schema_name": schema.schema_name,
            "schema_type": schema.schema_type,
            "version": schema.version,
        }
    )
    return metadata


def _build_subject_option_payload() -> List[Dict[str, Any]]:
    return serialise_subject_entries()


def _get_subject_schema_list(subject_id: int):
    subject_entry = SubjectsDictionary.get_subject(subject_id)
    schemas = serialise_schema_metadata_for_subject(subject_id)
    return subject_entry, schemas


@kafka_registry_schema_viewer.get("/")
def index():
    schema_endpoint = url_for(
        "kafka_registry_schema_viewer.fetch_schema_by_id", schema_id=0
    )
    if schema_endpoint.endswith("/0"):
        schema_endpoint = schema_endpoint[:-2]

    subject_schemas_endpoint = url_for(
        "kafka_registry_schema_viewer.list_subject_schemas", subject_id=0
    ).replace("/0", "/__SUBJECT_ID__")

    subjects = _build_subject_option_payload()

    return render_template(
        "apps/kafka_registry_schema_viewer.html",
        app_title="Stream-Weaver Kafka-Schema-Registry-Viewer",
        subjects=subjects,
        schema_endpoint=schema_endpoint,
        subject_schemas_endpoint=subject_schemas_endpoint,
    )


@kafka_registry_schema_viewer.post("/api/session")
def create_session():
    payload = request.get_json(silent=True) or {}
    properties_value = payload.get("properties")

    settings = None
    client_properties = None

    if properties_value not in (None, ""):
        if not isinstance(properties_value, str):
            return jsonify(error="Session properties must be provided as text."), 400
        properties_text = properties_value.strip()
        if not properties_text:
            return jsonify(error="Session properties must not be empty."), 400
        try:
            client_properties = parse_properties(properties_text)
            settings = build_registry_settings(client_properties)
        except SchemaRegistryConfigError as exc:
            return jsonify(error=str(exc)), 400

    session: SchemaRegistrySessionProtocol = create_schema_registry_session(
        settings, client_properties=client_properties
    )

    session_id = uuid4().hex
    settings_meta = settings.describe() if settings is not None else {}
    session_payload: Dict[str, Any] = {
        "id": session_id,
        "url": settings_meta.get("url") or getattr(session, "base_url", ""),
        "client_id": settings_meta.get("client_id")
        or getattr(session, "client_id", None),
        "credentials_source": settings_meta.get("credentials_source", "CACHE"),
        "has_auth": bool(settings_meta.get("has_auth")),
        "mode": "cache",
    }

    subjects_payload = _build_subject_option_payload()

    response_payload = {
        "session": session_payload,
        "subjects": subjects_payload,
    }

    return jsonify(response_payload)


@kafka_registry_schema_viewer.get("/api/subjects")
def list_subjects():
    return jsonify(subjects=_build_subject_option_payload())


@kafka_registry_schema_viewer.get("/api/subjects/<int:subject_id>/schemas")
def list_subject_schemas(subject_id: int):
    try:
        subject_entry, schemas = _get_subject_schema_list(subject_id)
    except KeyError:
        return jsonify(error="Unknown subject."), 404
    return jsonify(
        subject_id=subject_entry.id,
        subject_name=subject_entry.subject_name,
        schemas=schemas,
    )


@kafka_registry_schema_viewer.get("/api/subjects/<int:subject_id>/versions")
def list_subject_versions(subject_id: int):
    try:
        subject_entry, schemas = _get_subject_schema_list(subject_id)
    except KeyError:
        return jsonify(error="Unknown subject."), 404

    return jsonify(
        subject=subject_entry.subject_name,
        subject_id=subject_entry.id,
        versions=[],
        version_details=[],
        schemas=schemas,
    )


@kafka_registry_schema_viewer.get("/api/schemas/<int:schema_id>")
def fetch_schema_by_id(schema_id: int):
    try:
        schema = SchemasDictionary.get_schema_metadata(schema_id)
    except KeyError:
        return jsonify(error="Schema id was not found."), 404

    schema_text = SchemasDictionary.get_schema(schema_id)
    subjects = SubjectsSchemasMap.get_subjects_for_schema(schema_id)
    subject_records = [
        {"subject_id": subject.id, "subject_name": subject.subject_name}
        for subject in subjects
    ]
    metadata = _schema_display_metadata(schema)
    if subject_records:
        metadata.setdefault("subject_id", subject_records[0]["subject_id"])
        metadata.setdefault("subject_name", subject_records[0]["subject_name"])

    return jsonify(
        schema_id=schema.schema_id,
        schema=schema_text,
        metadata=metadata,
        subjects=subject_records,
    )


@kafka_registry_schema_viewer.post("/api/load")
def api_load():
    payload = request.get_json(force=True, silent=False)

    schema_id_value = payload.get("schema_id")
    subject_id_value = payload.get("subject_id")

    if schema_id_value is None:
        return jsonify(error="Provide a schema id to load."), 400

    try:
        schema_id = int(schema_id_value)
    except (TypeError, ValueError):
        return jsonify(error="Invalid schema id."), 400

    try:
        schema = SchemasDictionary.get_schema_metadata(schema_id)
    except KeyError:
        return jsonify(error="Schema id was not found."), 404

    schema_text = SchemasDictionary.get_schema(schema_id)
    metadata: Dict[str, Any] = _schema_display_metadata(schema)

    resolved_subject_name: str | None = None
    if subject_id_value is not None:
        try:
            subject_id = int(subject_id_value)
        except (TypeError, ValueError):
            return jsonify(error="Invalid subject id."), 400
        try:
            subject_entry = SubjectsDictionary.get_subject(subject_id)
        except KeyError:
            return jsonify(error="Unknown subject."), 404
        metadata["subject_id"] = subject_entry.id
        resolved_subject_name = subject_entry.subject_name
    else:
        subjects = SubjectsSchemasMap.get_subjects_for_schema(schema_id)
        if subjects:
            first_subject = subjects[0]
            metadata["subject_id"] = first_subject.id
            resolved_subject_name = first_subject.subject_name

    subject_name_override = payload.get("subject_name")
    if isinstance(subject_name_override, str) and subject_name_override.strip():
        resolved_subject_name = subject_name_override.strip()

    if resolved_subject_name:
        metadata["subject_name"] = resolved_subject_name
        metadata["subject"] = resolved_subject_name

    session_id = payload.get("session")
    if isinstance(session_id, str) and session_id.strip():
        metadata["session"] = session_id.strip()

    try:
        result = workflow.load(SchemaSource(inline=schema_text, metadata=metadata))
        data = result.as_dict()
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
