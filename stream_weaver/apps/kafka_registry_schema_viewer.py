"""Stream-Weaver Kafka-Schema-Registry-Viewer (App B).

This module now reads cached schema registry information from the shared
dictionary caches maintained by :mod:`stream_weaver.core.sw_server_core`.
"""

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
    serialise_subject_entry,
)
from .topic_bundle import build_topic_bundle_payload
from .utils import send_delivery

kafka_registry_schema_viewer = Blueprint(
    "kafka_registry_schema_viewer", __name__, url_prefix="/kafka-registry-schema-viewer"
)
workflow = SchemaWorkflow()
logger = logging.getLogger(__name__)


@kafka_registry_schema_viewer.get("/")
def index():
    schema_endpoint = url_for(
        "kafka_registry_schema_viewer.fetch_schema_by_id", schema_id=0
    )
    if schema_endpoint.endswith("/0"):
        schema_endpoint = schema_endpoint[:-2]
    subject_versions_endpoint = url_for(
        "kafka_registry_schema_viewer.list_subject_versions", subject_id=0
    )
    subject_versions_endpoint = subject_versions_endpoint.replace(
        "/0/versions", "/__SUBJECT_ID__/versions"
    )
    subject_catalog = [
        serialise_subject_entry(subject) for subject in SubjectsDictionary.get_all()
    ]
    return render_template(
        "apps/kafka_registry_schema_viewer.html",
        app_title="Stream-Weaver Kafka-Schema-Registry-Viewer",
        subjects=subject_catalog,
        schema_endpoint=schema_endpoint,
        subject_versions_endpoint=subject_versions_endpoint,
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

    subject_catalog = [
        serialise_subject_entry(subject) for subject in SubjectsDictionary.get_all()
    ]
    subjects = [entry["name"] for entry in subject_catalog]
    topic_bundle = build_topic_bundle_payload()

    response_payload = {
        "session": session_payload,
        "subjects": subjects,
        "subjects_catalog": subject_catalog,
        "topic_bundle": topic_bundle,
    }

    return jsonify(response_payload)


@kafka_registry_schema_viewer.get("/api/subjects")
def list_subjects():
    subjects = SubjectsDictionary.get_all()
    catalog = [serialise_subject_entry(subject) for subject in subjects]
    return jsonify(subjects=[entry["name"] for entry in catalog], catalog=catalog)


@kafka_registry_schema_viewer.get("/api/subjects/<int:subject_id>/versions")
def list_subject_versions(subject_id: int):
    try:
        subject_entry = SubjectsDictionary.get_subject(subject_id)
    except KeyError:
        return jsonify(error="Unknown subject."), 404

    schemas = SubjectsSchemasMap.get_schemas_metadata_for_subject(subject_id)
    version_details = [
        {
            **serialise_schema_metadata(schema, subject_id=subject_entry.id),
            "subject": subject_entry.subject_name,
        }
        for schema in schemas
    ]
    versions = [detail["version"] for detail in version_details]
    return jsonify(
        subject=subject_entry.subject_name,
        subject_id=subject_entry.id,
        versions=versions,
        version_details=version_details,
    )


@kafka_registry_schema_viewer.get(
    "/api/subjects/<int:subject_id>/versions/<int:version>"
)
def fetch_subject_version(subject_id: int, version: int):
    try:
        subject_entry = SubjectsDictionary.get_subject(subject_id)
    except KeyError:
        return jsonify(error="Unknown subject."), 404

    try:
        schema = SubjectsSchemasMap.get_schema_metadata_for_subject_version(
            subject_id, version
        )
    except KeyError:
        return jsonify(error="Schema version not found."), 404

    payload = serialise_schema_metadata(schema, subject_id=subject_entry.id)
    payload["subject"] = subject_entry.subject_name
    return jsonify(payload)


@kafka_registry_schema_viewer.get("/api/schemas/<int:schema_id>")
def fetch_schema_by_id(schema_id: int):
    try:
        schema = SchemasDictionary.get_schema_metadata(schema_id)
    except KeyError:
        return jsonify(error="Schema id was not found."), 404

    schema_text = SchemasDictionary.get_schema(schema_id)
    subjects = SubjectsSchemasMap.get_subjects_for_schema(schema_id)
    serialised_subjects = [serialise_subject_entry(subject) for subject in subjects]
    primary_subject = serialised_subjects[0] if serialised_subjects else None
    return jsonify(
        schema_id=schema.schema_id,
        schema=schema_text,
        metadata=serialise_schema_metadata(schema),
        subjects=serialised_subjects,
        subject_id=(primary_subject["id"] if primary_subject else None),
        subject=(primary_subject["name"] if primary_subject else None),
    )


@kafka_registry_schema_viewer.post("/api/load")
def api_load():
    payload = request.get_json(force=True, silent=False)
    raw_subject = payload.get("subject")
    subject = raw_subject.strip() if isinstance(raw_subject, str) else ""
    version = payload.get("version")
    schema_id_value = payload.get("schema_id")
    subject_id_value = payload.get("subject_id")

    metadata: Dict[str, Any] = {}
    schema_text: str | None = None

    if schema_id_value is not None:
        try:
            schema_id = int(schema_id_value)
        except (TypeError, ValueError):
            return jsonify(error="Invalid schema id."), 400

        try:
            schema = SchemasDictionary.get_schema_metadata(schema_id)
        except KeyError:
            return jsonify(error="Schema id was not found."), 404

        schema_text = SchemasDictionary.get_schema(schema_id)
        subjects = SubjectsSchemasMap.get_subjects_for_schema(schema_id)
        metadata.update(
            {
                "schema_id": schema.schema_id,
                "version": schema.version,
                "schema_type": schema.schema_type,
                "schema_name": schema.schema_name,
                "name": schema.schema_name,
            }
        )
        if subjects:
            metadata["subject"] = subjects[0].subject_name
            metadata["subject_id"] = subjects[0].id
            metadata["subjects"] = [
                subject_entry.subject_name for subject_entry in subjects
            ]

    elif subject or subject_id_value is not None:
        subject_entry = None
        resolved_subject_id: int | None = None
        if subject_id_value is not None:
            try:
                resolved_subject_id = int(subject_id_value)
            except (TypeError, ValueError):
                return jsonify(error="Invalid subject id."), 400
            try:
                subject_entry = SubjectsDictionary.get_subject(resolved_subject_id)
            except KeyError:
                return jsonify(error="Unknown subject."), 404
        else:
            candidate = subject.strip() if isinstance(subject, str) else ""
            if not candidate:
                return jsonify(error="Unknown subject."), 404
            try:
                resolved_subject_id = int(candidate)
            except (TypeError, ValueError):
                resolved_subject_id = None
            if resolved_subject_id is not None:
                try:
                    subject_entry = SubjectsDictionary.get_subject(resolved_subject_id)
                except KeyError:
                    subject_entry = None
                    resolved_subject_id = None
            if subject_entry is None:
                try:
                    resolved_subject_id = SubjectsDictionary.get_subject_id(candidate)
                    subject_entry = SubjectsDictionary.get_subject(resolved_subject_id)
                except KeyError:
                    return jsonify(error="Unknown subject."), 404

        if subject_entry is None or resolved_subject_id is None:
            return jsonify(error="Unknown subject."), 404

        subject_id = resolved_subject_id
        subject_name = subject_entry.subject_name

        if version is None:
            try:
                schema = SubjectsSchemasMap.get_latest_schema_metadata_for_subject(
                    subject_id
                )
            except KeyError:
                return jsonify(error="No schema metadata available for subject."), 404
        else:
            try:
                version_number = int(version)
            except (TypeError, ValueError):
                return jsonify(error="Invalid version."), 400
            try:
                schema = SubjectsSchemasMap.get_schema_metadata_for_subject_version(
                    subject_id, version_number
                )
            except KeyError:
                return jsonify(error="Schema version not found."), 404

        schema_text = SchemasDictionary.get_schema(schema.schema_id)
        metadata.update(
            {
                "subject": subject_name,
                "subject_id": subject_id,
                "schema_id": schema.schema_id,
                "version": schema.version,
                "schema_type": schema.schema_type,
                "schema_name": schema.schema_name,
                "name": schema.schema_name,
            }
        )
    else:
        return jsonify(error="Provide either a schema id or subject."), 400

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
