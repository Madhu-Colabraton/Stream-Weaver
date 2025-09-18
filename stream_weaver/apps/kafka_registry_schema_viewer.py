"""Stream-Weaver Kafka-Registry-Schema-Viewer (App B)."""
from __future__ import annotations

from flask import Blueprint, jsonify, render_template, request

from stream_weaver.core import (
    FetchError,
    FieldValidationError,
    SchemaProcessingError,
    SchemaSource,
)

from .registry import REGISTRY_SCHEMAS
from .utils import send_delivery
from .workflows import RegistryWorkflow

kafka_registry_schema_viewer = Blueprint(
    "kafka_registry_schema_viewer", __name__, url_prefix="/kafka-registry-schema-viewer"
)
workflow = RegistryWorkflow()


@kafka_registry_schema_viewer.get("/")
def index():
    subjects = sorted(REGISTRY_SCHEMAS.keys())
    return render_template(
        "apps/kafka_registry_schema_viewer.html",
        app_title="Stream-Weaver Kafka-Registry-Schema-Viewer",
        subjects=subjects,
    )


@kafka_registry_schema_viewer.get("/api/subjects")
def list_subjects():
    return jsonify(subjects=sorted(REGISTRY_SCHEMAS.keys()))


@kafka_registry_schema_viewer.post("/api/load")
def api_load():
    payload = request.get_json(force=True, silent=False)
    subject = (payload.get("subject") or "").strip()
    if not subject:
        return jsonify(error="Provide a registry subject."), 400

    try:
        result = workflow.load(SchemaSource(metadata={"subject": subject}))
        return jsonify(result.as_dict())
    except (FetchError, SchemaProcessingError) as exc:
        return jsonify(error=str(exc)), 400


@kafka_registry_schema_viewer.post("/api/export")
def api_export():
    payload = request.get_json(force=True, silent=False)
    kind = payload.get("kind")
    schema = payload.get("flattened_schema") or {}
    instance = payload.get("instance") or {}

    if kind not in {"json", "avro"}:
        return jsonify(error="Invalid 'kind'. Must be 'json' or 'avro'."), 400

    try:
        export_result = workflow.export(kind, schema, instance)
    except FieldValidationError as exc:
        return jsonify(error=str(exc)), 400

    return send_delivery(export_result.delivery)
