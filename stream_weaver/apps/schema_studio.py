"""Stream-Weaver Schema-Studio (App A)."""
from __future__ import annotations

from flask import Blueprint, jsonify, render_template, request

from stream_weaver.core import FetchError, FieldValidationError, SchemaProcessingError, SchemaSource, SchemaWorkflow

from .utils import send_delivery

schema_studio = Blueprint("schema_studio", __name__)
workflow = SchemaWorkflow()


def _schema_source_from_request() -> SchemaSource:
    if request.content_type and "multipart/form-data" in request.content_type:
        uploaded = request.files.get("file")
        if not uploaded or uploaded.filename == "":
            raise FetchError("No file provided.")
        data = uploaded.read()
        return SchemaSource(file_bytes=data)

    payload = request.get_json(force=True, silent=True) or {}
    url = (payload.get("url") or "").strip()
    if not url:
        raise FetchError("Provide a file or a URL.")
    return SchemaSource(url=url)

@schema_studio.get("/schema-studio/")
@schema_studio.get("/schema-studio")
def schema_studio_home():
    return render_template(
        "apps/schema_studio.html",
        app_title="Stream-Weaver Schema-Studio",
    )


@schema_studio.post("/api/load")
def api_load():
    try:
        source = _schema_source_from_request()
        result = workflow.load(source)
        return jsonify(result.as_dict())
    except (FetchError, SchemaProcessingError) as exc:
        return jsonify(error=str(exc)), 400


@schema_studio.post("/api/export")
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
