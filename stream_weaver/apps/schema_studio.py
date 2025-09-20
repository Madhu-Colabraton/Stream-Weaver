"""Stream-Weaver Schema-Studio (App A)."""
from __future__ import annotations

import json
import os
from collections.abc import Mapping
from typing import Any, Optional
from urllib.parse import unquote, urlparse

from flask import Blueprint, jsonify, render_template, request

from stream_weaver.core import (
    FetchError,
    FieldValidationError,
    SchemaProcessingError,
    SchemaSource,
    SchemaWorkflow,
)

from .utils import send_delivery

schema_studio = Blueprint("schema_studio", __name__)
workflow = SchemaWorkflow()


def _schema_name_from_mapping(document: Mapping[str, Any]) -> Optional[str]:
    for key in ("title", "name"):
        raw = document.get(key)
        if isinstance(raw, str):
            candidate = raw.strip()
            if candidate:
                return candidate

    metadata = document.get("metadata")
    if isinstance(metadata, Mapping):
        for key in ("title", "name"):
            raw = metadata.get(key)
            if isinstance(raw, str):
                candidate = raw.strip()
                if candidate:
                    return candidate

    return None


def _schema_name_from_document(document: Any) -> Optional[str]:
    mapping: Optional[Mapping[str, Any]] = None

    if isinstance(document, Mapping):
        mapping = document
    elif isinstance(document, bytes):
        try:
            document = document.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if isinstance(document, str):
        try:
            parsed = json.loads(document)
        except (json.JSONDecodeError, TypeError):
            return None
        if isinstance(parsed, Mapping):
            mapping = parsed

    if mapping is None:
        return None

    return _schema_name_from_mapping(mapping)


def _schema_name_from_filename(filename: Optional[str]) -> Optional[str]:
    if not filename:
        return None
    candidate = os.path.basename(str(filename).strip())
    return candidate or None


def _schema_name_from_url(url: str) -> Optional[str]:
    parsed = urlparse(url)
    candidate = parsed.path.rstrip("/")
    if candidate:
        candidate = os.path.basename(candidate)
    if not candidate:
        candidate = parsed.netloc or url
    candidate = unquote(candidate)
    candidate = candidate.strip()
    return candidate or None


def _schema_source_from_request() -> SchemaSource:
    if request.content_type and "multipart/form-data" in request.content_type:
        uploaded = request.files.get("file")
        if not uploaded or uploaded.filename == "":
            raise FetchError("No file provided.")
        data = uploaded.read()
        name = _schema_name_from_document(data) or _schema_name_from_filename(uploaded.filename)
        metadata = {"name": name} if name else {}
        return SchemaSource(file_bytes=data, metadata=metadata)

    payload = request.get_json(force=True, silent=True) or {}
    url = (payload.get("url") or "").strip()
    if not url:
        raise FetchError("Provide a file or a URL.")
    name = _schema_name_from_document(payload.get("document"))
    if not name:
        raw_name = payload.get("name")
        if isinstance(raw_name, str) and raw_name.strip():
            name = raw_name.strip()
    if not name and url:
        name = _schema_name_from_url(url)
    metadata = {"name": name} if name else {}
    return SchemaSource(url=url, metadata=metadata)

@schema_studio.get("/schema-studio/")
@schema_studio.get("/schema-studio")
def schema_studio_home():
    return render_template(
        "apps/schema_studio.html",
        app_title="Stream-Weaver Schema-Studio",
        primary_action_label="Export",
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
