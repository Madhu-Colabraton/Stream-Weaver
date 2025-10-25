"""Stream-Weaver Schema-Studio (App A)."""

from __future__ import annotations

import base64
import json
import os
from collections import OrderedDict
from collections.abc import Mapping, Sequence
from datetime import date, datetime, time
from typing import Any, Dict, Optional
from urllib.parse import unquote, urlparse

from flask import Blueprint, jsonify, render_template, request
from server.schema_infer import infer_schema_from_payload
from server.schema_ref import flatten_refs_or_fail

from stream_weaver.core import (
    FetchError,
    FieldValidationError,
    MessagingDetection,
    SchemaProcessingError,
    SchemaSource,
    SchemaWorkflow,
    WorkflowLoadResult,
)
from stream_weaver.core.utils import enum_value

from .json_utils import json_safe_populated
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
        name = _schema_name_from_document(data) or _schema_name_from_filename(
            uploaded.filename
        )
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


def _json_safe_populated(value: Any) -> Any:
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw_bytes = value if isinstance(value, bytes) else bytes(value)
        encoded = base64.b64encode(raw_bytes).decode("ascii")
        return f"base64:{encoded}"

    if isinstance(value, (datetime, date, time)):
        return value.isoformat()

    if isinstance(value, Mapping):
        try:
            return type(value)(
                (key, _json_safe_populated(child)) for key, child in value.items()
            )
        except TypeError:
            return {key: _json_safe_populated(child) for key, child in value.items()}

    if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
        return [_json_safe_populated(child) for child in value]

    return value


def _serialize_detection(
    detection: MessagingDetection,
    *,
    include_hint: bool = False,
    metadata_override: Dict[str, Any] | None = None,
) -> Dict[str, Any]:
    payload: Dict[str, Any] = {
        "standard": enum_value(detection.standard),
        "content_type": enum_value(detection.content_type),
        "supported": detection.supported,
    }
    metadata = (
        metadata_override if metadata_override is not None else detection.metadata
    )
    if metadata:
        payload["metadata"] = _json_safe_populated(metadata)
    if include_hint:
        payload["hint"] = _detection_hint(detection)
    return payload


def _detection_hint(detection: MessagingDetection) -> str:
    standard_value = enum_value(detection.standard)
    content_type_value = enum_value(detection.content_type)
    friendly_names = {
        "protobuf": "Protocol Buffers",
        "thrift": "Apache Thrift",
        "kafka_connect": "Kafka Connect",
        "avro": "Avro",
        "json_schema": "JSON Schema",
    }
    label = friendly_names.get(standard_value, standard_value.replace("_", " ").title())
    if detection.supported:
        return f"Detected {label} content."
    if content_type_value == "schema+data":
        return (
            f"Detected {label} schema+data payload. Stream-Weaver does not currently "
            "auto-load this format, but a structured preview is available."
        )
    return (
        f"Detected {label} schema. Stream-Weaver does not currently auto-load this "
        "format, but detection metadata is provided for reference. This message "
        "only reflects the current viewer support—it does not indicate the schema "
        "is invalid."
    )


def _build_detection_response(
    detection: MessagingDetection,
    metadata: Dict[str, Any],
    raw_text: str | None,
) -> Dict[str, Any]:
    metadata_copy = dict(detection.metadata or {})
    schema_preview = metadata_copy.pop("schema", None)
    payload_preview = metadata_copy.pop("payload", None)

    response: Dict[str, Any] = {
        "detected": _serialize_detection(
            detection, include_hint=True, metadata_override=metadata_copy or None
        )
    }
    if metadata:
        response["metadata"] = metadata
    if schema_preview is not None:
        response["schema"] = _json_safe_populated(schema_preview)
    if payload_preview is not None:
        response["payload"] = _json_safe_populated(payload_preview)
    if raw_text:
        response["text"] = raw_text
    return response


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
    except FetchError as exc:
        return jsonify(error=str(exc)), 400

    metadata = dict(source.metadata or {})

    try:
        fetch_result = workflow.fetch_schema(source)
    except FetchError as exc:
        return jsonify(error=str(exc)), 400

    detection = fetch_result.messaging_detection

    if detection and not detection.supported:
        response_payload = _build_detection_response(
            detection, metadata, fetch_result.text
        )
        return jsonify(response_payload)

    container_preview = fetch_result.avro_container
    if container_preview is not None:
        try:
            flattened = flatten_refs_or_fail(
                OrderedDict(container_preview.schema), "avro"
            )
        except ValueError as exc:
            return jsonify(error=str(exc)), 400

        view_model = workflow.build_view_model("avro", flattened)
        if metadata:
            view_model.metadata.update(metadata)
        if container_preview.first_record is not None:
            view_model.populated = _json_safe_populated(container_preview.first_record)
        payload = view_model.as_dict()
        if detection:
            payload["detected"] = _serialize_detection(detection)
        return jsonify(payload)

    raw_text = fetch_result.text
    if raw_text is None:
        return jsonify(error="Schema payload could not be decoded."), 400

    inline_source = SchemaSource(inline=raw_text, metadata=metadata)

    try:
        result = workflow.load(inline_source)
        if _looks_like_raw_payload(result):
            inferred = _build_inferred_result(raw_text, metadata)
            if inferred is not None:
                payload = _json_safe_populated(inferred)
                if detection:
                    payload["detected"] = _serialize_detection(detection)
                return jsonify(payload)
        response_payload = _json_safe_populated(result.as_dict())
        if detection:
            response_payload["detected"] = _serialize_detection(detection)
        return jsonify(response_payload)
    except (SchemaProcessingError, ValueError) as exc:
        inferred = _build_inferred_result(raw_text, metadata)
        if inferred is None:
            return jsonify(error=str(exc)), 400
        return jsonify(_json_safe_populated(inferred))


def _build_inferred_result(raw_text: str, metadata: dict[str, Any]):
    name = None
    raw_name = metadata.get("name") if metadata else None
    if isinstance(raw_name, str):
        name = raw_name

    inferred = infer_schema_from_payload(raw_text, source_name=name)
    if not inferred:
        return None

    kind, flattened, record = inferred
    view_model = workflow.build_view_model(kind, flattened)
    if metadata:
        view_model.metadata.update(metadata)
    view_model.populated = json_safe_populated(record)
    return view_model.as_dict()


def _looks_like_raw_payload(result: WorkflowLoadResult) -> bool:
    dummy = getattr(result, "dummy_envelope", None)
    if isinstance(dummy, Mapping) and dummy.get("active"):
        return False
    flattened = (
        result.display_schema
        if getattr(result, "display_schema", None) is not None
        else result.flattened_schema
    )
    if result.kind == "json":
        return not _is_json_schema_like(flattened)
    if result.kind == "avro":
        return not _is_avro_schema_like(flattened)
    return False


def _is_json_schema_like(node: Any) -> bool:
    if not isinstance(node, Mapping):
        return False
    json_markers = {
        "$schema",
        "$id",
        "type",
        "properties",
        "items",
        "anyOf",
        "allOf",
        "oneOf",
        "not",
        "$ref",
        "definitions",
        "$defs",
    }
    return any(key in node for key in json_markers)


def _is_avro_schema_like(node: Any) -> bool:
    if isinstance(node, str):
        return True
    if isinstance(node, Mapping):
        candidate_keys = {"type", "fields", "symbols", "items", "values"}
        if any(key in node for key in candidate_keys):
            return True
        return False
    if isinstance(node, list):
        if not node:
            return False
        return all(_is_avro_schema_like(branch) for branch in node)
    return False


@schema_studio.post("/api/export")
def api_export():
    payload = request.get_json(force=True, silent=False)
    kind = payload.get("kind")
    schema = payload.get("flattened_schema") or {}
    dummy_envelope = payload.get("dummy_envelope")
    instance = payload.get("instance") or {}
    raw_instances = payload.get("instances")
    instances = None
    if isinstance(raw_instances, Sequence):
        instances = []
        for index, item in enumerate(raw_instances):
            if isinstance(item, Mapping):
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
