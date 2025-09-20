"""Stream-Weaver Kafka-Producer (App C)."""
from __future__ import annotations

import json
from typing import Any, Dict, List, Set

from flask import Blueprint, jsonify, render_template, request, url_for

from stream_weaver.core import (
    FetchError,
    FieldValidationError,
    SchemaProcessingError,
    SchemaSource,
)

from .registry import SESSION_STORE, SchemaRegistryError
from .workflows import ProducerWorkflow

kafka_producer = Blueprint("kafka_producer", __name__, url_prefix="/kafka-producer")
workflow = ProducerWorkflow(session_store=SESSION_STORE)


def _extract_session(payload: Dict[str, Any]) -> str:
    session_id = (payload.get("session") or request.args.get("session") or "").strip()
    if not session_id:
        raise ValueError("Provide a Schema Registry session identifier using 'session'.")
    return session_id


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


@kafka_producer.post("/api/send")
def api_send():
    payload = request.get_json(force=True, silent=False)
    subject = (payload.get("subject") or "").strip()
    instance = payload.get("instance") or {}
    app_properties = payload.get("app_properties")

    if not subject:
        return jsonify(error="Provide a registry subject."), 400

    try:
        session_id = _extract_session(payload)
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    if app_properties is not None and not isinstance(app_properties, dict):
        return jsonify(error="app_properties must be a JSON object."), 400

    version = payload.get("version")
    metadata: Dict[str, Any] = {"subject": subject, "session": session_id}
    if version is not None:
        metadata["version"] = version

    try:
        load_result = workflow.load(SchemaSource(metadata=metadata))
        validated = workflow.prepare_instance(load_result.kind, load_result.flattened_schema, instance)
        delivery = workflow.deliver(
            load_result.kind,
            load_result.flattened_schema,
            validated,
            app_properties=app_properties,
        )
    except (FetchError, SchemaProcessingError) as exc:
        return jsonify(error=str(exc)), 400
    except FieldValidationError as exc:
        return jsonify(error=str(exc)), 400

    ack = (delivery.metadata or {}).get("ack") if isinstance(delivery.metadata, dict) else None
    payload_json = json.loads(delivery.payload.decode("utf-8")) if delivery.payload else {}

    return jsonify(
        status=payload_json.get("status", "queued"),
        ack=ack or payload_json.get("ack"),
        validated_instance=validated,
        kind=load_result.kind,
    )
