"""Stream-Weaver Kafka-Consumer (App D)."""
from __future__ import annotations

from typing import Any, Dict

from flask import Blueprint, jsonify, render_template, request

from stream_weaver.core import FetchError, FieldValidationError, SchemaProcessingError

from .registry import SESSION_STORE
from .workflows import ConsumerWorkflow

kafka_consumer = Blueprint("kafka_consumer", __name__, url_prefix="/kafka-consumer")
workflow = ConsumerWorkflow(session_store=SESSION_STORE)


def _extract_session(payload: Dict[str, Any]) -> str:
    session_id = (payload.get("session") or request.args.get("session") or "").strip()
    if not session_id:
        raise ValueError("Provide a Schema Registry session identifier using 'session'.")
    return session_id


@kafka_consumer.get("/")
def index():
    return render_template(
        "apps/kafka_consumer.html",
        app_title="Stream-Weaver Kafka-Consumer",
        subjects=[],
    )


@kafka_consumer.post("/api/consume")
def api_consume():
    payload = request.get_json(force=True, silent=False)
    subject = (payload.get("subject") or "").strip()
    record = payload.get("instance") or {}

    if not subject:
        return jsonify(error="Provide a registry subject."), 400

    try:
        session_id = _extract_session(payload)
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    version = payload.get("version")

    try:
        result = workflow.consume(
            subject,
            record,
            session=session_id,
            version=version,
        )
    except (FetchError, SchemaProcessingError) as exc:
        return jsonify(error=str(exc)), 400
    except FieldValidationError as exc:
        return jsonify(error=str(exc)), 400

    return jsonify(result)
