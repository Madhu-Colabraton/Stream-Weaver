"""Stream-Weaver Kafka-Consumer (App D)."""
from __future__ import annotations

from flask import Blueprint, jsonify, render_template, request

from stream_weaver.core import FetchError, FieldValidationError, SchemaProcessingError

from .registry import REGISTRY_SCHEMAS
from .workflows import ConsumerWorkflow

kafka_consumer = Blueprint("kafka_consumer", __name__, url_prefix="/kafka-consumer")
workflow = ConsumerWorkflow()


@kafka_consumer.get("/")
def index():
    subjects = sorted(REGISTRY_SCHEMAS.keys())
    return render_template(
        "apps/kafka_consumer.html",
        app_title="Stream-Weaver Kafka-Consumer",
        subjects=subjects,
    )


@kafka_consumer.post("/api/consume")
def api_consume():
    payload = request.get_json(force=True, silent=False)
    subject = (payload.get("subject") or "").strip()
    record = payload.get("instance") or {}

    if not subject:
        return jsonify(error="Provide a registry subject."), 400

    try:
        result = workflow.consume(subject, record)
    except (FetchError, SchemaProcessingError) as exc:
        return jsonify(error=str(exc)), 400
    except FieldValidationError as exc:
        return jsonify(error=str(exc)), 400

    return jsonify(result)
