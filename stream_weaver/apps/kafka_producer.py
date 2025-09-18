"""Stream-Weaver Kafka-Producer (App C)."""
from __future__ import annotations

import json

from flask import Blueprint, jsonify, render_template, request

from stream_weaver.core import (
    FetchError,
    FieldValidationError,
    SchemaProcessingError,
    SchemaSource,
)

from .registry import REGISTRY_SCHEMAS
from .workflows import ProducerWorkflow

kafka_producer = Blueprint("kafka_producer", __name__, url_prefix="/kafka-producer")
workflow = ProducerWorkflow()


@kafka_producer.get("/")
def index():
    subjects = sorted(REGISTRY_SCHEMAS.keys())
    return render_template(
        "apps/kafka_producer.html",
        app_title="Stream-Weaver Kafka-Producer",
        subjects=subjects,
    )


@kafka_producer.post("/api/send")
def api_send():
    payload = request.get_json(force=True, silent=False)
    subject = (payload.get("subject") or "").strip()
    instance = payload.get("instance") or {}

    if not subject:
        return jsonify(error="Provide a registry subject."), 400

    try:
        load_result = workflow.load(SchemaSource(metadata={"subject": subject}))
        validated = workflow.prepare_instance(load_result.kind, load_result.flattened_schema, instance)
        delivery = workflow.deliver(load_result.kind, load_result.flattened_schema, validated)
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
