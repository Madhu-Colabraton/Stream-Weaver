"""Stream-Weaver Kafka-Consumer (App D)."""
from __future__ import annotations

from typing import Any, Dict, List, Set

from flask import Blueprint, jsonify, render_template, request, url_for
from werkzeug.routing import BuildError

from stream_weaver.core import FetchError, FieldValidationError, SchemaProcessingError

from .registry import SESSION_STORE, SchemaRegistryError
from .topics import collect_subject_topics
from .workflows import ConsumerWorkflow

kafka_consumer = Blueprint("kafka_consumer", __name__, url_prefix="/kafka-consumer")
workflow = ConsumerWorkflow(session_store=SESSION_STORE)


def _extract_session(payload: Dict[str, Any]) -> str:
    session_id = (payload.get("session") or request.args.get("session") or "").strip()
    if not session_id:
        raise ValueError("Provide a Schema Registry session identifier using 'session'.")
    return session_id


def _resolve_session_from_query() -> tuple[str, Any]:
    session_id = (request.args.get("session") or "").strip()
    if not session_id:
        raise ValueError("Provide a Schema Registry session identifier using 'session'.")
    try:
        session = SESSION_STORE.get(session_id)
    except KeyError as exc:
        raise ValueError("Unknown Schema Registry session identifier.") from exc
    return session_id, session


@kafka_consumer.get("/")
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

    def safe_url(endpoint: str, **values: object) -> str:
        try:
            return url_for(endpoint, **values)
        except BuildError:
            return ""

    endpoints = {
        "load": safe_url("kafka_registry_schema_viewer.api_load"),
        "export": safe_url("kafka_registry_schema_viewer.api_export"),
        "session": safe_url("kafka_registry_schema_viewer.create_session"),
        "subjects": safe_url("kafka_registry_schema_viewer.list_subjects"),
        "topics": safe_url("kafka_consumer.list_topics"),
        "versions": safe_url(
            "kafka_registry_schema_viewer.list_subject_versions",
            subject="__SUBJECT__",
        ),
        "send": safe_url("kafka_producer.api_send"),
        "subscribe": safe_url("kafka_consumer.api_subscribe"),
        "unsubscribe": safe_url("kafka_consumer.api_unsubscribe"),
        "next": safe_url("kafka_consumer.api_next"),
    }

    return render_template(
        "apps/kafka_consumer.html",
        app_title="Stream-Weaver Kafka-Consumer",
        subjects=subjects,
        endpoints=endpoints,
    )


@kafka_consumer.get("/api/topics")
def list_topics():
    try:
        session_id, session = _resolve_session_from_query()
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    raw_subjects = request.args.getlist("subject")
    requested_subjects: List[str] = []
    for entry in raw_subjects:
        candidate = (entry or "").strip()
        if candidate:
            requested_subjects.append(candidate)

    try:
        topics, subject_topics, topic_partitions = collect_subject_topics(
            session, subjects=requested_subjects if requested_subjects else None
        )
    except SchemaRegistryError as exc:
        return jsonify(error=str(exc)), 502

    return jsonify(
        session=session_id,
        topics=topics,
        subject_topics=subject_topics,
        topic_partitions=topic_partitions,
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
