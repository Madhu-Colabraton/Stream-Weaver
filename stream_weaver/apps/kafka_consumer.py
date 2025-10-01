"""Stream-Weaver Kafka-Consumer (App D)."""
from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set

from flask import Blueprint, jsonify, render_template, request, url_for
from werkzeug.routing import BuildError

from stream_weaver.core import (
    FetchError,
    FieldValidationError,
    SchemaProcessingError,
    SchemaSource,
)

from .registry import SESSION_STORE, SchemaRegistryError
from .topics import collect_subject_topics
from .transports import TRANSPORT
from .workflows import ConsumerWorkflow

kafka_consumer = Blueprint("kafka_consumer", __name__, url_prefix="/kafka-consumer")
workflow = ConsumerWorkflow(session_store=SESSION_STORE)


@dataclass
class SubscriptionState:
    """Tracks the active topic subscription for a registry session."""

    session_id: str
    topic: str
    subject: str
    partition: Optional[int] = None
    key: Optional[str] = None
    version: Optional[str | int] = None
    kind: Optional[str] = None
    fields: Any = field(default_factory=list)
    flattened_schema: Dict[str, Any] = field(default_factory=dict)
    ast: Any | None = None
    metadata: Dict[str, Any] = field(default_factory=dict)
    last_message_id: int = 0


class SubscriptionStore:
    """Thread-safe in-memory subscription registry."""

    def __init__(self) -> None:
        self._items: Dict[str, SubscriptionState] = {}
        self._lock = threading.RLock()

    def set(self, session_id: str, subscription: SubscriptionState) -> None:
        with self._lock:
            self._items[session_id] = subscription

    def get(self, session_id: str) -> Optional[SubscriptionState]:
        with self._lock:
            return self._items.get(session_id)

    def remove(self, session_id: str) -> Optional[SubscriptionState]:
        with self._lock:
            return self._items.pop(session_id, None)

    def clear(self) -> None:
        with self._lock:
            self._items.clear()


SUBSCRIPTIONS = SubscriptionStore()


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


def _coerce_partition(value: Any) -> Optional[int]:
    if value in (None, ""):
        return None
    try:
        partition = int(value)
    except (TypeError, ValueError) as exc:  # pragma: no cover - validated upstream
        raise ValueError("Kafka partition must be a non-negative integer.") from exc
    if partition < 0:
        raise ValueError("Kafka partition must be a non-negative integer.")
    return partition


def _select_subject_for_topic(mapping: Dict[str, str], topic: str) -> Optional[str]:
    topic_key = topic.strip()
    if not topic_key:
        return None

    candidates = [subject for subject, mapped in mapping.items() if mapped == topic_key]
    if not candidates:
        return None

    def _subject_priority(subject: str) -> tuple[int, str]:
        lowered = subject.lower()
        if lowered.endswith("-value"):
            return (0, subject)
        if lowered.endswith("-key"):
            return (1, subject)
        return (2, subject)

    return sorted(candidates, key=_subject_priority)[0]


def _build_schema_payload(subscription: SubscriptionState) -> Dict[str, Any]:
    return {
        "kind": subscription.kind,
        "fields": subscription.fields,
        "flattened_schema": subscription.flattened_schema,
        "ast": subscription.ast,
        "metadata": subscription.metadata,
    }


def _matches_subscription(subscription: SubscriptionState, payload: Dict[str, Any]) -> bool:
    if not isinstance(payload, dict):
        return False

    transport_info = payload.get("transport")
    transport_map = transport_info if isinstance(transport_info, dict) else {}

    topic_candidate = (transport_map.get("topic") or payload.get("topic") or "").strip()
    if topic_candidate and topic_candidate != subscription.topic:
        return False

    if subscription.partition is not None:
        partition_candidate = transport_map.get("partition") or payload.get("partition")
        try:
            partition_value = _coerce_partition(partition_candidate)
        except ValueError:
            partition_value = None
        if partition_value is not None and partition_value != subscription.partition:
            return False

    session_candidate = (transport_map.get("session") or payload.get("session") or "").strip()
    if session_candidate and session_candidate != subscription.session_id:
        return False

    subject_candidate = (transport_map.get("subject") or payload.get("subject") or "").strip()
    if subject_candidate and subject_candidate != subscription.subject:
        return False

    return True


def _find_next_message(subscription: SubscriptionState) -> Optional[Dict[str, Any]]:
    last_seen = subscription.last_message_id

    for entry in TRANSPORT.messages:
        if not isinstance(entry, dict):
            continue
        message_id = entry.get("id")
        if not isinstance(message_id, int):
            continue
        if message_id <= last_seen:
            continue
        payload = entry.get("payload")
        if not isinstance(payload, dict):
            continue
        if not _matches_subscription(subscription, payload):
            continue
        subscription.last_message_id = message_id
        return {"id": message_id, "payload": payload}

    return None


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


@kafka_consumer.post("/api/subscribe")
def api_subscribe():
    payload = request.get_json(force=True, silent=False)

    try:
        session_id = _extract_session(payload)
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    topic = (payload.get("topic") or "").strip()
    if not topic:
        return jsonify(error="Provide a Kafka topic to subscribe to."), 400

    try:
        partition_value = _coerce_partition(payload.get("partition"))
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    key_value = payload.get("key")
    if key_value is not None and not isinstance(key_value, str):
        key_value = str(key_value)
    key_text = key_value.strip() if isinstance(key_value, str) else None
    key_text = key_text or None

    try:
        session = SESSION_STORE.get(session_id)
    except KeyError:
        return jsonify(error="Unknown Schema Registry session identifier."), 400

    requested_subject = (payload.get("subject") or "").strip() or None
    version = payload.get("version")

    try:
        topics, subject_topics, _partitions = collect_subject_topics(
            session, subjects=[requested_subject] if requested_subject else None
        )
    except SchemaRegistryError as exc:
        return jsonify(error=str(exc)), 502

    inferred_subject = _select_subject_for_topic(subject_topics, topic)

    if requested_subject:
        mapped_topic = subject_topics.get(requested_subject)
        if not mapped_topic:
            return jsonify(error="Requested subject is not available for this session."), 404
        if mapped_topic != topic:
            return jsonify(
                error="Requested subject does not resolve to the provided topic.",
            ), 400
        resolved_subject = requested_subject
    else:
        resolved_subject = inferred_subject

    if not resolved_subject:
        return jsonify(
            error="Unable to resolve the Schema Registry subject for the selected topic.",
        ), 404

    metadata: Dict[str, Any] = {"subject": resolved_subject, "session": session_id}
    if version not in (None, ""):
        metadata["version"] = version

    try:
        load_result = workflow.load(SchemaSource(metadata=metadata))
    except (FetchError, SchemaProcessingError) as exc:
        return jsonify(error=str(exc)), 400

    enriched_metadata = dict(load_result.metadata or {})
    enriched_metadata.setdefault("subject", resolved_subject)
    enriched_metadata.setdefault("session", session_id)
    if version not in (None, ""):
        enriched_metadata.setdefault("version", version)
    enriched_metadata.setdefault("topic", topic)
    if partition_value is not None:
        enriched_metadata.setdefault("partition", partition_value)

    subscription = SubscriptionState(
        session_id=session_id,
        topic=topic,
        subject=resolved_subject,
        partition=partition_value,
        key=key_text,
        version=version if version not in (None, "") else None,
        kind=load_result.kind,
        fields=load_result.fields,
        flattened_schema=load_result.flattened_schema,
        ast=load_result.ast,
        metadata=enriched_metadata,
    )

    SUBSCRIPTIONS.set(session_id, subscription)

    return jsonify(
        status="subscribed",
        session=session_id,
        topic=topic,
        subject=resolved_subject,
        partition=partition_value,
        key=key_text,
        schema=_build_schema_payload(subscription),
    )


@kafka_consumer.post("/api/unsubscribe")
def api_unsubscribe():
    payload = request.get_json(force=True, silent=False)
    try:
        session_id = _extract_session(payload)
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    removed = SUBSCRIPTIONS.remove(session_id)
    response: Dict[str, Any] = {
        "status": "unsubscribed",
        "session": session_id,
    }
    if removed is not None:
        response.update({
            "topic": removed.topic,
            "subject": removed.subject,
        })
    return jsonify(response)


@kafka_consumer.post("/api/next")
def api_next():
    payload = request.get_json(force=True, silent=False)
    try:
        session_id = _extract_session(payload)
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    subscription = SUBSCRIPTIONS.get(session_id)
    if subscription is None:
        return jsonify(error="No active subscription for this session."), 404

    requested_topic = (payload.get("topic") or "").strip()
    if requested_topic and requested_topic != subscription.topic:
        return jsonify(error="Session is subscribed to a different topic."), 409

    message_entry = _find_next_message(subscription)
    if message_entry is None:
        return jsonify(
            status="empty",
            session=session_id,
            topic=subscription.topic,
            subject=subscription.subject,
        )

    payload_body = message_entry.get("payload", {})
    transport_info = (
        payload_body.get("transport")
        if isinstance(payload_body.get("transport"), dict)
        else None
    )
    headers_info = (
        payload_body.get("headers")
        if isinstance(payload_body.get("headers"), dict)
        else None
    )

    response_metadata = dict(subscription.metadata)
    if transport_info:
        response_metadata = {**response_metadata, **transport_info}

    instance_payload = payload_body.get("instance")
    if not isinstance(instance_payload, dict):
        instance_payload = None

    return jsonify(
        status="ok",
        session=session_id,
        topic=subscription.topic,
        subject=subscription.subject,
        partition=subscription.partition,
        key=subscription.key,
        schema=_build_schema_payload(subscription),
        metadata=response_metadata,
        message_id=message_entry.get("id"),
        payload=payload_body,
        headers=headers_info,
        transport=transport_info,
        validated_instance=instance_payload,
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
