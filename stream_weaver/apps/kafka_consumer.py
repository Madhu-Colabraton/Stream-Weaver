"""Stream-Weaver Kafka-Consumer (App D)."""
from __future__ import annotations

import threading
from contextlib import suppress
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Sequence, Set

from flask import Blueprint, jsonify, render_template, request, url_for
from werkzeug.routing import BuildError

from stream_weaver.core import (
    FetchError,
    FieldValidationError,
    SchemaProcessingError,
    SchemaSource,
)

try:  # pragma: no cover - optional dependency
    from confluent_kafka import (
        Consumer as ConfluentConsumer,
        OFFSET_BEGINNING,
        OFFSET_END,
        TopicPartition,
    )
except ImportError:  # pragma: no cover - optional dependency
    ConfluentConsumer = None  # type: ignore[assignment]

    class TopicPartition:  # type: ignore[override]
        """Lightweight substitute for :class:`confluent_kafka.TopicPartition`."""

        def __init__(self, topic: str, partition: int, offset: int | None = None) -> None:
            self.topic = topic
            self.partition = partition
            self.offset = offset if offset is not None else -1

        def __repr__(self) -> str:  # pragma: no cover - debugging helper
            return (
                f"TopicPartition(topic={self.topic!r}, partition={self.partition}, "
                f"offset={self.offset})"
            )

    OFFSET_BEGINNING = -2  # type: ignore[assignment]
    OFFSET_END = -1  # type: ignore[assignment]


class _InMemoryKafkaConsumer:
    """Fallback consumer used when a Kafka backend is not available."""

    def __init__(self, config: Dict[str, Any]) -> None:
        self.config = dict(config)
        self._assignment: List[TopicPartition] = []
        self._positions: Dict[tuple[str, int], int] = {}

    def assign(self, partitions: Iterable[TopicPartition]) -> None:
        self._assignment = [TopicPartition(tp.topic, tp.partition, getattr(tp, "offset", -1)) for tp in partitions]

    def seek(self, topic_partition: TopicPartition) -> None:
        key = (topic_partition.topic, topic_partition.partition)
        self._positions[key] = getattr(topic_partition, "offset", -1)

    def committed(
        self, partitions: Iterable[TopicPartition], timeout: float | None = None
    ) -> List[TopicPartition]:
        results: List[TopicPartition] = []
        for entry in partitions:
            key = (entry.topic, entry.partition)
            offset = self._positions.get(key, -1)
            results.append(TopicPartition(entry.topic, entry.partition, offset))
        return results

    def close(self) -> None:  # pragma: no cover - compatibility shim
        return None

from .registry import SESSION_STORE, SchemaRegistryError
from .topics import collect_subject_topics
from .transports import KAFKA_TRANSPORT, TRANSPORT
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
    offset_mode: str = "latest"
    consumer: Any | None = None
    resume_offsets: Dict[int, Any] = field(default_factory=dict)


class SubscriptionStore:
    """Thread-safe in-memory subscription registry."""

    def __init__(self) -> None:
        self._items: Dict[str, SubscriptionState] = {}
        self._lock = threading.RLock()

    def set(self, session_id: str, subscription: SubscriptionState) -> None:
        previous: SubscriptionState | None = None
        with self._lock:
            previous = self._items.get(session_id)
            self._items[session_id] = subscription
        if previous is not None:
            _close_subscription_consumer(previous, replacement=subscription)

    def get(self, session_id: str) -> Optional[SubscriptionState]:
        with self._lock:
            return self._items.get(session_id)

    def remove(self, session_id: str) -> Optional[SubscriptionState]:
        with self._lock:
            removed = self._items.pop(session_id, None)
        if removed is not None:
            _close_subscription_consumer(removed)
        return removed

    def clear(self) -> None:
        with self._lock:
            items = list(self._items.values())
            self._items.clear()
        for subscription in items:
            _close_subscription_consumer(subscription)


SUBSCRIPTIONS = SubscriptionStore()


def _close_subscription_consumer(
    subscription: SubscriptionState, *, replacement: SubscriptionState | None = None
) -> None:
    """Close the consumer associated with a subscription if present."""

    consumer = getattr(subscription, "consumer", None)
    if consumer is None:
        return
    if replacement is not None and getattr(replacement, "consumer", None) is consumer:
        return

    close_fn = getattr(consumer, "close", None)
    if callable(close_fn):
        with suppress(Exception):  # pragma: no cover - defensive cleanup
            close_fn()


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


def _normalise_offset_mode(value: Any) -> str:
    """Return a validated Kafka offset mode identifier."""

    if value in (None, ""):
        return "latest"

    text = str(value).strip().lower()
    if not text:
        return "latest"

    aliases = {
        "beginning": "beginning",
        "earliest": "beginning",
        "from_beginning": "beginning",
        "from-beginning": "beginning",
        "latest": "latest",
        "end": "latest",
        "resume": "resume",
        "last_committed": "resume",
        "last-committed": "resume",
    }

    normalised = aliases.get(text)
    if normalised is None:
        raise ValueError(
            "Kafka offset mode must be one of: beginning, latest, resume."
        )
    return normalised


def _build_consumer_config(
    session: Any,
    session_id: str,
    *,
    offset_mode: str,
) -> Dict[str, Any]:
    """Build Kafka consumer configuration for the provided session."""

    client_properties = getattr(session, "client_properties", None)
    transport = KAFKA_TRANSPORT
    builder = getattr(transport, "_build_producer_config", None)
    base_config = builder(client_properties) if callable(builder) else None
    if not base_config and ConfluentConsumer is not None:
        raise ValueError(
            "Kafka client configuration for this session is incomplete."
        )

    config: Dict[str, Any] = dict(base_config or {})

    client_id = config.get("client.id")
    if not client_id:
        session_client_id = getattr(session, "client_id", None)
        if isinstance(session_client_id, str) and session_client_id.strip():
            config["client.id"] = session_client_id.strip()

    group_id = config.get("group.id")
    if not group_id:
        properties = client_properties or {}
        candidate = properties.get("group.id") if isinstance(properties, dict) else None
        if isinstance(candidate, str) and candidate.strip():
            group_id = candidate.strip()
        else:
            session_client_id = getattr(session, "client_id", None)
            if isinstance(session_client_id, str) and session_client_id.strip():
                group_id = f"{session_client_id.strip()}-consumer"
            else:
                group_id = f"stream-weaver-{session_id}"
    config["group.id"] = str(group_id)

    config["enable.auto.commit"] = False
    config["enable.auto.offset.store"] = False

    if offset_mode == "beginning":
        config["auto.offset.reset"] = "earliest"
    elif offset_mode == "latest":
        config["auto.offset.reset"] = "latest"
    else:  # resume
        config.setdefault("auto.offset.reset", "latest")

    return config


def _create_consumer_instance(config: Dict[str, Any]) -> Any:
    """Instantiate a Kafka consumer for the provided configuration."""

    if ConfluentConsumer is None:
        return _InMemoryKafkaConsumer(config)

    bootstrap = str(config.get("bootstrap.servers", "")).strip()
    if not bootstrap:
        raise RuntimeError(
            "Kafka consumer configuration requires 'bootstrap.servers'."
        )

    try:
        return ConfluentConsumer(dict(config))
    except Exception as exc:  # pragma: no cover - backend error guard
        raise RuntimeError(f"Failed to initialise Kafka consumer: {exc}") from exc


def _resolve_requested_partitions(
    topic: str,
    partition: Optional[int],
    topic_partitions: Dict[str, int],
) -> List[int]:
    """Determine which partitions should be assigned for the subscription."""

    if partition is not None:
        return [partition]

    count = topic_partitions.get(topic)
    if isinstance(count, int) and count > 0:
        return list(range(count))

    return [0]


def _initialise_consumer_assignment(
    consumer: Any,
    topic: str,
    partitions: Iterable[int],
    *,
    offset_mode: str,
) -> Dict[int, Any]:
    """Assign partitions to the consumer and seek to the requested offsets."""

    partition_list = [int(p) for p in partitions]
    assignment = [TopicPartition(topic, partition) for partition in partition_list]

    try:
        consumer.assign(assignment)
    except Exception as exc:  # pragma: no cover - backend error guard
        raise RuntimeError(f"Kafka consumer assignment failed: {exc}") from exc

    initial_offsets: Dict[int, Any] = {}

    try:
        if offset_mode == "beginning":
            if OFFSET_BEGINNING is None:
                raise RuntimeError("Kafka consumer backend does not support beginning offset seek.")
            for partition in partition_list:
                consumer.seek(TopicPartition(topic, partition, OFFSET_BEGINNING))
                initial_offsets[partition] = "beginning"
        elif offset_mode == "latest":
            for partition in partition_list:
                consumer.seek(TopicPartition(topic, partition, OFFSET_END))
                initial_offsets[partition] = "latest"
        else:  # resume
            committed: Sequence[Any] = []
            committed_fn = getattr(consumer, "committed", None)
            if callable(committed_fn):
                try:
                    committed = committed_fn(assignment, timeout=1.0)
                except TypeError:
                    committed = committed_fn(assignment)
            for entry in committed or []:
                partition = getattr(entry, "partition", None)
                offset = getattr(entry, "offset", None)
                if isinstance(partition, int) and isinstance(offset, int) and offset >= 0:
                    consumer.seek(TopicPartition(topic, partition, offset))
                    initial_offsets[partition] = offset
            for partition in partition_list:
                initial_offsets.setdefault(partition, None)
    except Exception as exc:  # pragma: no cover - backend error guard
        raise RuntimeError(f"Kafka consumer seek failed: {exc}") from exc

    return initial_offsets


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

    try:
        offset_mode = _normalise_offset_mode(payload.get("offset_mode"))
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
        topics, subject_topics, topic_partitions = collect_subject_topics(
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

    if (
        partition_value is not None
        and isinstance(topic_partitions.get(topic), int)
        and topic_partitions[topic] >= 0
        and partition_value >= topic_partitions[topic]
    ):
        return jsonify(error="Requested partition is not available for this topic."), 400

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
    enriched_metadata.setdefault("offset_mode", offset_mode)

    try:
        consumer_config = _build_consumer_config(
            session, session_id, offset_mode=offset_mode
        )
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    try:
        consumer = _create_consumer_instance(consumer_config)
    except RuntimeError as exc:
        return jsonify(error=str(exc)), 502

    partitions = _resolve_requested_partitions(topic, partition_value, topic_partitions)

    try:
        resume_offsets = _initialise_consumer_assignment(
            consumer, topic, partitions, offset_mode=offset_mode
        )
    except RuntimeError as exc:
        close_fn = getattr(consumer, "close", None)
        if callable(close_fn):
            with suppress(Exception):  # pragma: no cover - defensive cleanup
                close_fn()
        return jsonify(error=str(exc)), 502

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
        offset_mode=offset_mode,
        consumer=consumer,
        resume_offsets=resume_offsets,
    )

    SUBSCRIPTIONS.set(session_id, subscription)

    return jsonify(
        status="subscribed",
        session=session_id,
        topic=topic,
        subject=resolved_subject,
        partition=partition_value,
        key=key_text,
        offset_mode=offset_mode,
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
