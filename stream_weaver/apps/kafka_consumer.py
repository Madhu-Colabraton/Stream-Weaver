"""Stream-Weaver Kafka-Consumer (App D).

The consumer relies on the backend caches prepared during
``initialize_backend`` so schema payloads stay coherent with the viewer and
producer modules in concurrent workflows.
"""

from __future__ import annotations

import atexit
import base64
import json
import struct
import threading
import time
from collections import deque
from contextlib import suppress
from copy import deepcopy
from dataclasses import dataclass, field
from io import BytesIO
from typing import (
    TYPE_CHECKING,
    Any,
    Deque,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Sequence,
    Set,
    Tuple,
)

from fastavro import parse_schema, schemaless_reader
from fastavro.read import SchemaResolutionError
from fastavro.schema import SchemaParseException
from flask import Blueprint, current_app, jsonify, render_template, request, url_for
from server.validate_export import _normalize_avro_nulls, _normalize_avro_preview_types
from werkzeug.routing import BuildError

from stream_weaver.core import (
    FetchError,
    FieldValidationError,
    SchemaProcessingError,
    SchemaSource,
)
from stream_weaver.core.sw_server_core import (
    SchemasDictionary,
    SubjectsDictionary,
    SubjectsSchemasMap,
    TopicsDictionary,
    get_kafka_client_properties,
)

from .json_utils import json_safe_data
from .registry import extract_schema_display_name
from .transports import KAFKA_TRANSPORT, TRANSPORT
from .workflows import ConsumerWorkflow

try:  # pragma: no cover - optional dependency
    from confluent_kafka import (
        OFFSET_BEGINNING,
        OFFSET_END,
    )
    from confluent_kafka import Consumer as ConfluentConsumer
    from confluent_kafka import (
        KafkaError,
        KafkaException,
        TopicPartition,
    )
except ImportError:  # pragma: no cover - optional dependency
    ConfluentConsumer = None  # type: ignore[assignment]
    KafkaException = None  # type: ignore[assignment]
    KafkaError = None  # type: ignore[assignment]

    class TopicPartition:  # type: ignore[override]
        """Lightweight substitute for :class:`confluent_kafka.TopicPartition`."""

        def __init__(
            self, topic: str, partition: int, offset: int | None = None
        ) -> None:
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


_SCHEMA_REGISTRY_CONNECTION_ERROR = (
    "Unable to reach the Schema Registry. Check the connection details and try again."
)


_CLONE_COMMIT_MARKER = "_clone_commit_on_delivery"
_CLONE_INDEX_KEY = "_clone_index"
_CLONE_COUNT_KEY = "_clone_count"


def _log_consumer_warning(message: str) -> None:
    """Log Kafka consumer warnings without failing when no app context exists."""

    with suppress(RuntimeError):
        logger = getattr(current_app, "logger", None)
        if logger is not None:
            logger.warning(message)


def _coerce_schema_text(value: Any) -> str:
    if value is None:
        raise ValueError("Provide schema metadata with a schema definition.")

    if isinstance(value, bytes):
        try:
            decoded = value.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ValueError("Schema text must be a UTF-8 encoded string.") from exc
        value = decoded

    if isinstance(value, str):
        text = value.strip()
        if not text:
            raise ValueError(
                "Provide schema metadata with a non-empty schema definition."
            )
        return text

    if isinstance(value, Mapping):
        try:
            text = json.dumps(json_safe_data(value))
        except Exception as exc:  # pragma: no cover - defensive
            raise ValueError(
                "Schema metadata schema value must be JSON serializable."
            ) from exc
        if not text.strip():
            raise ValueError(
                "Provide schema metadata with a non-empty schema definition."
            )
        return text

    if isinstance(value, (list, tuple, set)):
        try:
            text = json.dumps(json_safe_data(value))
        except Exception as exc:  # pragma: no cover - defensive
            raise ValueError(
                "Schema metadata schema value must be JSON serializable."
            ) from exc
        if not text.strip():
            raise ValueError(
                "Provide schema metadata with a non-empty schema definition."
            )
        return text

    text = str(value).strip()
    if not text:
        raise ValueError("Provide schema metadata with a non-empty schema definition.")
    return text


class _InMemoryKafkaMessage:
    """Lightweight message wrapper used by the in-memory consumer."""

    def __init__(
        self,
        *,
        topic: str,
        partition: int,
        offset: int,
        value: bytes,
        headers: Sequence[Tuple[str, Optional[bytes]]],
        key: Optional[bytes],
    ) -> None:
        self._topic = topic
        self._partition = partition
        self._offset = offset
        self._value = value
        self._headers = list(headers)
        self._key = key

    @staticmethod
    def error() -> None:  # pragma: no cover - compat shim
        return None

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def value(self) -> bytes:
        return self._value

    def headers(self) -> List[Tuple[str, Optional[bytes]]]:
        return list(self._headers)

    def key(self) -> Optional[bytes]:
        return self._key

    @staticmethod
    def timestamp() -> Tuple[int, int]:  # pragma: no cover - compat shim
        return (0, int(time.time() * 1000))


class _InMemoryKafkaConsumer:
    """Fallback consumer used when a Kafka backend is not available."""

    def __init__(self, config: Dict[str, Any]) -> None:
        self.config = dict(config)
        self._assignment: List[TopicPartition] = []
        self._positions: Dict[tuple[str, int], int] = {}
        self._closed = False

    def assign(self, partitions: Iterable[TopicPartition]) -> None:
        self._assignment = [
            TopicPartition(tp.topic, tp.partition, getattr(tp, "offset", -1))
            for tp in partitions
        ]

    def seek(self, topic_partition: TopicPartition) -> None:
        key = (topic_partition.topic, topic_partition.partition)
        offset = getattr(topic_partition, "offset", -1)
        if offset == OFFSET_BEGINNING:
            self._positions[key] = 0
            return
        if offset == OFFSET_END:
            latest = self._latest_transport_message_id(key)
            self._positions[key] = max(latest + 1, 0)
            return
        try:
            self._positions[key] = max(int(offset), 0)
        except (TypeError, ValueError):
            self._positions[key] = 0

    def committed(
        self, partitions: Iterable[TopicPartition], timeout: float | None = None
    ) -> List[TopicPartition]:
        results: List[TopicPartition] = []
        for entry in partitions:
            key = (entry.topic, entry.partition)
            offset = self._positions.get(key, -1)
            results.append(TopicPartition(entry.topic, entry.partition, offset))
        return results

    def poll(self, timeout: float | None = None) -> Optional[_InMemoryKafkaMessage]:
        if self._closed:
            return None

        assigned = {
            (tp.topic, tp.partition)
            for tp in self._assignment
            if isinstance(tp.partition, int)
        }
        if not assigned:
            return None

        for entry in TRANSPORT.messages:
            payload = entry.get("payload") if isinstance(entry, dict) else None
            if not isinstance(payload, dict):
                continue
            transport = payload.get("transport")
            if not isinstance(transport, dict):
                continue
            topic = transport.get("topic")
            partition = transport.get("partition")
            if not isinstance(topic, str):
                continue
            try:
                partition_value = int(partition) if partition is not None else 0
            except (TypeError, ValueError):
                partition_value = 0
            key = (topic, partition_value)
            if key not in assigned:
                continue
            offset = int(entry.get("id", 0))
            next_offset = self._positions.get(key, 0)
            if offset < next_offset:
                continue

            headers_mapping = {}
            headers_container = payload.get("headers")
            if isinstance(headers_container, dict):
                kafka_headers = headers_container.get("kafka")
                if isinstance(kafka_headers, dict):
                    headers_mapping = dict(kafka_headers)

            header_items: List[Tuple[str, Optional[bytes]]] = []
            for header_key, header_value in headers_mapping.items():
                if not isinstance(header_key, str):
                    continue
                if header_value is None:
                    header_items.append((header_key, None))
                    continue
                if isinstance(header_value, bytes):
                    header_items.append((header_key, header_value))
                    continue
                if isinstance(header_value, str):
                    header_items.append((header_key, header_value.encode("utf-8")))
                    continue
                try:
                    encoded = json.dumps(header_value).encode("utf-8")
                except (TypeError, ValueError):
                    encoded = str(header_value).encode("utf-8")
                header_items.append((header_key, encoded))

            key_value = transport.get("key")
            if isinstance(key_value, bytes):
                key_bytes = key_value
            elif isinstance(key_value, str):
                key_bytes = key_value.encode("utf-8")
            elif key_value is None:
                key_bytes = None
            else:
                key_bytes = str(key_value).encode("utf-8")

            value_bytes = json.dumps(payload).encode("utf-8")

            message = _InMemoryKafkaMessage(
                topic=topic,
                partition=partition_value,
                offset=offset,
                value=value_bytes,
                headers=header_items,
                key=key_bytes,
            )
            self._positions[key] = offset + 1
            return message

        return None

    def commit(
        self,
        message: Optional[_InMemoryKafkaMessage] = None,
        offsets: Optional[Iterable[TopicPartition]] = None,
        asynchronous: bool = False,
    ) -> None:  # pragma: no cover - behaviour mirrors confluent
        if message is not None:
            key = (message.topic(), message.partition())
            try:
                message_offset = int(message.offset())
            except Exception:
                message_offset = None
            if message_offset is not None:
                current = self._positions.get(key, 0)
                self._positions[key] = max(current, message_offset + 1)
            return

        if offsets is None:
            return

        for entry in offsets:
            if not isinstance(entry, TopicPartition):
                continue
            key = (entry.topic, entry.partition)
            try:
                offset_value = int(getattr(entry, "offset", 0))
            except (TypeError, ValueError):
                offset_value = 0
            if offset_value >= 0:
                current = self._positions.get(key, 0)
                self._positions[key] = max(current, offset_value)

    def close(self) -> None:  # pragma: no cover - compatibility shim
        self._closed = True

    @staticmethod
    def _latest_transport_message_id(key: tuple[str, int]) -> int:
        topic, partition = key
        highest = -1
        for entry in TRANSPORT.messages:
            payload = entry.get("payload") if isinstance(entry, dict) else None
            if not isinstance(payload, dict):
                continue
            transport = payload.get("transport")
            if not isinstance(transport, dict):
                continue
            topic_candidate = transport.get("topic")
            partition_candidate = transport.get("partition")
            try:
                partition_value = (
                    int(partition_candidate) if partition_candidate is not None else 0
                )
            except (TypeError, ValueError):
                partition_value = 0
            if topic_candidate == topic and partition_value == partition:
                highest = max(highest, int(entry.get("id", 0)))
        return highest


kafka_consumer = Blueprint("kafka_consumer", __name__, url_prefix="/kafka-consumer")
workflow = ConsumerWorkflow()


_ALLOW_SUBSCRIPTION_TEARDOWN = False


def _teardown_consumer(
    exception: Optional[BaseException],
) -> None:  # pragma: no cover - teardown
    if not _ALLOW_SUBSCRIPTION_TEARDOWN:
        return
    SUBSCRIPTIONS.clear()


def _force_consumer_cleanup() -> None:  # pragma: no cover - process exit hook
    global _ALLOW_SUBSCRIPTION_TEARDOWN
    _ALLOW_SUBSCRIPTION_TEARDOWN = True
    _teardown_consumer(None)


@kafka_consumer.record_once
def _register_consumer_teardown(
    state: Any,
) -> None:  # pragma: no cover - framework hook
    app = state.app
    teardown_fn = getattr(app, "teardown_appcontext", None)
    if callable(teardown_fn):
        teardown_fn(_teardown_consumer)
    atexit.register(_force_consumer_cleanup)


@dataclass
class SubscriptionState:
    """Tracks the active topic subscription for the cached registry."""

    subscription_id: str
    topic: str
    subject: Optional[str] = None
    schema_id: Optional[int] = None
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
    auto_commit: bool = False
    consumer: Any | None = None
    resume_offsets: Dict[int, Any] = field(default_factory=dict)
    message_queue: Deque[Dict[str, Any]] = field(default_factory=deque)
    queue_lock: threading.Lock = field(default_factory=threading.Lock)
    message_notified: bool = False


def _ensure_subscription_queue(subscription: SubscriptionState) -> None:
    """Ensure the subscription has a queue and lock for buffered messages."""

    if getattr(subscription, "message_queue", None) is None:
        subscription.message_queue = deque()
    if getattr(subscription, "queue_lock", None) is None:
        subscription.queue_lock = threading.Lock()


def _dequeue_subscription_message(
    subscription: SubscriptionState,
) -> Optional[Dict[str, Any]]:
    """Remove and return the next buffered Kafka message for the subscription."""

    _ensure_subscription_queue(subscription)
    with subscription.queue_lock:
        if not subscription.message_queue:
            subscription.message_notified = False
            return None
        message = subscription.message_queue.popleft()
        subscription.message_notified = bool(subscription.message_queue)
        return message


def _requeue_subscription_message(
    subscription: SubscriptionState, message_entry: Dict[str, Any]
) -> None:
    """Push a message back onto the front of the subscription buffer."""

    _ensure_subscription_queue(subscription)
    with subscription.queue_lock:
        subscription.message_queue.appendleft(message_entry)


def _record_subscription_progress(
    subscription: SubscriptionState, message_entry: Dict[str, Any]
) -> None:
    """Update resume tracking after a message has been delivered."""

    offset: Optional[int] = message_entry.get("offset")
    if not isinstance(offset, int):
        message_id = message_entry.get("id")
        offset = message_id if isinstance(message_id, int) and message_id >= 0 else None

    if offset is None:
        metadata = message_entry.get("metadata")
        if isinstance(metadata, dict):
            meta_offset = metadata.get("offset")
            if isinstance(meta_offset, int):
                offset = meta_offset

    if offset is None:
        return

    subscription.last_message_id = offset

    partition: Optional[int] = message_entry.get("partition")
    if not isinstance(partition, int):
        metadata = message_entry.get("metadata")
        if isinstance(metadata, dict):
            meta_partition = metadata.get("partition")
            if isinstance(meta_partition, int):
                partition = meta_partition
    if not isinstance(partition, int):
        if isinstance(subscription.partition, int):
            partition = subscription.partition

    if isinstance(partition, int):
        subscription.resume_offsets[partition] = offset + 1


def _clear_subscription_queue(subscription: SubscriptionState | None) -> None:
    """Remove all buffered Kafka messages for the subscription."""

    if subscription is None:
        return
    queue = getattr(subscription, "message_queue", None)
    lock = getattr(subscription, "queue_lock", None)
    if queue is None or lock is None:
        return
    with lock:
        queue.clear()
        subscription.message_notified = False


class SubscriptionStore:
    """Thread-safe in-memory subscription registry."""

    def __init__(self) -> None:
        self._items: Dict[str, SubscriptionState] = {}
        self._lock = threading.RLock()

    def set(self, subscription_id: str, subscription: SubscriptionState) -> None:
        previous: SubscriptionState | None = None
        with self._lock:
            previous = self._items.get(subscription_id)
            self._items[subscription_id] = subscription
        if previous is not None:
            _close_subscription_consumer(previous, replacement=subscription)
            _clear_subscription_queue(previous)

    def get(self, subscription_id: str) -> Optional[SubscriptionState]:
        with self._lock:
            return self._items.get(subscription_id)

    def remove(self, subscription_id: str) -> Optional[SubscriptionState]:
        with self._lock:
            removed = self._items.pop(subscription_id, None)
        if removed is not None:
            _close_subscription_consumer(removed)
            _clear_subscription_queue(removed)
        return removed

    def clear(self) -> None:
        with self._lock:
            subscriptions = list(self._items.values())
            self._items.clear()
        for subscription in subscriptions:
            _close_subscription_consumer(subscription)
            _clear_subscription_queue(subscription)

        for subscription in subscriptions:
            _close_subscription(subscription)


SUBSCRIPTIONS = SubscriptionStore()


def _extract_subscription_id(payload: Mapping[str, Any] | None) -> str:
    """Return the subscription identifier from the request payload."""

    payload = payload or {}
    raw_id = payload.get("subscription") or payload.get("subscription_id") or ""
    subscription_id = str(raw_id).strip()
    if not subscription_id:
        raise ValueError("Provide a subscription identifier using 'subscription'.")
    return subscription_id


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
        raise ValueError("Kafka offset mode must be one of: beginning, latest, resume.")
    return normalised


def _build_consumer_config(
    subscription_id: str,
    *,
    offset_mode: str,
    group_id: Optional[str] = None,
    consumer_properties: Optional[Mapping[str, Optional[str]]] = None,
) -> Dict[str, Any]:
    """Build Kafka consumer configuration using cached startup properties."""

    base_properties = get_kafka_client_properties()
    effective_properties: Dict[str, str] = {
        key: str(value)
        for key, value in base_properties.items()
        if value not in (None, "")
    }

    if consumer_properties:
        for key, value in consumer_properties.items():
            if value is None:
                effective_properties.pop(key, None)
            else:
                effective_properties[key] = str(value)

    transport = KAFKA_TRANSPORT
    builder = getattr(transport, "_build_producer_config", None)
    base_config: Optional[Dict[str, Any]] = None
    if callable(builder):
        try:
            base_config = builder(effective_properties, include_consumer_tuning=True)
        except TypeError:
            base_config = builder(effective_properties)

    config: Dict[str, Any] = dict(base_config or {})

    passthrough_keys = (
        "session.timeout.ms",
        "heartbeat.interval.ms",
        "max.poll.interval.ms",
        "max.poll.records",
    )
    for key in passthrough_keys:
        if key in effective_properties and effective_properties[key] is not None:
            value_str = str(effective_properties[key]).strip()
            if value_str:
                config[key] = value_str

    group_id_config = (group_id or "").strip() if isinstance(group_id, str) else ""
    if group_id_config:
        config["group.id"] = group_id_config
    else:
        candidate = config.get("group.id")
        if not candidate:
            candidate = effective_properties.get(
                "group.id"
            ) or effective_properties.get("group_id")
        if candidate:
            config["group.id"] = str(candidate).strip()
        else:
            config["group.id"] = f"stream-weaver-{subscription_id}"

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
        return _InMemoryKafkaConsumer(config)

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


def _prime_consumer_assignment(
    consumer: Any, expected_assignment: Iterable[Any] | None = None
) -> None:
    """Trigger enough polling so backend consumers activate assignments."""

    if consumer.__class__.__name__ == "_InMemoryKafkaConsumer":
        return

    poll_fn = getattr(consumer, "poll", None)
    assignment_fn = getattr(consumer, "assignment", None)

    if not callable(poll_fn):
        return

    expected_keys: Set[Tuple[str, int]] = set()
    for entry in expected_assignment or ():
        topic = getattr(entry, "topic", None)
        partition = getattr(entry, "partition", None)
        if isinstance(topic, str) and isinstance(partition, int):
            expected_keys.add((topic, partition))

    def _assignment_ready() -> bool:
        if not callable(assignment_fn):
            return True
        try:
            assigned = assignment_fn()
        except TypeError:
            return True
        except Exception:
            return True
        if assigned is None:
            return False
        if not expected_keys:
            try:
                return bool(list(assigned))
            except TypeError:
                return bool(assigned)

        current: Set[Tuple[str, int]] = set()
        try:
            iterator = list(assigned)
        except TypeError:
            iterator = assigned if isinstance(assigned, Iterable) else []
        for entry in iterator:
            topic = getattr(entry, "topic", None)
            partition = getattr(entry, "partition", None)
            if isinstance(topic, str) and isinstance(partition, int):
                current.add((topic, partition))
        return expected_keys.issubset(current)

    if _assignment_ready():
        return

    deadline = time.monotonic() + 2.0
    timeouts: Sequence[float] = (0.0, 0.01, 0.05, 0.1)

    while time.monotonic() < deadline:
        for timeout in timeouts:
            message = None
            try:
                message = poll_fn(timeout)
            except TypeError:
                try:
                    message = poll_fn()
                except Exception:
                    return
            except Exception:
                return

            if message is not None:
                _rewind_polled_message(consumer, message)

            if _assignment_ready():
                return

        time.sleep(0.05)


def _rewind_polled_message(consumer: Any, message: Any) -> None:
    """Seek back to the offset of a message consumed during assignment priming."""

    if message is None:
        return

    error_fn = getattr(message, "error", None)
    if callable(error_fn):
        try:
            error = error_fn()
        except Exception:
            error = None
        if error:
            return

    seek_fn = getattr(consumer, "seek", None)
    if not callable(seek_fn):
        return

    topic_fn = getattr(message, "topic", None)
    partition_fn = getattr(message, "partition", None)
    offset_fn = getattr(message, "offset", None)

    try:
        topic = topic_fn() if callable(topic_fn) else None
    except Exception:
        topic = None

    try:
        partition = partition_fn() if callable(partition_fn) else None
    except Exception:
        partition = None

    if not isinstance(topic, str) or not isinstance(partition, int):
        return

    offset_value: Optional[int] = None
    if callable(offset_fn):
        try:
            offset_candidate = offset_fn()
        except Exception:
            offset_candidate = None
        if isinstance(offset_candidate, int) and offset_candidate >= 0:
            offset_value = offset_candidate

    if offset_value is None:
        return

    target = TopicPartition(topic, partition, offset_value)

    try:
        seek_fn(target)
    except TypeError:
        try:  # pragma: no cover - defensive fallback for unexpected signatures
            seek_fn(topic, partition, offset_value)
        except Exception:
            return
    except Exception:
        return


def _should_retry_seek(exc: Exception) -> bool:
    """Determine whether a seek failure warrants retrying after polling."""

    message = str(exc)
    if "Erroneous state" in message:
        return True

    args = getattr(exc, "args", ())
    for entry in args or ():
        code_attr = getattr(entry, "code", None)
        if callable(code_attr):
            try:
                code_value = code_attr()
            except Exception:
                code_value = None
        else:
            code_value = code_attr

        if code_value is None:
            continue

        code_text = getattr(code_value, "name", None)
        if isinstance(code_text, str) and code_text.upper() == "_STATE":
            return True

        try:
            rendered = str(code_value)
        except Exception:
            rendered = ""
        if rendered.upper() == "_STATE":
            return True

    return False


def _initialise_consumer_assignment(
    consumer: Any,
    topic: str,
    partitions: Iterable[int],
    *,
    offset_mode: str,
    resume_state: Optional[Dict[int, Any]] = None,
    allow_committed_lookup: bool = True,
) -> Dict[int, Any]:
    """Assign partitions to the consumer and position offsets as requested."""

    partition_list = [int(p) for p in partitions]

    initial_offsets: Dict[int, Any] = {}
    pending_committed: Set[int] = set()
    assignment: List[Any] = []
    requested_offsets: Dict[int, Any] = {}

    resume_offsets = resume_state or {}

    for partition in partition_list:
        if offset_mode == "beginning":
            if OFFSET_BEGINNING is None:
                raise RuntimeError(
                    "Kafka consumer backend does not support beginning offset seek."
                )
            assignment.append(TopicPartition(topic, partition, OFFSET_BEGINNING))
            requested_offsets[partition] = OFFSET_BEGINNING
            initial_offsets[partition] = "beginning"
            continue

        if offset_mode == "latest":
            assignment.append(TopicPartition(topic, partition, OFFSET_END))
            requested_offsets[partition] = OFFSET_END
            initial_offsets[partition] = "latest"
            continue

        offset = resume_offsets.get(partition)
        if isinstance(offset, int) and offset >= 0:
            assignment.append(TopicPartition(topic, partition, offset))
            requested_offsets[partition] = offset
            initial_offsets[partition] = offset
        else:
            assignment.append(TopicPartition(topic, partition))
            pending_committed.add(partition)

    try:
        consumer.assign(assignment)
    except Exception as exc:  # pragma: no cover - backend error guard
        raise RuntimeError(f"Kafka consumer assignment failed: {exc}") from exc

    _prime_consumer_assignment(consumer, assignment)

    if pending_committed and allow_committed_lookup:
        committed_fn = getattr(consumer, "committed", None)
        committed: Sequence[Any] = []
        if callable(committed_fn):
            try:
                committed = committed_fn(assignment, timeout=1.0)
            except TypeError:
                committed = committed_fn(assignment)
            except Exception as exc:  # pragma: no cover - backend error guard
                handled_timeout = False
                if KafkaException is not None and isinstance(exc, KafkaException):
                    error = exc.args[0] if exc.args else None
                    code = None
                    if KafkaError is not None and isinstance(error, KafkaError):
                        try:
                            code = error.code()
                        except Exception:  # pragma: no cover - defensive
                            code = None
                    if code == getattr(KafkaError, "_TIMED_OUT", None):
                        _log_consumer_warning(
                            "Kafka consumer committed() timed out; continuing without committed offsets.",
                        )
                        committed = []
                        handled_timeout = True
                if not handled_timeout:
                    raise

        resolved_committed: Dict[int, int] = {}
        for entry in committed or []:
            partition = getattr(entry, "partition", None)
            offset = getattr(entry, "offset", None)
            if isinstance(partition, int) and isinstance(offset, int) and offset >= 0:
                resolved_committed[partition] = offset

        if resolved_committed:
            updated_assignment: List[Any] = []
            for tp in assignment:
                partition = getattr(tp, "partition", None)
                if isinstance(partition, int) and partition in resolved_committed:
                    updated_assignment.append(
                        TopicPartition(topic, partition, resolved_committed[partition])
                    )
                    requested_offsets[partition] = resolved_committed[partition]
                    initial_offsets[partition] = resolved_committed[partition]
                else:
                    updated_assignment.append(tp)

            try:
                consumer.assign(updated_assignment)
            except Exception as exc:  # pragma: no cover - backend error guard
                raise RuntimeError(f"Kafka consumer assignment failed: {exc}") from exc

            assignment = updated_assignment
            _prime_consumer_assignment(consumer, assignment)

        for partition in pending_committed:
            initial_offsets.setdefault(partition, None)

    elif pending_committed:
        for partition in pending_committed:
            initial_offsets.setdefault(partition, None)

    seek_fn = getattr(consumer, "seek", None)
    if callable(seek_fn) and requested_offsets:
        poll_fn = getattr(consumer, "poll", None)

        def _is_sentinel(value: Any) -> bool:
            for sentinel in (OFFSET_BEGINNING, OFFSET_END):
                if sentinel is None:
                    continue
                if value is sentinel:
                    return True
                try:
                    if value == sentinel:
                        return True
                except Exception:  # pragma: no cover - defensive
                    continue
            return False

        for entry in assignment:
            partition_value = getattr(entry, "partition", None)
            if not isinstance(partition_value, int):
                continue
            if partition_value not in requested_offsets:
                continue

            requested = requested_offsets[partition_value]
            sentinel_requested = _is_sentinel(requested)

            if not sentinel_requested:
                try:
                    requested_int = int(requested)
                except (TypeError, ValueError):
                    continue
                if requested_int < 0:
                    continue
                seek_target = TopicPartition(topic, partition_value, requested_int)
            else:
                seek_target = TopicPartition(topic, partition_value, requested)

            attempts = 0
            while True:
                try:
                    seek_fn(seek_target)
                    break
                except Exception as exc:  # pragma: no cover - backend error guard
                    attempts += 1
                    should_retry = _should_retry_seek(exc)
                    if not should_retry or not callable(poll_fn) or attempts >= 5:
                        raise RuntimeError(
                            f"Kafka consumer seek failed: {exc}"
                        ) from exc
                    try:
                        poll_fn(0.1)
                    except TypeError:
                        poll_fn()
                    except Exception as poll_exc:  # pragma: no cover - defensive
                        raise RuntimeError(
                            f"Kafka consumer seek failed while polling: {poll_exc}"
                        ) from poll_exc

    return initial_offsets


def _build_schema_payload(subscription: SubscriptionState) -> Dict[str, Any]:
    """Create the payload that describes the active schema for a subscription."""

    return {
        "kind": subscription.kind,
        "fields": subscription.fields,
        "flattened_schema": subscription.flattened_schema,
        "ast": subscription.ast,
        "metadata": subscription.metadata,
    }


def _decode_message_value(raw_value: Any) -> Dict[str, Any]:
    if raw_value is None:
        return {}

    if isinstance(raw_value, (bytes, bytearray)):
        try:
            text = raw_value.decode("utf-8")
        except UnicodeDecodeError:
            text = raw_value.decode("utf-8", errors="replace")
    elif isinstance(raw_value, str):
        text = raw_value
    elif isinstance(raw_value, dict):
        return dict(raw_value)
    else:
        return {"value": raw_value}

    try:
        decoded = json.loads(text)
    except (TypeError, ValueError):
        return {"value": text}

    if isinstance(decoded, dict):
        return decoded
    return {"value": decoded}


def _coerce_avro_schema_node(candidate: Any) -> Any:
    if candidate is None:
        return None

    if isinstance(candidate, Mapping):
        return dict(candidate)

    if isinstance(candidate, list):
        return [item for item in candidate]

    if isinstance(candidate, tuple):
        return [item for item in candidate]

    if isinstance(candidate, (bytes, bytearray)):
        try:
            text = candidate.decode("utf-8")
        except UnicodeDecodeError:
            return None
        return _coerce_avro_schema_node(text)

    if isinstance(candidate, str):
        stripped = candidate.strip()
        if not stripped:
            return candidate
        try:
            loaded = json.loads(stripped)
        except ValueError:
            return candidate
        return loaded

    return None


def _fetch_registry_avro_schema(
    subscription: "SubscriptionState", schema_id: Optional[int]
) -> Any:
    if schema_id is None:
        return None

    try:
        schema_text = SchemasDictionary.get_schema(schema_id)
    except KeyError:
        return None

    try:
        payload = json.loads(schema_text)
    except (TypeError, ValueError):
        return None

    if isinstance(payload, Mapping):
        schema_type = payload.get("schemaType") or payload.get("schema_type")
        if schema_type and str(schema_type).strip().lower() not in {"", "avro"}:
            return None
        return _coerce_avro_schema_node(payload.get("schema") or payload)

    return _coerce_avro_schema_node(payload)


def _decode_avro_consumer_value(
    subscription: "SubscriptionState", raw_value: Any
) -> Optional[Dict[str, Any]]:
    """Return a decoded Avro instance for Confluent wire-format payloads."""

    if not isinstance(raw_value, (bytes, bytearray)):
        return None

    kind = getattr(subscription, "kind", "")
    if not isinstance(kind, str) or kind.lower() != "avro":
        return None

    payload_bytes = bytes(raw_value)
    schema_id: Optional[int] = None

    if len(payload_bytes) >= 5 and payload_bytes[0] == 0:
        try:
            schema_id = struct.unpack(">I", payload_bytes[1:5])[0]
        except struct.error:
            schema_id = None
        else:
            payload_bytes = payload_bytes[5:]

    registry_schema = _fetch_registry_avro_schema(subscription, schema_id)
    subscription_schema = getattr(subscription, "flattened_schema", None)

    schema_candidate = _coerce_avro_schema_node(registry_schema)
    if schema_candidate is None:
        schema_candidate = _coerce_avro_schema_node(subscription_schema)
    preview_schema = _coerce_avro_schema_node(subscription_schema)

    if schema_candidate is None:
        return {"schema_id": schema_id, "bytes": bytes(raw_value)}

    try:
        parsed_schema = parse_schema(deepcopy(schema_candidate))
    except (SchemaParseException, TypeError):
        return {"schema_id": schema_id, "bytes": bytes(raw_value)}

    buffer = BytesIO(payload_bytes)
    try:
        datum = schemaless_reader(buffer, parsed_schema)
    except (SchemaResolutionError, ValueError, TypeError, StopIteration, EOFError):
        return {"schema_id": schema_id, "bytes": bytes(raw_value)}

    schema_for_preview = preview_schema or schema_candidate

    preview_ready = deepcopy(datum)
    if schema_for_preview is not None:
        try:
            preview_ready = _normalize_avro_preview_types(
                schema_for_preview, deepcopy(datum)
            )
        except Exception:
            preview_ready = deepcopy(datum)

    normalized = preview_ready
    if schema_for_preview is not None:
        try:
            normalized = _normalize_avro_nulls(
                schema_for_preview, deepcopy(preview_ready)
            )
        except Exception:
            normalized = preview_ready

    return {
        "instance": normalized,
        "schema_id": schema_id,
        "bytes": bytes(raw_value),
    }


def _decode_kafka_headers(raw_headers: Any) -> Dict[str, Any]:
    result: Dict[str, Any] = {}
    if not raw_headers:
        return result

    try:
        iterable = list(raw_headers)
    except TypeError:
        return result

    for entry in iterable:
        if not isinstance(entry, (list, tuple)) or len(entry) != 2:
            continue
        key, value = entry
        if not isinstance(key, str):
            continue
        if value is None:
            result[key] = None
            continue
        if isinstance(value, bytes):
            try:
                result[key] = value.decode("utf-8")
            except UnicodeDecodeError:
                result[key] = value.decode("utf-8", errors="replace")
            continue
        if isinstance(value, str):
            result[key] = value
            continue
        result[key] = str(value)
    return result


def _message_entry_is_meaningful(entry: Dict[str, Any]) -> bool:
    """Return ``True`` when the decoded Kafka payload contains data."""

    if not isinstance(entry, dict):
        return False

    payload = entry.get("payload")
    if not isinstance(payload, dict):
        return bool(payload)

    meaningful_keys = [
        key for key in payload.keys() if key not in {"transport", "headers", "metadata"}
    ]

    for key in meaningful_keys:
        value = payload.get(key)
        if value not in (None, "", {}, [], ()):
            return True

    return False


def _is_record_sequence(value: Any) -> bool:
    return isinstance(value, Sequence) and not isinstance(
        value, (str, bytes, bytearray)
    )


def _assign_record_instance(target: Dict[str, Any], record: Any) -> None:
    if not isinstance(target, dict):
        return
    if isinstance(record, dict) and "instance" in record:
        target["instance"] = record["instance"]
        return
    if not isinstance(record, dict):
        target["instance"] = record
        return
    target.pop("instance", None)


def _expand_message_entry_records(
    message_entry: Dict[str, Any],
) -> List[Dict[str, Any]]:
    """Split multi-record payloads into separate message entries."""

    if not isinstance(message_entry, dict):
        return []

    payload = message_entry.get("payload")
    if not isinstance(payload, dict):
        message_entry[_CLONE_COMMIT_MARKER] = True
        message_entry.pop(_CLONE_INDEX_KEY, None)
        message_entry.pop(_CLONE_COUNT_KEY, None)
        return [message_entry]

    records_parent: Dict[str, Any] = payload
    records_data = payload.get("records")
    if not _is_record_sequence(records_data):
        data_section = payload.get("data")
        if isinstance(data_section, dict) and _is_record_sequence(
            data_section.get("records")
        ):
            records_parent = data_section
            records_data = data_section.get("records")
        else:
            records_data = None

    if not _is_record_sequence(records_data):
        message_entry[_CLONE_COMMIT_MARKER] = True
        message_entry.pop(_CLONE_INDEX_KEY, None)
        message_entry.pop(_CLONE_COUNT_KEY, None)
        return [message_entry]

    records_list = list(records_data)
    if len(records_list) <= 1:
        if len(records_list) == 1:
            record = records_list[0]
            if records_parent is not payload:
                parent_copy = dict(records_parent)
                parent_copy["records"] = [record]
                _assign_record_instance(parent_copy, record)
                payload["data"] = parent_copy
            else:
                payload["records"] = [record]
            _assign_record_instance(payload, record)
        message_entry[_CLONE_COMMIT_MARKER] = True
        message_entry.pop(_CLONE_INDEX_KEY, None)
        message_entry.pop(_CLONE_COUNT_KEY, None)
        return [message_entry]

    clones: List[Dict[str, Any]] = []
    total = len(records_list)
    for index, record in enumerate(records_list):
        clone = dict(message_entry)
        clone_payload = dict(payload)
        if records_parent is not payload:
            parent_copy = dict(records_parent)
            parent_copy["records"] = [record]
            _assign_record_instance(parent_copy, record)
            clone_payload["data"] = parent_copy
        else:
            clone_payload["records"] = [record]
        _assign_record_instance(clone_payload, record)
        clone["payload"] = clone_payload
        clone[_CLONE_INDEX_KEY] = index
        clone[_CLONE_COUNT_KEY] = total
        clone[_CLONE_COMMIT_MARKER] = index == total - 1
        clones.append(clone)

    return clones


def _should_commit_message(message_entry: Dict[str, Any]) -> bool:
    marker = message_entry.get(_CLONE_COMMIT_MARKER)
    if marker is None:
        return True
    return bool(marker)


def _prefetch_subscription_messages(
    subscription: SubscriptionState, *, poll_timeout: float = 60.0
) -> Optional[Tuple[Any, int]]:
    """Poll Kafka once and enqueue the record when it contains data."""

    commit_required = (not subscription.auto_commit) or (
        subscription.offset_mode == "resume"
    )

    max_batch = getattr(subscription, "prefetch_batch", None)
    if not isinstance(max_batch, int) or max_batch <= 0:
        max_batch = 1

    first_attempt = True
    initial_poll_timeout = max(0.0, min(poll_timeout, 0.1))
    message_entry: Optional[Dict[str, Any]] = None

    while True:
        timeout = initial_poll_timeout if first_attempt else 0.0
        first_attempt = False
        message_entry = _find_next_message(subscription, poll_timeout=timeout)
        if not message_entry:
            return None

        has_value = message_entry.get("has_value")
        if has_value is None:
            has_value = _message_entry_is_meaningful(message_entry)
        else:
            has_value = bool(has_value)

        if has_value and _message_entry_is_meaningful(message_entry):
            break

        _record_subscription_progress(subscription, message_entry)

        if commit_required:
            try:
                _commit_subscription_message(subscription, message_entry)
            except RuntimeError as exc:
                _requeue_subscription_message(subscription, message_entry)
                return _build_commit_error_response(exc)

    _ensure_subscription_queue(subscription)

    expanded_entries = _expand_message_entry_records(message_entry)
    if not expanded_entries:
        return None

    buffered = len(expanded_entries)

    with subscription.queue_lock:
        subscription.message_queue.extend(expanded_entries)
        subscription.message_notified = bool(subscription.message_queue)

    batch_first_poll = True

    while buffered < max_batch:
        timeout = poll_timeout if batch_first_poll else 0.0
        batch_first_poll = False

        message_entry = _find_next_message(subscription, poll_timeout=timeout)
        if not message_entry:
            break

        has_value = message_entry.get("has_value")
        if has_value is None:
            has_value = _message_entry_is_meaningful(message_entry)
        else:
            has_value = bool(has_value)

        if not has_value or not _message_entry_is_meaningful(message_entry):
            if commit_required:
                try:
                    _commit_subscription_message(subscription, message_entry)
                except RuntimeError as exc:
                    _requeue_subscription_message(subscription, message_entry)
                    return _build_commit_error_response(exc)

            _record_subscription_progress(subscription, message_entry)
            continue

        expanded_entries = _expand_message_entry_records(message_entry)
        if not expanded_entries:
            continue

        with subscription.queue_lock:
            subscription.message_queue.extend(expanded_entries)
            subscription.message_notified = bool(subscription.message_queue)
        buffered += len(expanded_entries)

    return None


def _buffer_next_message(
    subscription: SubscriptionState, *, commit_required: bool
) -> Tuple[Optional[Dict[str, Any]], Optional[Tuple[Any, int]]]:
    """Retrieve the next deliverable message, skipping empty Kafka records."""

    message_entry = _dequeue_subscription_message(subscription)
    if message_entry is None:
        error_response = _prefetch_subscription_messages(subscription)
        if error_response is not None:
            return None, error_response
        message_entry = _dequeue_subscription_message(subscription)
        if message_entry is None:
            return None, None

    has_value = message_entry.get("has_value")
    if has_value is None:
        has_value = _message_entry_is_meaningful(message_entry)
    else:
        has_value = bool(has_value)

    commit_on_delivery = _should_commit_message(message_entry)

    if not has_value or not _message_entry_is_meaningful(message_entry):
        if commit_required and commit_on_delivery:
            try:
                _commit_subscription_message(subscription, message_entry)
            except RuntimeError as exc:
                _requeue_subscription_message(subscription, message_entry)
                return None, _build_commit_error_response(exc)

        if commit_on_delivery:
            _record_subscription_progress(subscription, message_entry)
        return None, None

    return message_entry, None


def _build_commit_error_response(exc: RuntimeError) -> Tuple[Any, int]:
    """Create a standardised error response for Kafka commit failures."""

    message = str(exc) if str(exc) else "Kafka offset commit failed."
    return jsonify(error=message), 502


def _coerce_text(value: Any) -> Optional[str]:
    if value is None:
        return None
    if isinstance(value, str):
        text = value.strip()
        return text or None
    if isinstance(value, bytes):
        try:
            text = value.decode("utf-8")
        except UnicodeDecodeError:
            text = value.decode("utf-8", errors="replace")
        return text or None
    text = str(value)
    text = text.strip()
    return text or None


def _merge_transport_metadata(
    subscription: SubscriptionState,
    payload_transport: Dict[str, Any] | None,
    *,
    topic: Optional[str],
    partition: Optional[int],
    key_text: Optional[str],
) -> Dict[str, Any]:
    transport: Dict[str, Any] = dict(payload_transport or {})
    if topic:
        transport.setdefault("topic", topic)
    if isinstance(partition, int) and partition >= 0:
        transport.setdefault("partition", partition)
    if key_text is not None:
        transport.setdefault("key", key_text)
    if getattr(subscription, "subscription_id", None):
        transport.setdefault("subscription", subscription.subscription_id)
    if subscription.subject:
        transport.setdefault("subject", subscription.subject)
    if subscription.schema_id is not None and "schema_id" not in transport:
        transport["schema_id"] = subscription.schema_id
    return transport


def _find_next_message(
    subscription: SubscriptionState, poll_timeout: float | None = 0.1
) -> Optional[Dict[str, Any]]:
    consumer = subscription.consumer
    if consumer is None:
        return None

    poll_fn = getattr(consumer, "poll", None)
    if not callable(poll_fn):
        return None

    try:
        if poll_timeout is None:
            message = poll_fn()
        else:
            message = poll_fn(poll_timeout)
    except TypeError:
        message = poll_fn()

    if message is None:
        return None

    error_fn = getattr(message, "error", None)
    if callable(error_fn):
        error = error_fn()
        if error:  # pragma: no cover - backend error signalling
            return None

    topic = None
    topic_fn = getattr(message, "topic", None)
    if callable(topic_fn):
        topic = topic_fn()

    partition: Optional[int] = None
    partition_fn = getattr(message, "partition", None)
    if callable(partition_fn):
        try:
            partition_candidate = partition_fn()
            if isinstance(partition_candidate, int):
                partition = partition_candidate
        except Exception:  # pragma: no cover - backend quirks
            partition = None

    offset: Optional[int] = None
    offset_fn = getattr(message, "offset", None)
    if callable(offset_fn):
        try:
            offset_candidate = offset_fn()
            if isinstance(offset_candidate, int):
                offset = offset_candidate
        except Exception:  # pragma: no cover - backend quirks
            offset = None

    raw_value_fn = getattr(message, "value", None)
    raw_value = raw_value_fn() if callable(raw_value_fn) else None
    payload = _decode_message_value(raw_value)

    avro_details = _decode_avro_consumer_value(subscription, raw_value)
    avro_schema_id = None
    if isinstance(avro_details, dict):
        avro_schema_id = avro_details.get("schema_id")
        decoded_instance = avro_details.get("instance")
        if decoded_instance is not None and "instance" not in payload:
            payload["instance"] = decoded_instance
            try:
                payload["value"] = json.dumps(decoded_instance)
            except (TypeError, ValueError):
                payload["value"] = decoded_instance
        avro_bytes = avro_details.get("bytes")
        if (decoded_instance is not None or avro_schema_id is not None) and isinstance(
            avro_bytes, (bytes, bytearray)
        ):
            try:
                payload.setdefault(
                    "value_base64",
                    base64.b64encode(bytes(avro_bytes)).decode("ascii"),
                )
            except (TypeError, UnicodeDecodeError):
                pass

    headers_raw_fn = getattr(message, "headers", None)
    headers_raw = headers_raw_fn() if callable(headers_raw_fn) else headers_raw_fn
    headers_map = _decode_kafka_headers(headers_raw)

    payload_headers = (
        payload.get("headers") if isinstance(payload.get("headers"), dict) else {}
    )
    if headers_map:
        kafka_headers = (
            payload_headers.get("kafka")
            if isinstance(payload_headers.get("kafka"), dict)
            else {}
        )
        kafka_headers.update(headers_map)
        payload_headers["kafka"] = kafka_headers
        payload["headers"] = payload_headers

    key_fn = getattr(message, "key", None)
    key_value = key_fn() if callable(key_fn) else None
    key_text = _coerce_text(key_value)

    payload_transport = (
        payload.get("transport") if isinstance(payload.get("transport"), dict) else None
    )
    transport_info = _merge_transport_metadata(
        subscription,
        payload_transport,
        topic=topic if isinstance(topic, str) else None,
        partition=partition,
        key_text=key_text,
    )
    payload["transport"] = transport_info

    metadata: Dict[str, Any] = {}
    if isinstance(topic, str):
        metadata["topic"] = topic
    if isinstance(partition, int):
        metadata["partition"] = partition
    if isinstance(offset, int):
        metadata["offset"] = offset
    if avro_schema_id is not None:
        metadata.setdefault("schema_id", avro_schema_id)

    timestamp_fn = getattr(message, "timestamp", None)
    if callable(timestamp_fn):
        try:
            timestamp_data = timestamp_fn()
        except TypeError:
            timestamp_data = timestamp_fn
        if isinstance(timestamp_data, tuple) and len(timestamp_data) == 2:
            ts_type, ts_value = timestamp_data
            if ts_value is not None:
                metadata["timestamp"] = ts_value
            if ts_type is not None:
                metadata["timestamp_type"] = ts_type

    if key_text is not None:
        metadata["key"] = key_text

    metadata["transport"] = dict(transport_info)

    return {
        "id": offset,
        "message": message,
        "has_value": raw_value is not None,
        "payload": payload,
        "headers": payload_headers if headers_map else payload.get("headers"),
        "transport": transport_info,
        "metadata": metadata,
        "topic": topic,
        "partition": partition,
        "offset": offset,
    }


def _commit_subscription_message(
    subscription: SubscriptionState, message_entry: Dict[str, Any]
) -> None:
    consumer = subscription.consumer
    if consumer is None:
        return

    commit_fn = getattr(consumer, "commit", None)
    if not callable(commit_fn):
        return

    message = message_entry.get("message")

    try:
        if message is not None:
            try:
                commit_fn(message=message)
            except TypeError:
                commit_fn(message)
            return
    except Exception as exc:  # pragma: no cover - backend commit failure guard
        raise RuntimeError(f"Kafka offset commit failed: {exc}") from exc

    partition = message_entry.get("partition")
    offset = message_entry.get("offset")
    topic = message_entry.get("topic")
    if not isinstance(topic, str) or not topic:
        topic = subscription.topic

    offsets: List[TopicPartition] = []
    if isinstance(partition, int) and isinstance(offset, int):
        offsets.append(TopicPartition(topic, partition, offset + 1))

    if not offsets:
        return

    try:
        commit_fn(offsets=offsets)
    except TypeError:
        commit_fn(offsets)
    except Exception as exc:  # pragma: no cover - backend commit failure guard
        raise RuntimeError(f"Kafka offset commit failed: {exc}") from exc


def _persist_subscription_offsets(subscription: SubscriptionState) -> None:
    """Persist resume offsets. No-op in cache-backed mode."""
    return None


def _close_subscription(subscription: Optional[SubscriptionState]) -> None:
    if subscription is None:
        return

    _persist_subscription_offsets(subscription)
    _clear_subscription_queue(subscription)

    consumer = getattr(subscription, "consumer", None)
    subscription.consumer = None
    if consumer is None:
        return

    close_fn = getattr(consumer, "close", None)
    if callable(close_fn):
        with suppress(Exception):  # pragma: no cover - defensive cleanup
            close_fn()


@kafka_consumer.get("/")
def index():
    def safe_url(endpoint: str, **values: object) -> str:
        try:
            return url_for(endpoint, **values)
        except BuildError:
            return ""

    endpoints = {
        "topics": safe_url("kafka_producer.list_topics_catalogue"),
        "topic_bundle": safe_url("kafka_producer.api_topic_bundle"),
        "subjects": safe_url("kafka_registry_schema_viewer.list_subjects"),
        "send": safe_url("kafka_producer.api_send"),
        "subscribe": safe_url("kafka_consumer.api_subscribe"),
        "unsubscribe": safe_url("kafka_consumer.api_unsubscribe"),
        "next": safe_url("kafka_consumer.api_next"),
    }

    return render_template(
        "apps/kafka_consumer.html",
        app_title="Stream-Weaver Kafka-Consumer",
        endpoints=endpoints,
    )


@kafka_consumer.post("/api/subscribe")
def api_subscribe():
    payload = request.get_json(force=True, silent=False)

    consumer_properties_raw = payload.get("consumer_properties")
    consumer_properties: Optional[Dict[str, Optional[str]]] = None
    if consumer_properties_raw is not None:
        if not isinstance(consumer_properties_raw, Mapping):
            return (
                jsonify(error="consumer_properties must be provided as a JSON object."),
                400,
            )

        consumer_properties = {}
        for key, value in consumer_properties_raw.items():
            if not isinstance(key, str):
                return (
                    jsonify(error="Consumer property keys must be strings."),
                    400,
                )

            name = key.strip()
            if not name:
                return (
                    jsonify(error="Consumer property keys must not be empty."),
                    400,
                )

            consumer_properties[name] = None if value is None else str(value).strip()

        if not consumer_properties:
            consumer_properties = None

    try:
        subscription_id = _extract_subscription_id(payload)
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    topic = (payload.get("topic") or "").strip()
    if not topic:
        return jsonify(error="Provide a Kafka topic to subscribe to."), 400

    try:
        partitions_total = TopicsDictionary.get_topic_partitions_count_by_name(topic)
        topic_entry = TopicsDictionary.get_topic_by_name(topic)
    except KeyError:
        return jsonify(error="Unknown Kafka topic."), 400

    try:
        partition_value = _coerce_partition(payload.get("partition"))
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    if (
        partition_value is not None
        and isinstance(partitions_total, int)
        and partitions_total >= 0
        and partition_value >= partitions_total
    ):
        return (
            jsonify(error="Requested partition is not available for this topic."),
            400,
        )

    try:
        offset_mode = _normalise_offset_mode(payload.get("offset_mode"))
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    group_id_value = payload.get("group_id")
    if isinstance(group_id_value, str):
        group_id_text = group_id_value.strip()
    elif group_id_value is None:
        group_id_text = ""
    else:
        group_id_text = str(group_id_value).strip()

    key_value = payload.get("key")
    if key_value is not None and not isinstance(key_value, str):
        key_value = str(key_value)
    key_text = key_value.strip() if isinstance(key_value, str) else None
    key_text = key_text or None

    subject = (payload.get("subject") or "").strip()
    schema_id_value = payload.get("schema_id")
    if schema_id_value in (None, ""):
        alt_schema_id = payload.get("schemaId")
        if alt_schema_id not in (None, ""):
            schema_id_value = alt_schema_id

    schema_entry: Optional[SchemasDictionary] = None
    schema_text: Optional[str] = None
    schema_id: Optional[int] = None
    subject_id: Optional[int] = None

    if schema_id_value not in (None, ""):
        try:
            schema_id = int(schema_id_value)
        except (TypeError, ValueError):
            return jsonify(error="schema_id must be a positive integer."), 400
        try:
            schema_entry = SchemasDictionary.get_schema_metadata(schema_id)
        except KeyError:
            return jsonify(error="Unknown schema identifier."), 404
        try:
            schema_text = SchemasDictionary.get_schema(schema_entry.schema_id)
        except Exception as exc:  # pragma: no cover - IO failure
            return jsonify(error=str(exc)), 502
    else:
        if not subject:
            return (
                jsonify(error="Provide a registry subject or schema_id to subscribe."),
                400,
            )

        try:
            subject_id = SubjectsDictionary.get_subject_id(subject)
        except KeyError:
            return jsonify(error="Unknown Schema Registry subject."), 400

        version_hint = payload.get("version")
        if version_hint in (None, "", "latest"):
            try:
                schema_entry = (
                    SubjectsSchemasMap.get_latest_schema_metadata_for_subject(
                        subject_id
                    )
                )
            except KeyError:
                return (
                    jsonify(
                        error=(
                            "Cached Schema Registry metadata for the subject is unavailable."
                        )
                    ),
                    409,
                )
        else:
            try:
                version_number = int(version_hint)
            except (TypeError, ValueError):
                return jsonify(error="Schema version must be a positive integer."), 400
            try:
                schema_entry = (
                    SubjectsSchemasMap.get_schema_metadata_for_subject_version(
                        subject_id, version_number
                    )
                )
            except KeyError:
                return (
                    jsonify(error="Requested schema version is not cached."),
                    404,
                )

        if schema_entry is None:
            return jsonify(error="Schema metadata is unavailable."), 409

        schema_id = schema_entry.schema_id
        try:
            schema_text = SchemasDictionary.get_schema(schema_entry.schema_id)
        except Exception as exc:  # pragma: no cover - IO failure
            return jsonify(error=str(exc)), 502

    if schema_entry is None or schema_text is None:
        return jsonify(error="Unable to resolve schema metadata."), 409

    schema_metadata = {
        "schema_id": schema_entry.schema_id,
        "version": schema_entry.version,
        "schema_type": schema_entry.schema_type,
        "topic": topic,
        "topic_id": topic_entry.id,
    }
    if subject:
        schema_metadata["subject"] = subject
    if subject_id is not None:
        schema_metadata["subject_id"] = subject_id

    schema_name = schema_entry.schema_name or extract_schema_display_name(
        schema_text, schema_entry.schema_type
    )
    if schema_name:
        schema_metadata["name"] = schema_name

    inline_source = SchemaSource(inline=schema_text, metadata=schema_metadata)

    try:
        load_result = workflow.load(inline_source)
    except FetchError as exc:
        return jsonify(error=str(exc)), 404
    except SchemaProcessingError as exc:
        return jsonify(error=str(exc)), 400
    except FieldValidationError as exc:
        return jsonify(error=str(exc)), 400

    enriched_metadata = dict(load_result.metadata or {})
    enriched_metadata.update(schema_metadata)

    consumer_config = _build_consumer_config(
        subscription_id,
        offset_mode=offset_mode,
        group_id=group_id_text,
        consumer_properties=consumer_properties,
    )

    resolved_group_id = consumer_config.get("group.id")
    if isinstance(resolved_group_id, str) and resolved_group_id.strip():
        enriched_metadata["group_id"] = resolved_group_id.strip()

    try:
        consumer = _create_consumer_instance(consumer_config)
    except RuntimeError as exc:
        return jsonify(error=str(exc)), 502

    topic_partitions = {topic: partitions_total}
    partitions = _resolve_requested_partitions(topic, partition_value, topic_partitions)

    resume_state: Dict[int, Any] = {}

    auto_commit_setting = consumer_config.get("enable.auto.commit")
    if isinstance(auto_commit_setting, str):
        auto_commit = auto_commit_setting.strip().lower() in {
            "true",
            "1",
            "yes",
            "on",
        }
    else:
        auto_commit = bool(auto_commit_setting)

    allow_committed_lookup = offset_mode != "resume"
    committed_skip_message: Optional[str] = None
    if offset_mode == "resume":
        fallback_raw = consumer_config.get("auto.offset.reset")
        if isinstance(fallback_raw, str):
            fallback_value = fallback_raw.strip().lower()
        elif fallback_raw is None:
            fallback_value = "latest"
        else:
            fallback_value = str(fallback_raw).strip().lower() or "latest"

        if not fallback_value:
            fallback_value = "latest"

        if fallback_value != "latest":
            allow_committed_lookup = False
            committed_skip_message = (
                "Kafka consumer resume request will skip committed offsets because "
                f"auto.offset.reset is configured as {fallback_raw!r}."
            )
        elif not auto_commit:
            allow_committed_lookup = False
            committed_skip_message = (
                "Kafka consumer resume request will skip committed offsets because "
                "enable.auto.commit is disabled."
            )
        else:
            allow_committed_lookup = True

    if committed_skip_message:
        _log_consumer_warning(committed_skip_message)

    try:
        resume_offsets = _initialise_consumer_assignment(
            consumer,
            topic,
            partitions,
            offset_mode=offset_mode,
            resume_state=resume_state if offset_mode == "resume" else None,
            allow_committed_lookup=allow_committed_lookup,
        )
    except RuntimeError as exc:
        close_fn = getattr(consumer, "close", None)
        if callable(close_fn):
            with suppress(Exception):
                close_fn()
        return jsonify(error=str(exc)), 502

    subscription = SubscriptionState(
        subscription_id=subscription_id,
        topic=topic,
        subject=subject or None,
        schema_id=schema_entry.schema_id,
        partition=partition_value,
        key=key_text,
        version=schema_entry.version,
        kind=load_result.kind,
        fields=load_result.fields,
        flattened_schema=load_result.flattened_schema,
        ast=load_result.ast,
        metadata=enriched_metadata,
        offset_mode=offset_mode,
        auto_commit=auto_commit,
        consumer=consumer,
        resume_offsets=resume_offsets,
    )

    SUBSCRIPTIONS.set(subscription_id, subscription)

    return jsonify(
        status="subscribed",
        subscription=subscription_id,
        topic=topic,
        subject=subject,
        schema_id=schema_entry.schema_id,
        partition=partition_value,
        key=key_text,
        offset_mode=offset_mode,
        group_id=(
            resolved_group_id.strip() if isinstance(resolved_group_id, str) else None
        ),
        schema=_build_schema_payload(subscription),
        msgNotifiedToJS=False,
    )


@kafka_consumer.post("/api/unsubscribe")
def api_unsubscribe():
    payload = request.get_json(force=True, silent=False)
    try:
        subscription_id = _extract_subscription_id(payload)
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    removed = SUBSCRIPTIONS.remove(subscription_id)
    _close_subscription(removed)
    response: Dict[str, Any] = {
        "status": "unsubscribed",
        "subscription": subscription_id,
        "msgNotifiedToJS": False,
    }
    if removed is not None:
        response.update(
            {
                "topic": removed.topic,
                "subject": removed.subject,
            }
        )
    return jsonify(response)


@kafka_consumer.post("/api/next")
def api_next():
    payload = request.get_json(force=True, silent=False)
    try:
        subscription_id = _extract_subscription_id(payload)
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    subscription = SUBSCRIPTIONS.get(subscription_id)
    if subscription is None:
        return jsonify(error="No active subscription."), 404

    requested_topic = (payload.get("topic") or "").strip()
    if requested_topic and requested_topic != subscription.topic:
        return jsonify(error="Subscription is attached to a different topic."), 409

    commit_required = (
        not subscription.auto_commit
    ) or subscription.offset_mode == "resume"

    message_entry, error_response = _buffer_next_message(
        subscription, commit_required=commit_required
    )
    if error_response is not None:
        return error_response
    if message_entry is None:
        return jsonify(
            status="empty",
            subscription=subscription_id,
            topic=subscription.topic,
            subject=subscription.subject or "",
            schema_id=subscription.schema_id,
            msgNotifiedToJS=subscription.message_notified,
        )

    commit_on_delivery = _should_commit_message(message_entry)

    if commit_required and commit_on_delivery:
        try:
            _commit_subscription_message(subscription, message_entry)
        except RuntimeError as exc:
            return _build_commit_error_response(exc)

    if commit_on_delivery:
        _record_subscription_progress(subscription, message_entry)

    payload_body = message_entry.get("payload")
    if not isinstance(payload_body, dict):
        payload_body = {"value": payload_body}

    transport_info = None
    if isinstance(payload_body.get("transport"), dict):
        transport_info = payload_body.get("transport")
    elif isinstance(message_entry.get("transport"), dict):
        transport_info = message_entry.get("transport")
    else:
        candidate_transport: Dict[str, Any] = {}
        topic_value = message_entry.get("topic") or subscription.topic
        if isinstance(topic_value, str) and topic_value:
            candidate_transport["topic"] = topic_value
        partition_value = message_entry.get("partition")
        if isinstance(partition_value, int):
            candidate_transport["partition"] = partition_value
        if candidate_transport:
            transport_info = candidate_transport

    headers_info = None
    if isinstance(payload_body.get("headers"), dict):
        headers_info = payload_body.get("headers")
    elif isinstance(message_entry.get("headers"), dict):
        headers_info = message_entry.get("headers")

    response_metadata = dict(subscription.metadata)
    if isinstance(transport_info, dict):
        for key, value in transport_info.items():
            if value not in (None, ""):
                response_metadata[key] = value

    message_metadata = message_entry.get("metadata")
    if isinstance(message_metadata, dict):
        transport_meta = message_metadata.get("transport")
        for key, value in message_metadata.items():
            if key == "transport":
                continue
            response_metadata[key] = value
        if isinstance(transport_meta, dict):
            for key, value in transport_meta.items():
                if value not in (None, ""):
                    response_metadata[key] = value

    instance_payload = payload_body.get("instance")
    if not isinstance(instance_payload, dict):
        instance_payload = None

    sanitized_instance = json_safe_data(instance_payload)
    payload_body = json_safe_data(payload_body)
    headers_info = json_safe_data(headers_info)
    transport_info = json_safe_data(transport_info)
    response_metadata = json_safe_data(response_metadata)

    message_id = message_entry.get("id")
    if not isinstance(message_id, int) and isinstance(message_entry.get("offset"), int):
        message_id = message_entry.get("offset")

    return jsonify(
        status="ok",
        subscription=subscription_id,
        topic=subscription.topic,
        subject=subscription.subject or "",
        schema_id=subscription.schema_id,
        partition=subscription.partition,
        key=subscription.key,
        schema=_build_schema_payload(subscription),
        metadata=response_metadata,
        message_id=message_id,
        payload=payload_body,
        headers=headers_info,
        transport=transport_info,
        validated_instance=sanitized_instance,
        msgNotifiedToJS=subscription.message_notified,
    )


@kafka_consumer.post("/api/consume")
def api_consume():
    payload = request.get_json(force=True, silent=False)
    subject = (payload.get("subject") or "").strip()
    schema_id_value = payload.get("schema_id")
    if schema_id_value in (None, ""):
        alt_schema_id = payload.get("schemaId")
        if alt_schema_id not in (None, ""):
            schema_id_value = alt_schema_id

    schema_id: Optional[int] = None
    if schema_id_value not in (None, ""):
        try:
            schema_id = int(schema_id_value)
        except (TypeError, ValueError):
            return jsonify(error="schema_id must be a positive integer."), 400

    if not subject and schema_id is None:
        return jsonify(error="Provide a registry subject or schema_id."), 400

    record = payload.get("instance") or {}
    version = payload.get("version")

    try:
        result = workflow.consume(
            record,
            schema_id=schema_id,
            subject=subject or None,
            version=version,
            topic=(payload.get("topic") or "").strip() or None,
        )
    except (FetchError, SchemaProcessingError) as exc:
        return jsonify(error=str(exc)), 400
    except FieldValidationError as exc:
        return jsonify(error=str(exc)), 400
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

    return jsonify(json_safe_data(result))
