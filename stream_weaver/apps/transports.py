"""Transport helpers for the producer/consumer sample apps."""

from __future__ import annotations

import json
import logging
import re
import threading
import time
import sys
from typing import (
    Any,
    Callable,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
)

try:  # pragma: no cover - optional dependency
    from confluent_kafka import Producer as ConfluentProducer  # type: ignore
except (ImportError, SyntaxError):  # pragma: no cover - optional dependency
    ConfluentProducer = None  # type: ignore[assignment]

from stream_weaver.core.sw_server_core import (
    TopicsDictionary,
    get_kafka_client_properties,
)

LOGGER = logging.getLogger(__name__)

_CONFLUENT_UNAVAILABLE_MESSAGE = (
    "Kafka transport disabled: confluent-kafka producer unavailable."
)


def _get_confluent_producer_class() -> Any | None:
    module = sys.modules.get("confluent_kafka")
    if module is not None:
        producer_cls = getattr(module, "Producer", None)
        if producer_cls is not None:
            return producer_cls
    return ConfluentProducer


class KafkaTransport:
    """Thin wrapper around a Kafka producer implementation."""

    def __init__(
        self,
        *,
        env: Mapping[str, str] | None = None,
        producer_factory: Callable[[Mapping[str, Any]], Any] | None = None,
        delivery_timeout: float = 5.0,
    ) -> None:
        self._env = dict(env) if isinstance(env, Mapping) else None
        self._producer_factory = producer_factory or self._create_default_producer
        self._delivery_timeout = max(0.5, float(delivery_timeout))
        self._producer_lock = threading.RLock()
        self._load_error: Optional[str] = None
        self._external_factory_provided = producer_factory is not None
        self._startup_config_key: Optional[Tuple[Tuple[str, str], ...]] = None
        self._startup_producer: Any | None = None
        self._initialise_startup_producer()

    # ------------------------------------------------------------------
    # Configuration helpers
    # ------------------------------------------------------------------
    def _build_producer_config(
        self,
        client_properties: Mapping[str, str] | None,
        *,
        include_consumer_tuning: bool = False,  # noqa: ARG002 - retained for API
    ) -> Optional[Dict[str, str]]:
        properties = client_properties or get_kafka_client_properties()
        if properties is None:
            return None

        if not isinstance(properties, Mapping):
            raise TypeError("Kafka client properties must be a mapping.")

        config: Dict[str, str] = {}
        for key, value in properties.items():
            if value in (None, ""):
                continue
            if not isinstance(key, str):
                raise TypeError("Kafka client property keys must be strings.")
            config[key] = value if isinstance(value, str) else str(value)

        bootstrap = config.get("bootstrap.servers")
        if not bootstrap:
            return None

        jaas = config.get("sasl.jaas.config")
        if jaas:
            username, password = self._parse_jaas_credentials(jaas)
            if username and not config.get("sasl.username"):
                config["sasl.username"] = username
            if password and not config.get("sasl.password"):
                config["sasl.password"] = password

        return config

    def _record_client_property_error(self, exc: Exception, *, context: str) -> str:
        """Store and log configuration issues affecting Kafka access."""

        details = str(exc).strip() or exc.__class__.__name__
        message = f"Invalid Kafka client configuration: {details}"
        self._load_error = message
        LOGGER.info(
            "Kafka %s skipped due to invalid client properties (%s)",
            context,
            exc.__class__.__name__,
        )
        LOGGER.debug("Kafka client properties error during %s", context, exc_info=True)
        return message

    def _initialise_startup_producer(self) -> None:
        """Attempt to create a producer during initialisation."""

        if self._startup_producer is not None or self._external_factory_provided:
            return

        try:
            client_properties = get_kafka_client_properties()
        except Exception:  # pragma: no cover - defensive
            LOGGER.debug(
                "Failed to read Kafka client properties during startup", exc_info=True
            )
            return

        try:
            config = self._build_producer_config(client_properties)
        except (TypeError, ValueError, KeyError, AttributeError) as exc:
            message = self._record_client_property_error(exc, context="startup")
            raise RuntimeError(message) from exc

        if not config:
            return

        config_key = tuple(sorted((k, v) for k, v in config.items()))
        self._startup_config_key = config_key

        producer_cls = _get_confluent_producer_class()
        if producer_cls is None:
            self._load_error = _CONFLUENT_UNAVAILABLE_MESSAGE
            LOGGER.debug(
                "confluent-kafka is unavailable; skipping eager producer initialisation"
            )
            return

        try:
            producer = producer_cls(dict(config))
        except Exception as exc:
            message = (
                "Kafka producer initialisation failed during startup: "
                f"{str(exc).strip() or exc.__class__.__name__}"
            )
            self._load_error = message
            raise RuntimeError(message) from exc

        self._startup_producer = producer

    @staticmethod
    def _parse_jaas_credentials(text: str) -> Tuple[Optional[str], Optional[str]]:
        username: Optional[str] = None
        password: Optional[str] = None
        username_match = re.search(r"username\s*=\s*\"([^\"]*)\"", text)
        if username_match:
            username = username_match.group(1)
        password_match = re.search(r"password\s*=\s*\"([^\"]*)\"", text)
        if password_match:
            password = password_match.group(1)
        return username, password

    def fetch_topic_partitions(
        self,
        topics: Iterable[str] | None = None,
        *,
        client_properties: Mapping[str, str] | None = None,
    ) -> Dict[str, int]:
        """Return partition counts for the provided topics when available."""

        # ``client_properties`` is accepted for backwards compatibility but is no
        # longer used now that topic metadata is sourced from
        # :class:`TopicsDictionary`.
        _ = client_properties

        fetch_all = topics is None
        cleaned: List[str] = []
        seen: set[str] = set()

        if topics is not None:
            for entry in topics:
                if not isinstance(entry, str):
                    continue
                candidate = entry.strip()
                if not candidate or candidate in seen:
                    continue
                cleaned.append(candidate)
                seen.add(candidate)

        partition_counts: Dict[str, int] = {}

        if fetch_all:
            for topic_entry in TopicsDictionary.get_all():
                partition_counts[topic_entry.topic_name] = topic_entry.partitions_count
            return partition_counts

        for topic_name in cleaned:
            try:
                partition_counts[topic_name] = (
                    TopicsDictionary.get_topic_partitions_count_by_name(topic_name)
                )
            except KeyError:
                continue

        return partition_counts

    def _get_producer(self, config: Mapping[str, str]) -> Any:
        key = tuple(sorted((k, v) for k, v in config.items()))
        with self._producer_lock:
            if self._startup_config_key == key and self._startup_producer is not None:
                return self._startup_producer

            try:
                producer = self._producer_factory(dict(config))
            except Exception as exc:  # pragma: no cover - defensive
                message = (
                    "Kafka producer initialisation failed during send: "
                    f"{str(exc).strip() or exc.__class__.__name__}"
                )
                self._load_error = message
                LOGGER.debug("Kafka producer factory failed", exc_info=True)
                raise RuntimeError(message) from exc

            return producer

    def ensure_startup_producer(self) -> None:
        """Re-run startup initialisation when required."""

        if self._startup_producer is not None or self._external_factory_provided:
            return

        self._initialise_startup_producer()

        if self._startup_producer is None and self._startup_config_key is not None:
            raise RuntimeError(self._load_error or "Kafka producer unavailable.")

    @staticmethod
    def _create_default_producer(config: Mapping[str, Any]) -> Any:
        producer_cls = _get_confluent_producer_class()
        if producer_cls is None:  # pragma: no cover - optional dependency
            raise RuntimeError(_CONFLUENT_UNAVAILABLE_MESSAGE)

        return producer_cls(dict(config))

    # ------------------------------------------------------------------
    # Delivery helpers
    # ------------------------------------------------------------------
    def send(
        self,
        record: Mapping[str, Any],
        *,
        client_properties: Mapping[str, str] | None = None,
        topic: Optional[str] = None,
        topic_id: Any = None,
        partition: Any = None,
        key: Any = None,
        session_id: Optional[str] = None,
        payload: bytes | bytearray | memoryview | str | None = None,
        mimetype: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        base_ack: Dict[str, Any] = {}
        if session_id:
            base_ack["session"] = session_id

        resolved_topic: Optional[str] = None
        resolved_topic_id: Optional[int] = None

        if topic_id not in (None, ""):
            try:
                resolved_topic_id = int(topic_id)
            except (TypeError, ValueError):
                base_ack.update(
                    {
                        "status": "skipped",
                        "reason": "Kafka topic identifier must be an integer.",
                    }
                )
                return base_ack

        if isinstance(topic, str):
            candidate = topic.strip()
            if candidate:
                resolved_topic = candidate

        if resolved_topic_id is not None:
            base_ack["topic_id"] = resolved_topic_id
        if resolved_topic:
            base_ack["topic"] = resolved_topic

        try:
            config = self._build_producer_config(client_properties)
        except (TypeError, ValueError, KeyError, AttributeError) as exc:
            reason = self._record_client_property_error(exc, context="produce request")
            base_ack.update({"status": "skipped", "reason": reason})
            return base_ack

        if not config:
            if resolved_topic:
                base_ack["topic"] = resolved_topic
            base_ack.update(
                {
                    "status": "skipped",
                    "reason": "Kafka bootstrap servers not configured.",
                }
            )
            return base_ack

        if not resolved_topic:
            base_ack.update(
                {
                    "status": "skipped",
                    "reason": "Kafka topic not provided.",
                }
            )
            return base_ack

        try:
            producer = self._get_producer(config)
        except RuntimeError as exc:
            base_ack.update({"status": "skipped", "reason": str(exc)})
            return base_ack

        if producer is None:
            base_ack.update(
                {
                    "status": "skipped",
                    "reason": self._load_error or "Kafka producer unavailable.",
                }
            )
            return base_ack

        headers = self._normalise_headers(record)
        partition_value = self._coerce_partition(partition)
        key_bytes = self._coerce_key(key)
        payload_bytes = self._coerce_payload(payload, record)

        delivery = self._dispatch(
            producer,
            topic=resolved_topic,
            value=payload_bytes,
            headers=headers,
            partition=partition_value,
            key=key_bytes,
        )

        delivery.setdefault("topic", resolved_topic)
        if resolved_topic_id is not None:
            delivery.setdefault("topic_id", resolved_topic_id)
        if partition_value is not None and delivery.get("partition") is None:
            delivery["partition"] = partition_value
        if session_id:
            delivery.setdefault("session", session_id)
        if mimetype and isinstance(mimetype, str):
            delivery.setdefault("mimetype", mimetype)
        return delivery

    def _coerce_payload(
        self,
        payload: bytes | bytearray | memoryview | str | None,
        record: Mapping[str, Any],
    ) -> bytes:
        if isinstance(payload, (bytes, bytearray, memoryview)):
            return bytes(payload)
        if isinstance(payload, str):
            return payload.encode("utf-8")
        return self._serialise(record)

    @staticmethod
    def _serialise(record: Mapping[str, Any]) -> bytes:
        if isinstance(record, Mapping):
            existing = record.get("payload")
            if isinstance(existing, (bytes, bytearray, memoryview)):
                return bytes(existing)
            if isinstance(existing, str):
                return existing.encode("utf-8")

        def _default(value: Any) -> Any:
            if isinstance(value, (bytes, bytearray)):
                return value.decode("utf-8", errors="replace")
            return str(value)

        return json.dumps(record, default=_default, ensure_ascii=False).encode("utf-8")

    @staticmethod
    def _normalise_headers(
        record: Mapping[str, Any],
    ) -> List[Tuple[str, Optional[bytes]]]:
        headers_container = (
            record.get("headers") if isinstance(record, Mapping) else None
        )
        kafka_headers: Mapping[str, Any] = {}
        if isinstance(headers_container, Mapping):
            candidate = headers_container.get("kafka")
            if isinstance(candidate, Mapping):
                kafka_headers = candidate

        normalised: List[Tuple[str, Optional[bytes]]] = []
        for key, value in kafka_headers.items():
            if not isinstance(key, str):
                continue
            if value is None:
                normalised.append((key, None))
                continue
            if isinstance(value, bytes):
                normalised.append((key, value))
                continue
            if isinstance(value, str):
                normalised.append((key, value.encode("utf-8")))
                continue
            try:
                serialised = json.dumps(value, separators=(",", ":"))
            except (TypeError, ValueError):
                serialised = str(value)
            normalised.append((key, serialised.encode("utf-8")))
        return normalised

    @staticmethod
    def _coerce_partition(value: Any) -> Optional[int]:
        if value in (None, ""):
            return None
        try:
            partition = int(value)
        except (TypeError, ValueError):
            return None
        if partition < 0:
            return None
        return partition

    @staticmethod
    def _coerce_key(value: Any) -> Optional[bytes]:
        if value in (None, ""):
            return None
        if isinstance(value, bytes):
            return value
        if isinstance(value, bytearray):
            return bytes(value)
        return str(value).encode("utf-8")

    def _dispatch(
        self,
        producer: Any,
        *,
        topic: str,
        value: bytes,
        headers: Sequence[Tuple[str, Optional[bytes]]],
        partition: Optional[int],
        key: Optional[bytes],
    ) -> Dict[str, Any]:
        if not hasattr(producer, "produce"):
            return {
                "status": "skipped",
                "reason": "Unsupported Kafka producer implementation.",
                "topic": topic,
                "partition": partition,
            }

        return self._dispatch_confluent(
            producer,
            topic=topic,
            value=value,
            headers=headers,
            partition=partition,
            key=key,
        )

    def _dispatch_confluent(
        self,
        producer: Any,
        *,
        topic: str,
        value: bytes,
        headers: Sequence[Tuple[str, Optional[bytes]]],
        partition: Optional[int],
        key: Optional[bytes],
    ) -> Dict[str, Any]:
        delivery_event = threading.Event()
        result: Dict[str, Any] = {"status": "pending"}

        def callback(err: Any, message: Any) -> None:
            nonlocal result
            if err is not None:
                result = {
                    "status": "error",
                    "reason": str(err),
                    "topic": getattr(message, "topic", lambda: topic)(),
                    "partition": getattr(message, "partition", lambda: partition)(),
                }
            else:
                ack_topic = getattr(message, "topic", lambda: topic)()
                ack_partition = getattr(message, "partition", lambda: partition)()
                ack_offset = getattr(message, "offset", lambda: None)()
                result = {
                    "status": "delivered",
                    "topic": ack_topic,
                    "partition": ack_partition,
                    "offset": ack_offset,
                }
                timestamp_accessor = getattr(message, "timestamp", None)
                if callable(timestamp_accessor):
                    try:
                        timestamp_info = timestamp_accessor()
                    except Exception:  # pragma: no cover - defensive
                        timestamp_info = None
                    if isinstance(timestamp_info, tuple) and len(timestamp_info) == 2:
                        _, ts_value = timestamp_info
                        result["timestamp"] = ts_value
            delivery_event.set()

        produce_kwargs: Dict[str, Any] = {"topic": topic, "value": value}
        if headers:
            produce_kwargs["headers"] = list(headers)
        if partition is not None:
            produce_kwargs["partition"] = partition
        if key is not None:
            produce_kwargs["key"] = key

        try:
            produce_kwargs["on_delivery"] = callback
            producer.produce(**produce_kwargs)
        except TypeError:
            produce_kwargs.pop("on_delivery", None)
            produce_kwargs["callback"] = callback
            producer.produce(**produce_kwargs)
        except Exception as exc:  # pragma: no cover - defensive
            return {
                "status": "error",
                "reason": str(exc),
                "topic": topic,
                "partition": partition,
            }

        poll = getattr(producer, "poll", None)
        deadline = time.monotonic() + self._delivery_timeout
        if callable(poll):
            while not delivery_event.is_set():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                wait_for = max(0.0, min(0.2, remaining))
                try:
                    poll(wait_for)
                except TypeError:
                    try:
                        poll()
                    except Exception:  # pragma: no cover - defensive
                        LOGGER.debug("Kafka producer poll failed", exc_info=True)
                        break
                except Exception:  # pragma: no cover - defensive
                    LOGGER.debug("Kafka producer poll failed", exc_info=True)
                    break

        if not delivery_event.is_set():
            remaining = max(0.0, deadline - time.monotonic())
            if remaining > 0:
                delivery_event.wait(remaining)

        flush = getattr(producer, "flush", None)
        flush_timeout = 0.0 if delivery_event.is_set() else self._delivery_timeout
        if callable(flush):
            try:
                flush(flush_timeout)
            except TypeError:
                try:
                    flush()
                except Exception:  # pragma: no cover - defensive
                    LOGGER.debug("Kafka producer flush failed", exc_info=True)
            except Exception:  # pragma: no cover - defensive
                LOGGER.debug("Kafka producer flush failed", exc_info=True)

        if result.get("status") == "pending" and not delivery_event.is_set():
            result = {
                "status": "timeout",
                "topic": topic,
                "partition": partition,
            }

        return result


KAFKA_TRANSPORT = KafkaTransport()
