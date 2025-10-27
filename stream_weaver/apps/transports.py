"""Transport helpers for the producer/consumer sample apps."""

from __future__ import annotations

import json
import logging
import os
import re
import threading
import time
from dataclasses import dataclass, field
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

from stream_weaver.core.sw_server_core import (
    TopicsDictionary,
    get_kafka_client_properties,
)

_KAFKA_PYTHON_UNAVAILABLE_MESSAGE = (
    "Kafka python backend could not be loaded. Install confluent-kafka "
    "or a kafka-python distribution compatible with this Python version."
)

LOGGER = logging.getLogger(__name__)


@dataclass
class InMemoryTransport:
    """Stores messages that would otherwise be handed off to Kafka."""

    messages: List[Dict[str, Any]] = field(default_factory=list)

    def send(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        message_id = len(self.messages) + 1
        record = {"id": message_id, "payload": payload}
        self.messages.append(record)
        return {"message_id": message_id, "stored": len(self.messages)}

    def drain(self) -> List[Dict[str, Any]]:
        drained = list(self.messages)
        self.messages.clear()
        return drained


class KafkaTransport:
    """Thin wrapper around a Kafka producer implementation."""

    _ENV_KEY_MAP: Mapping[str, str] = {
        "bootstrap.servers": "STREAM_WEAVER_KAFKA_BOOTSTRAP_SERVERS",
        "security.protocol": "STREAM_WEAVER_KAFKA_SECURITY_PROTOCOL",
        "sasl.mechanism": "STREAM_WEAVER_KAFKA_SASL_MECHANISM",
        "sasl.mechanisms": "STREAM_WEAVER_KAFKA_SASL_MECHANISMS",
        "sasl.username": "STREAM_WEAVER_KAFKA_SASL_USERNAME",
        "sasl.password": "STREAM_WEAVER_KAFKA_SASL_PASSWORD",
        "sasl.jaas.config": "STREAM_WEAVER_KAFKA_SASL_JAAS_CONFIG",
        "sasl.kerberos.keytab": "STREAM_WEAVER_KAFKA_SASL_KERBEROS_KEYTAB",
        "sasl.kerberos.principal": "STREAM_WEAVER_KAFKA_SASL_KERBEROS_PRINCIPAL",
        "sasl.kerberos.service.name": "STREAM_WEAVER_KAFKA_SASL_KERBEROS_SERVICE_NAME",
        "sasl.kerberos.kinit.cmd": "STREAM_WEAVER_KAFKA_SASL_KERBEROS_KINIT_CMD",
        "sasl.kerberos.min.time.before.relogin": "STREAM_WEAVER_KAFKA_SASL_KERBEROS_MIN_TIME_BEFORE_RELOGIN",
        "client.id": "STREAM_WEAVER_KAFKA_CLIENT_ID",
        "ssl.ca.location": "STREAM_WEAVER_KAFKA_SSL_CA_LOCATION",
        "ssl.endpoint.identification.algorithm": "STREAM_WEAVER_KAFKA_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM",
    }

    def __init__(
        self,
        *,
        env: Mapping[str, str] | None = None,
        producer_factory: Callable[[Mapping[str, Any]], Any] | None = None,
        delivery_timeout: float = 5.0,
    ) -> None:
        self._env = env or os.environ
        self._producer_factory = producer_factory
        self._delivery_timeout = max(0.5, float(delivery_timeout))
        self._producer_cache: Dict[Tuple[Tuple[str, str], ...], Any] = {}
        self._producer_lock = threading.RLock()
        self._backend_name: Optional[str] = None
        self._load_error: Optional[str] = None
        self._external_factory_provided = producer_factory is not None
        self._startup_config_key: Optional[Tuple[Tuple[str, str], ...]] = None
        self._startup_producer: Any | None = None
        self._startup_initialised = False

        # Surface missing optional dependencies early so they can be reported in
        # the UI before any Kafka-specific endpoints are exercised. This keeps
        # startup behaviour predictable even when kafka-python is incompatible
        # with the running interpreter.
        self.perform_startup_check()
        self._initialise_startup_producer()

    # ------------------------------------------------------------------
    # Startup helpers
    # ------------------------------------------------------------------
    def perform_startup_check(self) -> None:
        """Eagerly load optional Kafka backends to expose import failures."""

        if self._producer_factory is None:
            self._load_default_factory()

    # ------------------------------------------------------------------
    # Configuration helpers
    # ------------------------------------------------------------------
    def _build_producer_config(
        self,
        client_properties: Mapping[str, str] | None,
        *,
        include_consumer_tuning: bool = False,
    ) -> Optional[Dict[str, str]]:
        properties = dict(client_properties or {})
        config: Dict[str, str] = {}
        env_overrides: set[str] = set()
        property_overrides: set[str] = set()

        for key, env_key in self._ENV_KEY_MAP.items():
            value = properties.get(key)
            if value is not None:
                value_str = str(value).strip()
                if value_str:
                    config[key] = value_str
                    property_overrides.add(key)
                    continue

            env_value = self._env.get(env_key)
            if env_value in (None, ""):
                continue

            config[key] = str(env_value).strip()
            env_overrides.add(key)

        alias_pairs = (("sasl.mechanism", "sasl.mechanisms"),)
        for primary, alias in alias_pairs:
            primary_value = config.get(primary)
            alias_value = config.get(alias)
            primary_from_props = primary in property_overrides
            alias_from_props = alias in property_overrides

            if alias_from_props and alias_value is not None:
                config[primary] = alias_value
                property_overrides.add(primary)
                continue

            if primary_from_props and primary_value is not None:
                config[alias] = primary_value
                property_overrides.add(alias)
                continue

            if primary_value is not None and alias_value is None:
                config[alias] = primary_value
            elif alias_value is not None and primary_value is None:
                config[primary] = alias_value

        if include_consumer_tuning:
            passthrough_keys = (
                "session.timeout.ms",
                "heartbeat.interval.ms",
                "max.poll.interval.ms",
                "max.poll.records",
            )
            for key in passthrough_keys:
                if key in properties and properties[key] is not None:
                    value_str = str(properties[key]).strip()
                    if value_str:
                        config[key] = value_str
                        property_overrides.add(key)

        protocol_raw = config.get("security.protocol")
        protocol = str(protocol_raw).strip().upper() if protocol_raw is not None else ""
        mechanism_raw = config.get("sasl.mechanisms") or config.get("sasl.mechanism")
        mechanism = (
            str(mechanism_raw).strip().upper() if mechanism_raw is not None else ""
        )

        if "SASL" not in protocol or (
            mechanism and mechanism not in {"GSSAPI", "KERBEROS"}
        ):
            for key in list(config):
                if key.startswith("sasl.kerberos.") and key in env_overrides:
                    config.pop(key, None)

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

        if self._startup_initialised:
            return

        self._startup_initialised = True

        if self._external_factory_provided:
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

        try:  # pragma: no cover - import guarded for optional dependency
            from confluent_kafka import Producer as ConfluentProducer  # type: ignore
        except ImportError:
            LOGGER.debug(
                "confluent-kafka is unavailable; skipping eager producer initialisation"
            )
            return

        try:
            producer = ConfluentProducer(dict(config))
        except Exception as exc:
            message = (
                "Kafka producer initialisation failed during startup: "
                f"{str(exc).strip() or exc.__class__.__name__}"
            )
            self._load_error = message
            raise RuntimeError(message) from exc

        self._backend_name = "confluent-kafka"
        self._startup_producer = producer
        self._producer_cache[config_key] = producer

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

    def _resolve_topic_reference(
        self, topic: Optional[str], topic_id: Any
    ) -> Tuple[Optional[str], Optional[int], Optional[str]]:
        if topic_id not in (None, ""):
            try:
                topic_identifier = int(topic_id)
            except (TypeError, ValueError):
                return None, None, "Kafka topic identifier must be an integer."
            try:
                topic_entry = TopicsDictionary.get_topic(topic_identifier)
            except KeyError:
                return None, None, "Kafka topic identifier was not recognised."
            return topic_entry.topic_name, topic_entry.id, None

        if isinstance(topic, str):
            candidate = topic.strip()
            if candidate:
                try:
                    topic_identifier = TopicsDictionary.get_topic_id(candidate)
                    topic_entry = TopicsDictionary.get_topic(topic_identifier)
                    return topic_entry.topic_name, topic_entry.id, None
                except KeyError:
                    return candidate, None, None

        return None, None, None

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

    def _get_producer(self, config: Mapping[str, str]) -> Any | None:
        key = tuple(sorted((k, v) for k, v in config.items()))
        with self._producer_lock:
            if self._startup_config_key == key and self._startup_producer is not None:
                return self._startup_producer

            producer = self._producer_cache.get(key)
            if producer is not None:
                return producer

            factory = self._producer_factory or self._load_default_factory()
            if factory is None:
                return None

            try:
                producer = factory(dict(config))
            except Exception as exc:  # pragma: no cover - defensive
                message = (
                    "Kafka producer initialisation failed during send: "
                    f"{str(exc).strip() or exc.__class__.__name__}"
                )
                self._load_error = message
                LOGGER.debug("Kafka producer factory failed", exc_info=True)
                raise RuntimeError(message) from exc

            self._producer_cache[key] = producer
            return producer

    def ensure_startup_producer(self) -> None:
        """Re-run startup initialisation when required."""

        if self._startup_producer is not None or self._external_factory_provided:
            return

        if not self._startup_initialised:
            self._initialise_startup_producer()

        if self._startup_producer is None and self._startup_config_key is not None:
            raise RuntimeError(self._load_error or "Kafka producer unavailable.")

    def _load_default_factory(self) -> Callable[[Mapping[str, Any]], Any] | None:
        if self._producer_factory is not None:
            return self._producer_factory

        kafka_error: BaseException | None = None
        try:  # pragma: no cover - optional dependency
            from kafka import KafkaProducer as KafkaPythonProducer  # type: ignore

            def factory(config: Mapping[str, Any]) -> Any:
                self._backend_name = "kafka-python"
                kwargs = self._translate_for_kafka_python(config)
                return KafkaPythonProducer(**kwargs)

            self._producer_factory = factory
            return factory
        except SyntaxError as exc:  # pragma: no cover - optional dependency
            self._load_error = _KAFKA_PYTHON_UNAVAILABLE_MESSAGE
            LOGGER.info(
                "Kafka transport disabled: no producer backend available (%s)",
                exc.__class__.__name__,
            )
            return None
        except ImportError as exc:  # pragma: no cover - optional dependency
            kafka_error = exc

        try:  # pragma: no cover - import guarded for optional dependency
            from confluent_kafka import Producer as ConfluentProducer  # type: ignore

            def factory(config: Mapping[str, Any]) -> Any:
                self._backend_name = "confluent-kafka"
                return ConfluentProducer(dict(config))

            self._producer_factory = factory
            return factory
        except (
            ImportError,
            SyntaxError,
        ) as exc:  # pragma: no cover - optional dependency
            failure = exc if kafka_error is None else kafka_error
            self._load_error = _KAFKA_PYTHON_UNAVAILABLE_MESSAGE
            LOGGER.info(
                "Kafka transport disabled: no producer backend available (%s)",
                failure.__class__.__name__,
            )
            return None

    @staticmethod
    def _translate_for_kafka_python(config: Mapping[str, Any]) -> Dict[str, Any]:
        kwargs: Dict[str, Any] = {}
        if config.get("bootstrap.servers"):
            kwargs["bootstrap_servers"] = config["bootstrap.servers"]
        if config.get("security.protocol"):
            kwargs["security_protocol"] = config["security.protocol"]
        mechanism = config.get("sasl.mechanisms") or config.get("sasl.mechanism")
        if mechanism:
            kwargs["sasl_mechanism"] = mechanism
        if config.get("sasl.username"):
            kwargs["sasl_plain_username"] = config["sasl.username"]
        if config.get("sasl.password"):
            kwargs["sasl_plain_password"] = config["sasl.password"]
        if config.get("ssl.ca.location"):
            kwargs["ssl_cafile"] = config["ssl.ca.location"]
        if config.get("client.id"):
            kwargs["client_id"] = config["client.id"]
        return kwargs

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
        subject: Optional[str] = None,
        session_id: Optional[str] = None,
        payload: bytes | bytearray | memoryview | str | None = None,
        mimetype: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        base_ack: Dict[str, Any] = {}
        if session_id:
            base_ack["session"] = session_id

        resolved_topic, resolved_topic_id, topic_error = self._resolve_topic_reference(
            topic, topic_id
        )

        if resolved_topic_id is not None:
            base_ack["topic_id"] = resolved_topic_id
        if resolved_topic:
            base_ack["topic"] = resolved_topic

        if topic_error:
            base_ack.update({"status": "skipped", "reason": topic_error})
            return base_ack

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
        if self._backend_name:
            delivery.setdefault("backend", self._backend_name)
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
        if hasattr(producer, "produce"):
            return self._dispatch_confluent(
                producer,
                topic=topic,
                value=value,
                headers=headers,
                partition=partition,
                key=key,
            )
        if hasattr(producer, "send"):
            return self._dispatch_kafka_python(
                producer,
                topic=topic,
                value=value,
                headers=headers,
                partition=partition,
                key=key,
            )
        return {
            "status": "skipped",
            "reason": "Unsupported Kafka producer implementation.",
            "topic": topic,
            "partition": partition,
        }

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

    def _dispatch_kafka_python(
        self,
        producer: Any,
        *,
        topic: str,
        value: bytes,
        headers: Sequence[Tuple[str, Optional[bytes]]],
        partition: Optional[int],
        key: Optional[bytes],
    ) -> Dict[str, Any]:
        send_kwargs: Dict[str, Any] = {"value": value}
        if headers:
            send_kwargs["headers"] = list(headers)
        if partition is not None:
            send_kwargs["partition"] = partition
        if key is not None:
            send_kwargs["key"] = key

        try:
            future = producer.send(topic, **send_kwargs)
        except Exception as exc:  # pragma: no cover - defensive
            return {
                "status": "error",
                "reason": str(exc),
                "topic": topic,
                "partition": partition,
            }

        try:
            metadata = future.get(timeout=self._delivery_timeout)
        except Exception as exc:  # pragma: no cover - defensive
            return {
                "status": "error",
                "reason": str(exc),
                "topic": topic,
                "partition": partition,
            }

        topic_accessor = getattr(metadata, "topic", None)
        partition_accessor = getattr(metadata, "partition", None)
        offset_accessor = getattr(metadata, "offset", None)
        timestamp_accessor = getattr(metadata, "timestamp", None)

        ack_topic = topic_accessor() if callable(topic_accessor) else topic
        ack_partition = (
            partition_accessor() if callable(partition_accessor) else partition
        )
        ack_offset = offset_accessor() if callable(offset_accessor) else None

        result: Dict[str, Any] = {
            "status": "delivered",
            "topic": ack_topic,
            "partition": ack_partition,
            "offset": ack_offset,
        }

        if callable(timestamp_accessor):
            try:
                result["timestamp"] = timestamp_accessor()
            except Exception:  # pragma: no cover - defensive
                LOGGER.debug(
                    "Kafka metadata timestamp extraction failed", exc_info=True
                )

        return result


TRANSPORT = InMemoryTransport()
KAFKA_TRANSPORT = KafkaTransport()
