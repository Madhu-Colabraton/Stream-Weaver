"""Transport helpers for the producer/consumer sample apps."""
from __future__ import annotations

import json
import logging
import os
import re
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple


SubjectStrategy = Callable[[str], Optional[str]]


DEFAULT_ROLE_PREFIXES: Tuple[Tuple[str, str], ...] = (
    ("key.", "key"),
    ("Key.", "key"),
    ("KEY.", "key"),
    ("value.", "value"),
    ("Value.", "value"),
    ("VALUE.", "value"),
)

DEFAULT_ROLE_SUFFIXES: Tuple[Tuple[str, str], ...] = (
    ("-key", "key"),
    ("-value", "value"),
)

_RECORD_NAME_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$")


def _infer_topic_from_record_name(subject: str) -> Optional[str]:
    pivot = subject.rfind("-")
    while pivot > 0:
        record_name = subject[pivot + 1 :]
        if record_name and _RECORD_NAME_PATTERN.match(record_name):
            candidate = subject[:pivot].strip()
            if candidate:
                return candidate
            break
        pivot = subject.rfind("-", 0, pivot)
    return None


DEFAULT_SUBJECT_STRATEGIES: Tuple[SubjectStrategy, ...] = (
    _infer_topic_from_record_name,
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

    # ------------------------------------------------------------------
    # Configuration helpers
    # ------------------------------------------------------------------
    def _build_producer_config(
        self, client_properties: Mapping[str, str] | None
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

        alias_pairs = (
            ("sasl.mechanism", "sasl.mechanisms"),
        )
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

        protocol_raw = config.get("security.protocol")
        protocol = str(protocol_raw).strip().upper() if protocol_raw is not None else ""
        mechanism_raw = config.get("sasl.mechanisms") or config.get("sasl.mechanism")
        mechanism = str(mechanism_raw).strip().upper() if mechanism_raw is not None else ""

        if "SASL" not in protocol or (mechanism and mechanism not in {"GSSAPI", "KERBEROS"}):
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

    _ROLE_PREFIXES: Tuple[Tuple[str, str], ...] = DEFAULT_ROLE_PREFIXES
    _ROLE_SUFFIXES: Tuple[Tuple[str, str], ...] = DEFAULT_ROLE_SUFFIXES
    _SUBJECT_STRATEGIES: Tuple[SubjectStrategy, ...] = DEFAULT_SUBJECT_STRATEGIES

    def _derive_topic_from_subject(
        self, subject: Optional[str]
    ) -> Tuple[Optional[str], Optional[str]]:
        """Infer a Kafka topic name from a Schema Registry subject.

        The helper mirrors the subject naming strategies supported by Schema Registry
        so that the transport can opportunistically pick a topic without requiring
        additional configuration. It trims the subject, keeps track of any
        ``key.``/``value.`` prefixes (case-insensitive) for role detection, strips
        ``-key``/``-value`` suffixes for :class:`~TopicNameStrategy`, and finally
        evaluates a list of pluggable strategies (defaulting to
        :class:`~TopicRecordNameStrategy`).

        Examples
        --------
        - ``key.orders-key`` → (``orders``, ``key``)
        - ``payments-com.example.Payment-value`` → (``payments``, ``value``)
        - ``value.events`` → (``None``, ``value``) when no strategy can infer a topic

        Returns the inferred topic (if any) alongside the detected role so callers
        may surface the information when useful. Subclasses can extend
        :attr:`_SUBJECT_STRATEGIES` to support additional naming conventions as new
        Schema Registry strategies emerge.
        """

        if not isinstance(subject, str):
            LOGGER.debug(
                "Subject is not a string; cannot infer topic (subject=%r)", subject
            )
            return None, None

        subject_normalised = subject.strip()
        if not subject_normalised:
            LOGGER.debug("Subject %r is empty after stripping; cannot infer topic", subject)
            return None, None

        subject_working_copy = subject_normalised
        role: Optional[str] = None
        for prefix, detected_role in self._ROLE_PREFIXES:
            if subject_working_copy.startswith(prefix):
                subject_working_copy = subject_working_copy[len(prefix) :]
                role = detected_role
                break

        subject_working_copy = subject_working_copy.strip()
        if not subject_working_copy:
            LOGGER.debug(
                "Subject %r reduced to empty after prefix handling; cannot infer topic",
                subject,
            )
            return None, role

        (
            subject_working_copy,
            role,
            suffix_candidate,
        ) = self._strip_role_suffix(subject_working_copy, role)

        strategy_candidate = self._infer_topic_via_strategies(subject_working_copy)
        if strategy_candidate:
            return strategy_candidate, role

        if suffix_candidate:
            return suffix_candidate, role

        LOGGER.debug(
            "Topic inference failed for subject %r after evaluating strategies",
            subject,
        )
        return None, role

    @classmethod
    def _strip_role_suffix(
        cls, subject_working_copy: str, role: Optional[str]
    ) -> Tuple[str, Optional[str], Optional[str]]:
        subject_lower = subject_working_copy.lower()
        for suffix, suffix_role in cls._ROLE_SUFFIXES:
            if subject_lower.endswith(suffix):
                trimmed = subject_working_copy[: -len(suffix)].strip()
                if role is None:
                    role = suffix_role
                if trimmed:
                    return trimmed, role, trimmed
                return subject_working_copy, role, None
        return subject_working_copy, role, None

    def _infer_topic_via_strategies(self, subject_working_copy: str) -> Optional[str]:
        for strategy in self._SUBJECT_STRATEGIES:
            try:
                candidate = strategy(subject_working_copy)
            except Exception:  # pragma: no cover - defensive, extensibility hook
                LOGGER.debug(
                    "Subject inference strategy %r failed", strategy, exc_info=True
                )
                continue
            if candidate:
                return candidate
        return None

    def _resolve_topic(
        self,
        explicit_topic: Optional[str],
        subject: Optional[str],
        client_properties: Mapping[str, str] | None,
    ) -> Optional[str]:
        """Determine the topic a record should be produced to.

        Resolution order is now:

        1. Automatic inference from the Schema Registry subject using
           :meth:`_derive_topic_from_subject`.
        2. Subject-specific environment variables and client properties, followed
           by the generic configuration fallbacks (default topic keys and
           prefix-based composition).
        3. An explicit topic provided by the caller when nothing else can produce
           a candidate.
        """

        explicit_topic_normalised: Optional[str] = None
        if isinstance(explicit_topic, str) and explicit_topic.strip():
            explicit_topic_normalised = explicit_topic.strip()

        inferred_topic, _role = self._derive_topic_from_subject(subject)
        if inferred_topic:
            if (
                explicit_topic_normalised
                and explicit_topic_normalised != inferred_topic
            ):
                LOGGER.warning(
                    "Explicit topic %r ignored in favour of inferred topic %r for subject %r",
                    explicit_topic_normalised,
                    inferred_topic,
                    subject,
                )
            return inferred_topic

        properties = client_properties or {}

        subject_key_candidates: List[str] = []
        subject_normalised: Optional[str] = None
        if isinstance(subject, str) and subject.strip():
            subject_normalised = subject.strip()
            subject_key_candidates.append(
                f"streamweaver.producer.topic.{subject_normalised}"
            )
            env_key = (
                f"STREAM_WEAVER_KAFKA_TOPIC_"
                f"{self._normalise_subject_for_env(subject_normalised)}"
            )
            env_topic_raw = self._env.get(env_key)
            if isinstance(env_topic_raw, str) and env_topic_raw.strip():
                env_topic = env_topic_raw.strip()
                if (
                    explicit_topic_normalised
                    and explicit_topic_normalised != env_topic
                ):
                    LOGGER.warning(
                        "Explicit topic %r overridden by environment topic %r for subject %r",
                        explicit_topic_normalised,
                        env_topic,
                        subject,
                    )
                return env_topic

        for candidate in subject_key_candidates:
            topic_value = properties.get(candidate)
            if isinstance(topic_value, str) and topic_value.strip():
                property_topic = topic_value.strip()
                if (
                    explicit_topic_normalised
                    and explicit_topic_normalised != property_topic
                ):
                    LOGGER.warning(
                        "Explicit topic %r overridden by client property topic %r for subject %r",
                        explicit_topic_normalised,
                        property_topic,
                        subject,
                    )
                return property_topic

        default_topic_raw = properties.get("streamweaver.producer.topic") or properties.get(
            "topic"
        )
        if isinstance(default_topic_raw, str) and default_topic_raw.strip():
            default_topic = default_topic_raw.strip()
            if (
                explicit_topic_normalised
                and explicit_topic_normalised != default_topic
            ):
                LOGGER.warning(
                    "Explicit topic %r overridden by producer default topic %r",
                    explicit_topic_normalised,
                    default_topic,
                )
            return default_topic

        env_default_raw = self._env.get("STREAM_WEAVER_KAFKA_TOPIC")
        if isinstance(env_default_raw, str) and env_default_raw.strip():
            env_default = env_default_raw.strip()
            if (
                explicit_topic_normalised
                and explicit_topic_normalised != env_default
            ):
                LOGGER.warning(
                    "Explicit topic %r overridden by environment default topic %r",
                    explicit_topic_normalised,
                    env_default,
                )
            return env_default

        prefix = properties.get("streamweaver.producer.topic_prefix")
        if not prefix:
            prefix = self._env.get("STREAM_WEAVER_KAFKA_TOPIC_PREFIX")
        if prefix and subject_normalised:
            prefixed_topic = f"{prefix}{self._normalise_subject_for_topic(subject_normalised)}"
            if (
                explicit_topic_normalised
                and explicit_topic_normalised != prefixed_topic
            ):
                LOGGER.warning(
                    "Explicit topic %r overridden by prefix-derived topic %r for subject %r",
                    explicit_topic_normalised,
                    prefixed_topic,
                    subject,
                )
            return prefixed_topic

        if explicit_topic_normalised:
            return explicit_topic_normalised

        return None

    def resolve_topic(
        self,
        *,
        explicit_topic: Optional[str] = None,
        subject: Optional[str] = None,
        client_properties: Mapping[str, str] | None = None,
    ) -> Optional[str]:
        """Public wrapper around :meth:`_resolve_topic` for reuse in helpers."""

        return self._resolve_topic(explicit_topic, subject, client_properties)

    @staticmethod
    def _normalise_subject_for_env(subject: str) -> str:
        return re.sub(r"[^A-Z0-9]+", "_", subject.upper())

    @staticmethod
    def _normalise_subject_for_topic(subject: str) -> str:
        return re.sub(r"[^A-Za-z0-9._-]+", "-", subject)

    def _get_producer(self, config: Mapping[str, str]) -> Any | None:
        key = tuple(sorted((k, v) for k, v in config.items()))
        with self._producer_lock:
            producer = self._producer_cache.get(key)
            if producer is not None:
                return producer

            factory = self._producer_factory or self._load_default_factory()
            if factory is None:
                return None

            try:
                producer = factory(dict(config))
            except Exception as exc:  # pragma: no cover - defensive
                self._load_error = str(exc) or exc.__class__.__name__
                LOGGER.debug("Kafka producer factory failed: %s", exc)
                return None

            self._producer_cache[key] = producer
            return producer

    def _load_default_factory(self) -> Callable[[Mapping[str, Any]], Any] | None:
        if self._producer_factory is not None:
            return self._producer_factory

        try:  # pragma: no cover - import guarded for optional dependency
            from confluent_kafka import Producer as ConfluentProducer  # type: ignore

            def factory(config: Mapping[str, Any]) -> Any:
                self._backend_name = "confluent-kafka"
                return ConfluentProducer(dict(config))

            self._producer_factory = factory
            return factory
        except ImportError:  # pragma: no cover - optional dependency
            ConfluentProducer = None  # noqa: F841

        try:  # pragma: no cover - import guarded for optional dependency
            from kafka import KafkaProducer as KafkaPythonProducer  # type: ignore

            def factory(config: Mapping[str, Any]) -> Any:
                self._backend_name = "kafka-python"
                kwargs = self._translate_for_kafka_python(config)
                return KafkaPythonProducer(**kwargs)

            self._producer_factory = factory
            return factory
        except ImportError:  # pragma: no cover - optional dependency
            self._load_error = "No Kafka producer backend is available."
            LOGGER.info("Kafka transport disabled: no producer backend available")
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
        partition: Any = None,
        key: Any = None,
        subject: Optional[str] = None,
        session_id: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        config = self._build_producer_config(client_properties)
        resolved_topic = self._resolve_topic(topic, subject, client_properties)

        base_ack: Dict[str, Any] = {}
        if session_id:
            base_ack["session"] = session_id
        if resolved_topic:
            base_ack["topic"] = resolved_topic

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
                    "reason": "Kafka topic not configured.",
                }
            )
            return base_ack

        producer = self._get_producer(config)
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
        payload = self._serialise(record)

        delivery = self._dispatch(
            producer,
            topic=resolved_topic,
            value=payload,
            headers=headers,
            partition=partition_value,
            key=key_bytes,
        )

        delivery.setdefault("topic", resolved_topic)
        if partition_value is not None and delivery.get("partition") is None:
            delivery["partition"] = partition_value
        if self._backend_name:
            delivery.setdefault("backend", self._backend_name)
        if session_id:
            delivery.setdefault("session", session_id)
        return delivery

    def _serialise(self, record: Mapping[str, Any]) -> bytes:
        def _default(value: Any) -> Any:
            if isinstance(value, (bytes, bytearray)):
                return value.decode("utf-8", errors="replace")
            return str(value)

        return json.dumps(record, default=_default, ensure_ascii=False).encode("utf-8")

    def _normalise_headers(self, record: Mapping[str, Any]) -> List[Tuple[str, Optional[bytes]]]:
        headers_container = record.get("headers") if isinstance(record, Mapping) else None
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
        ack_partition = partition_accessor() if callable(partition_accessor) else partition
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
                LOGGER.debug("Kafka metadata timestamp extraction failed", exc_info=True)

        return result


TRANSPORT = InMemoryTransport()
KAFKA_TRANSPORT = KafkaTransport()

