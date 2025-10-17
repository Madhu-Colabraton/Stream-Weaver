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
    Set,
    Tuple,
)

SubjectStrategy = Callable[[str], Optional[str]]


DEFAULT_ROLE_SUFFIXES: Tuple[Tuple[str, str], ...] = (
    ("-key", "key"),
    ("-value", "value"),
)

_RECORD_NAME_PATTERN = re.compile(
    r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$"
)


_KAFKA_PYTHON_UNAVAILABLE_MESSAGE = (
    "Kafka python backend could not be loaded. Install confluent-kafka "
    "or a kafka-python distribution compatible with this Python version."
)


def _infer_topic_from_record_name(subject: str) -> Optional[str]:
    pivot = subject.rfind("-")
    while pivot > 0:
        record_name = subject[pivot + 1 :]
        if record_name and _RECORD_NAME_PATTERN.match(record_name):
            if record_name.strip().casefold() in {"key", "value"}:
                pivot = subject.rfind("-", 0, pivot)
                continue
            tail = record_name.rsplit(".", 1)[-1]
            if not any(char.isupper() for char in tail):
                pivot = subject.rfind("-", 0, pivot)
                continue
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
        self._admin_client_factory: Callable[[Mapping[str, Any]], Any] | None = None
        self._admin_client_cache: Dict[Tuple[Tuple[str, str], ...], Any] = {}
        self._admin_load_error: Optional[str] = None

        # Surface missing optional dependencies early so they can be reported in
        # the UI before any Kafka-specific endpoints are exercised. This keeps
        # startup behaviour predictable even when kafka-python is incompatible
        # with the running interpreter.
        self.perform_startup_check()

    # ------------------------------------------------------------------
    # Startup helpers
    # ------------------------------------------------------------------
    def perform_startup_check(self) -> None:
        """Eagerly load optional Kafka backends to expose import failures."""

        if self._producer_factory is None:
            self._load_default_factory()

        if self._admin_client_factory is None and self._admin_load_error is None:
            self._load_admin_factory()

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

    _RECORD_NAME_PATTERN = _RECORD_NAME_PATTERN
    _ROLE_SUFFIXES: Tuple[Tuple[str, str], ...] = DEFAULT_ROLE_SUFFIXES
    _SUBJECT_STRATEGIES: Tuple[SubjectStrategy, ...] = DEFAULT_SUBJECT_STRATEGIES

    def infer_topic_candidates(
        self, subject: Optional[str], *, strategy: Optional[str] = None
    ) -> List[Tuple[str, str]]:
        """Return candidate topics inferred from a Schema Registry subject."""

        if not isinstance(subject, str):
            return []

        subject_key = subject.strip()
        if not subject_key:
            return []

        working = subject_key
        role = self._detect_role_from_prefix(working)
        working, role = self._strip_role_prefix(working, role)
        working = working.strip()
        if not working:
            return []

        strategy_key = self._normalise_subject_strategy(strategy)
        allow_topic_name = strategy_key in (None, "topic-name")
        allow_topic_record = strategy_key in (None, "topic-record-name")
        allow_record_name = strategy_key in (None, "topic-record-name", "record-name")

        lowered = working.lower()
        suffix_candidate: Optional[str] = None
        suffix_topic: Optional[str] = None

        if allow_topic_name:
            for suffix, suffix_role in self._ROLE_SUFFIXES:
                suffix_lower = suffix.lower()
                if not lowered.endswith(suffix_lower):
                    continue
                candidate = working[: -len(suffix)].strip()
                if not candidate:
                    break
                if role is None:
                    role = suffix_role
                suffix_candidate = candidate
                final_topic, resolved_role = self._finalise_topic_candidate(
                    candidate, role
                )
                if final_topic:
                    suffix_topic = final_topic
                    role = resolved_role
                    working = candidate
                    lowered = working.lower()
                break

        topic_record_candidate: Optional[str] = None
        if allow_topic_record:
            for strategy_fn in self._SUBJECT_STRATEGIES:
                try:
                    candidate = strategy_fn(working)
                except Exception:  # pragma: no cover - defensive against custom hooks
                    continue
                if not candidate:
                    continue
                final_topic, resolved_role = self._finalise_topic_candidate(
                    candidate, role
                )
                if final_topic:
                    topic_record_candidate = final_topic
                    role = resolved_role
                    break

        record_name_candidate: Optional[str] = None
        if allow_record_name and "-" in working:
            base, tail = working.rsplit("-", 1)
            tail_clean = tail.strip()
            if tail_clean.lower() in {"json", "avro", "proto", "protobuf", "binary"}:
                base_topic, resolved_role = self._finalise_topic_candidate(base, role)
                if base_topic:
                    record_name_candidate = base_topic
                    role = resolved_role

        if allow_record_name and record_name_candidate is None and "." in working:
            record_tail = working.rsplit(".", 1)[-1].strip()
            if record_tail and record_tail.lower() not in {"key", "value"}:
                base_topic, resolved_role = self._finalise_topic_candidate(
                    record_tail, role
                )
                if base_topic:
                    record_name_candidate = base_topic
                    role = resolved_role

        topic_name_candidate: Optional[str] = None
        if allow_topic_name and suffix_topic:
            topic_name_candidate = suffix_topic
        elif allow_topic_name and suffix_candidate:
            base_topic, _resolved_role = self._finalise_topic_candidate(
                suffix_candidate, role
            )
            if base_topic:
                topic_name_candidate = base_topic

        if strategy_key == "topic-name":
            allowed_labels: Tuple[str, ...] = ("topic-name",)
        elif strategy_key == "topic-record-name":
            allowed_labels = ("topic-record-name", "record-name")
        elif strategy_key == "record-name":
            allowed_labels = ("record-name",)
        else:
            allowed_labels = ("topic-record-name", "topic-name", "record-name")

        allowed_set = set(allowed_labels)

        ordered: List[Tuple[str, str]] = []
        seen: set[str] = set()
        for topic, label in (
            (topic_record_candidate, "topic-record-name"),
            (topic_name_candidate, "topic-name"),
            (record_name_candidate, "record-name"),
        ):
            if label not in allowed_set:
                continue
            if not topic or topic in seen:
                continue
            seen.add(topic)
            ordered.append((topic, label))

        return ordered

    @staticmethod
    def _detect_role_from_prefix(subject: str) -> Optional[str]:
        lowered = subject.lower()
        for prefix in ("key.", "value."):
            if lowered.startswith(prefix):
                return prefix[:-1]
        return None

    def _finalise_topic_candidate(
        self, candidate: str, role: Optional[str]
    ) -> Tuple[Optional[str], Optional[str]]:
        if not isinstance(candidate, str):
            return None, role

        final_candidate = candidate.strip()
        if not final_candidate:
            return None, role

        final_candidate, role = self._strip_role_prefix(final_candidate, role)
        final_candidate = final_candidate.strip()
        if not final_candidate:
            return None, role

        if self._looks_like_topic_record_suffix(final_candidate):
            return None, role

        return final_candidate, role

    @staticmethod
    def _looks_like_topic_record_suffix(candidate: str) -> bool:
        pivot = candidate.rfind("-")
        while pivot > 0:
            record_name = candidate[pivot + 1 :]
            if not record_name:
                break
            if _RECORD_NAME_PATTERN.match(record_name):
                return any(ch.isalpha() and ch.isupper() for ch in record_name)
            pivot = candidate.rfind("-", 0, pivot)
        return False

    @staticmethod
    def _normalise_subject_strategy(strategy: Optional[str]) -> Optional[str]:
        if not isinstance(strategy, str):
            return None

        cleaned = strategy.strip()
        if not cleaned:
            return None

        lowered = cleaned.lower()
        alias_map = {
            "topic-name": (
                "topic-name",
                "topic_name",
                "topic.name",
                "topicname",
                "topicnamestrategy",
            ),
            "topic-record-name": (
                "topic-record-name",
                "topic_record_name",
                "topic.record.name",
                "topicrecordname",
                "topicrecordnamestrategy",
            ),
            "record-name": (
                "record-name",
                "record_name",
                "record.name",
                "recordname",
                "recordnamestrategy",
            ),
        }

        for normalized, aliases in alias_map.items():
            for alias in aliases:
                if lowered == alias or lowered.endswith(alias):
                    return normalized

        simplified = lowered.split(".")[-1]
        simplified = simplified.replace("-", "").replace("_", "")

        for normalized, aliases in alias_map.items():
            for alias in aliases:
                alias_key = alias.replace("-", "").replace("_", "").replace(".", "")
                if simplified == alias_key or simplified.endswith(alias_key):
                    return normalized

        return None

    @staticmethod
    def _strip_role_prefix(text: str, role: Optional[str]) -> Tuple[str, Optional[str]]:
        lowered = text.lower()
        for prefix_role in ("key", "value"):
            prefix = f"{prefix_role}."
            if not lowered.startswith(prefix):
                continue

            if role is not None and role.lower() != prefix_role:
                continue

            stripped = text[len(prefix) :]
            stripped_clean = stripped.strip()
            if stripped_clean:
                if role is None:
                    role = prefix_role
                return stripped_clean, role
            break

        return text, role

    def _resolve_topic(
        self,
        explicit_topic: Optional[str],
        subject: Optional[str],
        client_properties: Mapping[str, str] | None,
        subject_strategy: Optional[str] = None,
    ) -> Optional[str]:
        """Determine the topic a record should be produced to.

        Resolution order is now:

        1. An explicit topic provided by the caller. This allows manual
           overrides when inference would otherwise select a different topic.
        2. Automatic inference from the Schema Registry subject using
           :meth:`infer_topic_candidates`.
        3. Subject-specific environment variables and client properties, followed
           by the generic configuration fallbacks (default topic keys and
           prefix-based composition).
        """

        explicit_candidate: Optional[str] = None
        if isinstance(explicit_topic, str):
            explicit_candidate = explicit_topic.strip()
        if explicit_candidate:
            return explicit_candidate

        properties = client_properties or {}

        subject_key: Optional[str] = None
        if isinstance(subject, str) and subject.strip():
            subject_key = subject.strip()

        candidates = self.infer_topic_candidates(subject, strategy=subject_strategy)
        if candidates:
            return candidates[0][0]

        configured_topic = self._extract_configured_topic(subject, properties)
        if isinstance(configured_topic, str) and configured_topic.strip():
            return configured_topic.strip()

        default_topic = properties.get("streamweaver.producer.topic") or properties.get(
            "topic"
        )
        if isinstance(default_topic, str) and default_topic.strip():
            return default_topic.strip()

        env_default = self._env.get("STREAM_WEAVER_KAFKA_TOPIC")
        if isinstance(env_default, str) and env_default.strip():
            return env_default.strip()

        prefix = properties.get("streamweaver.producer.topic_prefix")
        if prefix and subject_key:
            return f"{prefix}{self._normalise_subject_for_topic(subject_key)}"

        env_prefix = self._env.get("STREAM_WEAVER_KAFKA_TOPIC_PREFIX")
        if env_prefix and subject_key:
            return f"{env_prefix}{self._normalise_subject_for_topic(subject_key)}"

        return None

    def resolve_topic(
        self,
        *,
        explicit_topic: Optional[str] = None,
        subject: Optional[str] = None,
        client_properties: Mapping[str, str] | None = None,
        subject_strategy: Optional[str] = None,
    ) -> Optional[str]:
        """Public wrapper around :meth:`_resolve_topic` for reuse in helpers."""

        return self._resolve_topic(
            explicit_topic, subject, client_properties, subject_strategy
        )

    def _extract_configured_topic(
        self, subject: Optional[str], client_properties: Mapping[str, str] | None
    ) -> Optional[str]:
        if not isinstance(subject, str):
            return None
        subject_key = subject.strip()
        if not subject_key:
            return None

        properties = client_properties or {}
        property_key = f"streamweaver.producer.topic.{subject_key}"
        property_topic = properties.get(property_key)
        if isinstance(property_topic, str) and property_topic.strip():
            return property_topic.strip()

        env_key = (
            f"STREAM_WEAVER_KAFKA_TOPIC_{self._normalise_subject_for_env(subject_key)}"
        )
        env_topic = self._env.get(env_key)
        if isinstance(env_topic, str) and env_topic.strip():
            return env_topic.strip()

        return None

    def fetch_topic_partitions(
        self,
        topics: Iterable[str] | None = None,
        *,
        client_properties: Mapping[str, str] | None = None,
    ) -> Dict[str, int]:
        """Return partition counts for the provided topics when available."""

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

        if not cleaned and not fetch_all:
            return {}

        try:
            config = self._build_producer_config(client_properties)
        except (TypeError, ValueError, KeyError, AttributeError) as exc:
            self._record_client_property_error(exc, context="topic metadata lookup")
            return {}
        if not config:
            return {}

        partition_counts: Dict[str, int] = {}

        # Fetch metadata using the admin client first so we have visibility of
        # all topics, including those without Schema Registry subjects.
        admin_seed_topics: Iterable[str] | None
        if fetch_all:
            admin_seed_topics = None
        else:
            admin_seed_topics = list(cleaned)

        admin_counts = self._fetch_partitions_with_admin_client(
            config, admin_seed_topics
        )
        if admin_counts:
            partition_counts.update(admin_counts)

        remaining = [topic for topic in cleaned if topic not in partition_counts]

        producer: Any | None = None
        if fetch_all or remaining:
            try:
                producer = self._get_producer(config)
            except (
                SyntaxError
            ) as exc:  # pragma: no cover - defensive against buggy deps
                self._load_error = _KAFKA_PYTHON_UNAVAILABLE_MESSAGE
                LOGGER.info(
                    "Kafka transport disabled: no producer backend available (%s)",
                    exc.__class__.__name__,
                )
                producer = None

        if producer is None and not (fetch_all or remaining):
            return {
                topic: count
                for topic, count in partition_counts.items()
                if isinstance(count, int) and count >= 0
            }

        if producer is not None:
            partitions_for = getattr(producer, "partitions_for", None)
            if callable(partitions_for) and remaining:
                for topic in list(remaining):
                    try:
                        partitions = partitions_for(topic)
                    except Exception:  # pragma: no cover - backend quirks
                        LOGGER.debug("Kafka partitions_for failed", exc_info=True)
                        continue
                    count = self._count_partitions(partitions)
                    if count is not None:
                        partition_counts[topic] = count
                remaining = [
                    topic for topic in remaining if topic not in partition_counts
                ]

        if producer is not None:
            list_topics_fn = getattr(producer, "list_topics", None)
            if callable(list_topics_fn) and (remaining or fetch_all):
                metadata = self._invoke_list_topics(list_topics_fn)
                if metadata is not None:
                    extracted = self._extract_partition_counts_from_metadata(
                        metadata, None if fetch_all else remaining
                    )
                    partition_counts.update(extracted)

                if not fetch_all:
                    missing = [
                        topic for topic in remaining if topic not in partition_counts
                    ]
                    for topic in missing:
                        topic_metadata = self._invoke_list_topics(
                            list_topics_fn, topic=topic
                        )
                        if topic_metadata is None:
                            continue
                        extracted = self._extract_partition_counts_from_metadata(
                            topic_metadata, [topic]
                        )
                        partition_counts.update(extracted)

        remaining = [topic for topic in cleaned if topic not in partition_counts]

        if remaining:
            admin_counts = self._fetch_partitions_with_admin_client(config, remaining)
            partition_counts.update(admin_counts)

        return {
            topic: count
            for topic, count in partition_counts.items()
            if isinstance(count, int) and count >= 0
        }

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

    def _get_admin_client(self, config: Mapping[str, str]) -> Any | None:
        key = tuple(sorted((k, v) for k, v in config.items()))
        with self._producer_lock:
            admin_client = self._admin_client_cache.get(key)
            if admin_client is not None:
                return admin_client

            factory = self._admin_client_factory or self._load_admin_factory()
            if factory is None:
                return None

            try:
                admin_client = factory(dict(config))
            except Exception as exc:  # pragma: no cover - defensive
                self._admin_load_error = str(exc) or exc.__class__.__name__
                LOGGER.debug("Kafka admin client factory failed: %s", exc)
                return None

            self._admin_client_cache[key] = admin_client
            return admin_client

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

            try:  # pragma: no cover - optional dependency
                from confluent_kafka import (
                    AdminClient as ConfluentAdminClient,  # type: ignore
                )
            except ImportError:  # pragma: no cover - optional dependency
                from confluent_kafka.admin import (
                    AdminClient as ConfluentAdminClient,  # type: ignore
                )

            def factory(config: Mapping[str, Any]) -> Any:
                self._backend_name = "confluent-kafka"
                return ConfluentProducer(dict(config))

            self._producer_factory = factory

            def admin_factory(config: Mapping[str, Any]) -> Any:
                return ConfluentAdminClient(dict(config))

            self._admin_client_factory = admin_factory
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

    def _load_admin_factory(self) -> Callable[[Mapping[str, Any]], Any] | None:
        if self._admin_client_factory is not None:
            return self._admin_client_factory

        try:  # pragma: no cover - import guarded for optional dependency
            try:  # pragma: no cover - optional dependency
                from confluent_kafka import (
                    AdminClient as ConfluentAdminClient,  # type: ignore
                )
            except ImportError:  # pragma: no cover - optional dependency
                from confluent_kafka.admin import (
                    AdminClient as ConfluentAdminClient,  # type: ignore
                )

            def factory(config: Mapping[str, Any]) -> Any:
                return ConfluentAdminClient(dict(config))

            self._admin_client_factory = factory
            return factory
        except ImportError:  # pragma: no cover - optional dependency
            self._admin_load_error = "No Kafka admin client backend is available."
            LOGGER.debug(
                "Kafka admin client unavailable: confluent_kafka not installed"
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

    def _fetch_partitions_with_admin_client(
        self,
        config: Mapping[str, str],
        topics: Iterable[str] | None = None,
    ) -> Dict[str, int]:
        admin_client = self._get_admin_client(config)
        if admin_client is None:
            return {}

        partition_counts: Dict[str, int] = {}

        describe_topics_fn = getattr(admin_client, "describe_topics", None)
        topic_list: Iterable[str] | None = None
        if topics is not None:
            topic_list = [
                topic.strip()
                for topic in topics
                if isinstance(topic, str) and topic.strip()
            ]
            if not topic_list:
                topic_list = None

        if callable(describe_topics_fn) and (topics is None or topic_list is not None):
            describe_metadata = self._invoke_describe_topics(
                describe_topics_fn, topic_list if topics is not None else None
            )
            if describe_metadata is not None:
                extracted = self._extract_partition_counts_from_metadata(
                    describe_metadata, topic_list
                )
                if extracted:
                    LOGGER.debug(
                        "Kafka describe_topics returned partition counts: %s",
                        extracted,
                    )
                    partition_counts.update(extracted)
                else:
                    LOGGER.debug(
                        "Kafka describe_topics returned no partition metadata for %s",
                        topic_list if topic_list is not None else "all topics",
                    )
            else:
                LOGGER.debug("Kafka describe_topics returned no metadata")

        remaining_topics: Iterable[str] | None = topics
        if remaining_topics is not None:
            remaining_topics = [
                topic
                for topic in remaining_topics
                if isinstance(topic, str) and topic not in partition_counts
            ]

        list_topics_fn = getattr(admin_client, "list_topics", None)
        if not callable(list_topics_fn):
            return partition_counts

        fetch_all = topics is None
        pending_topics: Optional[List[str]] = None
        if not fetch_all and remaining_topics is not None:
            pending_topics = [
                topic
                for topic in remaining_topics
                if isinstance(topic, str) and topic not in partition_counts
            ]
            if not pending_topics:
                pending_topics = []

        if fetch_all or (pending_topics and len(pending_topics) > 0):
            metadata = self._invoke_list_topics(list_topics_fn)
            if metadata is not None:
                extracted = self._extract_partition_counts_from_metadata(
                    metadata, None if fetch_all else pending_topics
                )
                partition_counts.update(extracted)

        if not fetch_all and pending_topics:
            remaining = [
                topic for topic in pending_topics if topic not in partition_counts
            ]
            for topic in remaining:
                topic_metadata = self._invoke_list_topics(list_topics_fn, topic=topic)
                if topic_metadata is None:
                    continue
                extracted = self._extract_partition_counts_from_metadata(
                    topic_metadata, [topic]
                )
                partition_counts.update(extracted)

        return partition_counts

    def _invoke_describe_topics(
        self,
        describe_topics_fn: Callable[..., Any],
        topics: Iterable[str] | None,
    ) -> Any:
        timeout = self._delivery_timeout
        attempts: List[Tuple[Tuple[Any, ...], Dict[str, Any]]]
        attempts = []

        topic_list: Optional[List[str]] = None
        if topics is None:
            attempts.extend(
                [
                    ((), {"request_timeout": timeout}),
                    ((), {}),
                ]
            )
        else:
            topic_list = [
                topic for topic in topics if isinstance(topic, str) and topic.strip()
            ]
            base_args = (topic_list,) if topic_list else ([],)
            attempts.extend(
                [
                    (base_args, {"request_timeout": timeout}),
                    (base_args, {}),
                ]
            )

            topic_collection = self._build_topic_collection(topic_list)
            if topic_collection is not None:
                collection_args = (topic_collection,)
                attempts.extend(
                    [
                        (collection_args, {"request_timeout": timeout}),
                        (collection_args, {}),
                    ]
                )

        last_error: Optional[BaseException] = None
        for args, kwargs in attempts:
            try:
                return describe_topics_fn(*args, **kwargs)
            except TypeError as exc:
                last_error = exc
                if "request_timeout" in kwargs:
                    LOGGER.debug(
                        "Kafka describe_topics rejected request_timeout argument; retrying"
                    )
                continue
            except Exception:
                LOGGER.warning("Kafka describe_topics invocation failed", exc_info=True)
                return None

        if last_error is not None:
            LOGGER.debug("Kafka describe_topics invocation failed", exc_info=last_error)
        return None

    def _build_topic_collection(self, topics: Sequence[str]) -> Any | None:
        if not topics:
            return None

        collection_classes: List[type] = []
        try:  # pragma: no cover - optional dependency
            from confluent_kafka.admin import (
                TopicCollection as PublicTopicCollection,  # type: ignore
            )

            collection_classes.append(PublicTopicCollection)
        except ImportError:  # pragma: no cover - optional dependency
            pass

        try:  # pragma: no cover - optional dependency
            from confluent_kafka import admin as ck_admin  # type: ignore

            private_collection = getattr(ck_admin, "_TopicCollection", None)
            if private_collection is not None:
                collection_classes.append(private_collection)
        except ImportError:  # pragma: no cover - optional dependency
            pass

        for collection_cls in collection_classes:
            try:
                return collection_cls(list(topics))
            except Exception:  # pragma: no cover - backend quirks
                continue

        return None

    def _invoke_list_topics(
        self,
        list_topics_fn: Callable[..., Any],
        *,
        topic: Optional[str] = None,
    ) -> Any:
        attempts = []
        timeout = self._delivery_timeout
        if topic is None:
            attempts = [
                ([], {"timeout": timeout}),
                ([], {}),
            ]
        else:
            attempts = [
                ([], {"topic": topic, "timeout": timeout}),
                ([], {"topic": topic}),
                ([topic], {"timeout": timeout}),
                ([topic], {}),
            ]

        for args, kwargs in attempts:
            try:
                return list_topics_fn(*args, **kwargs)
            except TypeError:
                continue
            except Exception:  # pragma: no cover - backend quirks
                LOGGER.debug("Kafka list_topics invocation failed", exc_info=True)
                return None
        return None

    def _extract_partition_counts_from_metadata(
        self,
        metadata: Any,
        topics: Iterable[str] | None,
    ) -> Dict[str, int]:
        metadata = self._resolve_metadata_entry(metadata)
        result: Dict[str, int] = {}
        topic_set: Optional[Set[str]]
        if topics is None:
            topic_set = None
        else:
            topic_set = {topic for topic in topics if isinstance(topic, str) and topic}
            if not topic_set:
                return result

        topic_map = self._normalise_metadata_topics(metadata)
        if topic_map:
            items: Iterable[Tuple[str, Any]]
            if topic_set is None:
                items = list(topic_map.items())
            else:
                items = [(topic, topic_map.get(topic)) for topic in topic_set]
            for topic, topic_meta in items:
                if topic_meta is None:
                    continue
                partitions = self._extract_partitions(topic_meta)
                count = self._count_partitions(partitions)
                if count is not None:
                    result[topic] = count
            return result

        topic_name = self._extract_topic_name(metadata)
        if isinstance(topic_name, str) and topic_name:
            if topic_set is None or topic_name in topic_set:
                partitions = self._extract_partitions(metadata)
                count = self._count_partitions(partitions)
                if count is not None:
                    result[topic_name] = count

        return result

    def _resolve_metadata_entry(self, metadata: Any) -> Any:
        if metadata is None:
            return None

        result_method = getattr(metadata, "result", None)
        if callable(result_method):
            try:
                try:
                    return result_method(self._delivery_timeout)
                except TypeError:
                    return result_method()
            except Exception:
                LOGGER.warning("Kafka metadata future resolution failed", exc_info=True)
                return None

        return metadata

    def _normalise_metadata_topics(self, metadata: Any) -> Optional[Dict[str, Any]]:
        metadata = self._resolve_metadata_entry(metadata)
        if metadata is None:
            return None

        if isinstance(metadata, dict):
            topics_value = metadata.get("topics")
            if topics_value is not None:
                return self._normalise_metadata_topics(topics_value)
            if all(isinstance(key, str) for key in metadata.keys()):
                return {
                    key: self._resolve_metadata_entry(value)
                    for key, value in metadata.items()
                }
            return None

        topics_attr = getattr(metadata, "topics", None)
        if callable(topics_attr):
            try:
                topics_value = topics_attr()
            except Exception:  # pragma: no cover - backend quirks
                topics_value = None
        else:
            topics_value = topics_attr

        if topics_value is None:
            return None

        if isinstance(topics_value, dict):
            return {
                key: self._resolve_metadata_entry(value)
                for key, value in topics_value.items()
            }

        result: Dict[str, Any] = {}
        try:
            for entry in topics_value:
                resolved_entry = self._resolve_metadata_entry(entry)
                topic_meta: Any = resolved_entry
                if (
                    isinstance(resolved_entry, tuple)
                    and len(resolved_entry) == 2
                    and isinstance(resolved_entry[0], str)
                ):
                    name = resolved_entry[0]
                    topic_meta = self._resolve_metadata_entry(resolved_entry[1])
                else:
                    name = KafkaTransport._extract_topic_name(resolved_entry)
                if not name:
                    name = KafkaTransport._extract_topic_name(entry)
                if isinstance(name, str) and name:
                    result[name] = self._resolve_metadata_entry(topic_meta)
        except TypeError:
            return None
        return result or None

    @staticmethod
    def _extract_topic_name(metadata: Any) -> Optional[str]:
        if metadata is None:
            return None

        if isinstance(metadata, dict):
            for key in ("topic", "name"):
                value = metadata.get(key)
                if isinstance(value, str) and value.strip():
                    return value.strip()

        candidate = getattr(metadata, "topic", None)
        if callable(candidate):
            try:
                candidate = candidate()
            except Exception:  # pragma: no cover - backend quirks
                candidate = None
        if isinstance(candidate, str) and candidate.strip():
            return candidate.strip()
        if isinstance(getattr(metadata, "topic", None), str):
            literal_topic = getattr(metadata, "topic")
            if isinstance(literal_topic, str) and literal_topic.strip():
                return literal_topic.strip()

        name_candidate = getattr(metadata, "name", None)
        if callable(name_candidate):
            try:
                name_candidate = name_candidate()
            except Exception:  # pragma: no cover - backend quirks
                name_candidate = None
        if isinstance(name_candidate, str) and name_candidate.strip():
            return name_candidate.strip()
        if isinstance(getattr(metadata, "name", None), str):
            literal_name = getattr(metadata, "name")
            if isinstance(literal_name, str) and literal_name.strip():
                return literal_name.strip()

        return None

    def _extract_partitions(self, metadata: Any) -> Any:
        metadata = self._resolve_metadata_entry(metadata)
        if metadata is None:
            return None
        if isinstance(metadata, dict) and "partitions" in metadata:
            return self._resolve_metadata_entry(metadata["partitions"])
        partitions = getattr(metadata, "partitions", None)
        if callable(partitions):
            try:
                partitions = partitions()
            except Exception:  # pragma: no cover - backend quirks
                return None
        return self._resolve_metadata_entry(partitions)

    @staticmethod
    def _count_partitions(partitions: Any) -> Optional[int]:
        if partitions is None:
            return None
        if isinstance(partitions, (list, tuple, set, frozenset)):
            return len(partitions)
        if isinstance(partitions, dict):
            return len(partitions)
        if hasattr(partitions, "__len__"):
            try:
                length = len(partitions)  # type: ignore[arg-type]
            except Exception:  # pragma: no cover - backend quirks
                length = None
            if isinstance(length, int) and length >= 0:
                return length
        items = getattr(partitions, "items", None)
        if callable(items):
            try:
                length = len(list(items()))
            except Exception:  # pragma: no cover - backend quirks
                length = None
            if isinstance(length, int) and length >= 0:
                return length
        return None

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
        payload: bytes | bytearray | memoryview | str | None = None,
        mimetype: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        resolved_topic = self._resolve_topic(topic, subject, client_properties)
        if topic is None:
            configured_topic = self._extract_configured_topic(
                subject, client_properties
            )
            if configured_topic:
                resolved_topic = configured_topic

        base_ack: Dict[str, Any] = {}
        if session_id:
            base_ack["session"] = session_id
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
