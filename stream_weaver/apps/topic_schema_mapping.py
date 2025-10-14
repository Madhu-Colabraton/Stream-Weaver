"""Topic/schema mapping service for Kafka workflows."""

from __future__ import annotations

import logging
import queue
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

from .registry import SchemaRegistryError, SchemaRegistrySessionProtocol
from .topics import _extract_contract_topic, _extract_subject_strategy
from .transports import KAFKA_TRANSPORT, KafkaTransport

__all__ = [
    "TopicSchemaMappingSnapshot",
    "TopicSchemaMappingService",
]


CandidateList = List[Dict[str, str]]


@dataclass
class SchemaVersionSnapshot:
    """Container for cached schema version details."""

    version: Optional[int]
    schema_id: Optional[int]
    schema: Optional[str]
    schema_type: Optional[str]
    references: Any = None
    raw: Mapping[str, Any] | None = None

    def to_payload(self) -> Dict[str, Any]:
        payload: Dict[str, Any] = {}
        if self.version is not None:
            payload["version"] = self.version
        if self.schema_id is not None:
            payload["id"] = self.schema_id
        if self.schema_type:
            payload["schema_type"] = self.schema_type
        if self.schema is not None:
            payload["schema"] = self.schema
        if self.references:
            payload["references"] = self.references
        if self.raw:
            payload.setdefault("metadata", {}).update(dict(self.raw))
        return payload


@dataclass
class SubjectSchemaSnapshot:
    """Cached schema information for a Schema Registry subject."""

    subject: str
    latest: SchemaVersionSnapshot | None = None
    versions: Dict[int, SchemaVersionSnapshot] = field(default_factory=dict)

    def to_payload(self) -> Dict[str, Any]:
        latest_payload: Dict[str, Any] = {}
        if self.latest:
            latest_payload = self.latest.to_payload()
        version_numbers = sorted(self.versions)
        version_details = [
            self.versions[number].to_payload() for number in version_numbers
        ]
        return {
            "subject": self.subject,
            "versions": version_numbers,
            "version_details": version_details,
            "latest": latest_payload,
        }


@dataclass
class TopicSchemaMappingSnapshot:
    """Snapshot of the subject/topic mapping state for a session."""

    session_id: str
    generated_at: float
    topics: List[str]
    subject_topics: Dict[str, str]
    topic_partitions: Dict[str, int]
    subject_candidates: Dict[str, CandidateList]
    topic_subjects: Dict[str, List[str]]
    topic_strategies: Dict[str, Dict[str, str]]
    subject_strategies: Dict[str, str]
    key_subjects: List[str]
    generic_topics: List[str]
    registry_identifier: Optional[str]
    dropped_subjects: Dict[str, str]

    def to_payload(self) -> Dict[str, Any]:
        return {
            "session": self.session_id,
            "generated_at": self.generated_at,
            "topics": list(self.topics),
            "subject_topics": dict(self.subject_topics),
            "topic_partitions": dict(self.topic_partitions),
            "subject_topic_candidates": dict(self.subject_candidates),
            "topic_subjects": {
                topic: list(subjects) for topic, subjects in self.topic_subjects.items()
            },
            "topic_strategies": {
                topic: dict(strategies)
                for topic, strategies in self.topic_strategies.items()
            },
            "subject_strategies": dict(self.subject_strategies),
            "key_subjects": list(self.key_subjects),
            "generic_topics": list(self.generic_topics),
            "registry_identifier": self.registry_identifier,
            "dropped_subjects": dict(self.dropped_subjects),
        }


@dataclass
class _MappingContext:
    """Internal storage for session state."""

    session: SchemaRegistrySessionProtocol
    lock: threading.RLock = field(default_factory=threading.RLock)
    snapshot: TopicSchemaMappingSnapshot | None = None
    schema_cache: Dict[str, SubjectSchemaSnapshot] = field(default_factory=dict)


@dataclass
class _MappingTask:
    session_id: str
    subjects: Tuple[str, ...] | None = None


class TopicSchemaMappingService:
    """Coordinate subject/topic mapping snapshots across sessions."""

    def __init__(self, transport: KafkaTransport | None = None) -> None:
        self._contexts: Dict[str, _MappingContext] = {}
        self._lock = threading.RLock()
        self._transport = transport or KAFKA_TRANSPORT
        self._tasks: queue.Queue[_MappingTask | None] = queue.Queue()
        self._worker: threading.Thread | None = None
        self._shutdown = False

    # -------- Worker lifecycle --------
    def ensure_session(
        self, session_id: str, session: SchemaRegistrySessionProtocol
    ) -> None:
        """Ensure state exists for ``session_id`` and worker thread is running."""

        with self._lock:
            context = self._contexts.get(session_id)
            if context is None:
                context = _MappingContext(session=session)
                self._contexts[session_id] = context
            else:
                context.session = session

            if self._worker is None or not self._worker.is_alive():
                self._worker = threading.Thread(
                    target=self._worker_main,
                    name="TopicSchemaMappingWorker",
                    daemon=True,
                )
                self._shutdown = False
                self._worker.start()

    def schedule_refresh(
        self, session_id: str, subjects: Iterable[str] | None = None
    ) -> None:
        """Queue a background refresh for ``session_id``."""

        with self._lock:
            if session_id not in self._contexts:
                return
        normalized_subjects: Tuple[str, ...] | None = None
        if subjects is not None:
            normalized_subjects = tuple(
                sorted(
                    {
                        entry.strip()
                        for entry in subjects
                        if isinstance(entry, str) and entry.strip()
                    }
                )
            )
            if not normalized_subjects:
                normalized_subjects = None
        self._tasks.put(
            _MappingTask(session_id=session_id, subjects=normalized_subjects)
        )

    def drop_session(self, session_id: str) -> None:
        """Remove a session from the mapping cache."""

        with self._lock:
            context = self._contexts.pop(session_id, None)
        if context is None:
            return
        with context.lock:
            context.snapshot = None
            context.schema_cache.clear()

    def shutdown(self) -> None:
        """Stop the background worker and clear queued tasks."""

        with self._lock:
            worker = self._worker
            self._worker = None
            self._shutdown = True
        if worker is not None:
            self._tasks.put(None)
            worker.join(timeout=1)

    # -------- Public helpers --------
    def generate_snapshot(
        self,
        session_id: str,
        session: SchemaRegistrySessionProtocol,
        subjects: Iterable[str] | None = None,
    ) -> TopicSchemaMappingSnapshot:
        """Synchronously create a mapping snapshot for ``session``."""

        self.ensure_session(session_id, session)
        normalized_subjects = (
            tuple(
                entry.strip()
                for entry in subjects or []
                if isinstance(entry, str) and entry.strip()
            )
            or None
        )

        snapshot, schema_updates = self._build_snapshot(
            session, session_id, normalized_subjects
        )

        context = self._contexts.get(session_id)
        if context is not None:
            with context.lock:
                context.snapshot = snapshot
                for subject, entry in schema_updates.items():
                    context.schema_cache[subject] = entry
        return snapshot

    def get_snapshot(self, session_id: str) -> TopicSchemaMappingSnapshot | None:
        """Return the latest cached snapshot for ``session_id``."""

        context = self._contexts.get(session_id)
        if context is None:
            return None
        with context.lock:
            return context.snapshot

    def get_topic_details(self, session_id: str, topic: str) -> Dict[str, Any] | None:
        """Return cached metadata for ``topic``."""

        snapshot = self.get_snapshot(session_id)
        if snapshot is None:
            return None
        topic_key = topic.strip()
        if not topic_key:
            return None
        subjects = snapshot.topic_subjects.get(topic_key, [])
        strategies = snapshot.topic_strategies.get(topic_key, {})
        partition_count = snapshot.topic_partitions.get(topic_key)
        is_generic = topic_key in snapshot.generic_topics
        key_subjects = [
            subject for subject in subjects if subject in snapshot.key_subjects
        ]
        return {
            "topic": topic_key,
            "subjects": subjects,
            "strategies": strategies,
            "partition_count": partition_count,
            "is_generic": is_generic,
            "key_subjects": key_subjects,
        }

    def get_subject_schemas(
        self,
        session_id: str,
        session: SchemaRegistrySessionProtocol,
        subject: str,
    ) -> Dict[str, Any]:
        """Return schema metadata for ``subject`` using the cache when possible."""

        self.ensure_session(session_id, session)
        subject_key = subject.strip()
        if not subject_key:
            raise ValueError("Provide a Schema Registry subject.")

        context = self._contexts.get(session_id)
        if context is None:
            raise KeyError(session_id)

        with context.lock:
            cached = context.schema_cache.get(subject_key)

        if cached is None:
            payload = session.get_schema(subject_key, version="latest")
            entry = self._build_schema_version_snapshot(payload)
            cached = SubjectSchemaSnapshot(subject=subject_key)
            cached.latest = entry
            if entry.version is not None:
                cached.versions[entry.version] = entry
            raw_versions = session.list_versions(subject_key) or []
            for value in raw_versions:
                try:
                    number = int(value)
                except (TypeError, ValueError):
                    continue
                if number in cached.versions:
                    continue
                cached.versions[number] = SchemaVersionSnapshot(
                    version=number,
                    schema_id=None,
                    schema=None,
                    schema_type=None,
                )
            with context.lock:
                context.schema_cache[subject_key] = cached
        else:
            raw_versions = session.list_versions(subject_key) or []
            with context.lock:
                for value in raw_versions:
                    try:
                        number = int(value)
                    except (TypeError, ValueError):
                        continue
                    if number in cached.versions:
                        continue
                    cached.versions[number] = SchemaVersionSnapshot(
                        version=number,
                        schema_id=None,
                        schema=None,
                        schema_type=None,
                    )

        return cached.to_payload()

    def get_subject_version(
        self,
        session_id: str,
        session: SchemaRegistrySessionProtocol,
        subject: str,
        version: str,
    ) -> Dict[str, Any]:
        """Return schema details for ``subject`` version ``version``."""

        self.ensure_session(session_id, session)
        subject_key = subject.strip()
        if not subject_key:
            raise ValueError("Provide a Schema Registry subject.")

        try:
            version_number = int(version)
        except (TypeError, ValueError):
            raise ValueError("Schema version must be an integer.")

        context = self._contexts.get(session_id)
        if context is None:
            raise KeyError(session_id)

        with context.lock:
            cached = context.schema_cache.get(subject_key)
            entry = cached.versions.get(version_number) if cached else None

        if entry is None:
            payload = self._fetch_schema_payload(session, subject_key, version_number)
            entry = self._build_schema_version_snapshot(payload)
            with context.lock:
                cached = context.schema_cache.setdefault(
                    subject_key, SubjectSchemaSnapshot(subject=subject_key)
                )
                cached.versions[version_number] = entry
                if (
                    cached.latest is None
                    or (entry.version is not None and cached.latest.version is not None)
                    and entry.version >= cached.latest.version
                ):
                    cached.latest = entry
        return entry.to_payload()

    # -------- Worker implementation --------
    def _worker_main(self) -> None:
        while True:
            task = self._tasks.get()
            if task is None:
                break
            with self._lock:
                if self._shutdown:
                    break
                context = self._contexts.get(task.session_id)
            if context is None:
                continue
            subjects = task.subjects
            try:
                snapshot, schema_updates = self._build_snapshot(
                    context.session, task.session_id, subjects
                )
            except Exception:
                continue
            with context.lock:
                context.snapshot = snapshot
                for subject, entry in schema_updates.items():
                    context.schema_cache[subject] = entry

    # -------- Snapshot helpers --------
    def _build_snapshot(
        self,
        session: SchemaRegistrySessionProtocol,
        session_id: str,
        subjects: Tuple[str, ...] | None,
    ) -> Tuple[TopicSchemaMappingSnapshot, Dict[str, SubjectSchemaSnapshot]]:
        transport = self._transport
        client_properties = getattr(session, "client_properties", None)
        registry_identifier = getattr(session, "registry_identifier", None)

        subject_list = list(subjects or [])
        if not subject_list:
            try:
                subject_list = [
                    entry.strip()
                    for entry in (session.list_subjects() or [])
                    if isinstance(entry, str) and entry.strip()
                ]
            except SchemaRegistryError:
                subject_list = []

        subject_candidates: Dict[str, CandidateList] = {}
        subject_strategies: Dict[str, str] = {}
        chosen_topics: Dict[str, str] = {}
        dropped_subjects: Dict[str, str] = {}
        schema_cache_updates: Dict[str, SubjectSchemaSnapshot] = {}
        candidate_topics: set[str] = set()

        for subject in subject_list:
            contract_topic_key: Optional[str] = None
            subject_strategy: Optional[str] = None
            schema_snapshot = SubjectSchemaSnapshot(subject=subject)

            try:
                schema_payload = session.get_schema(subject, version="latest")
            except SchemaRegistryError:
                schema_payload = None

            if isinstance(schema_payload, Mapping):
                contract_topic = _extract_contract_topic(schema_payload)
                if isinstance(contract_topic, str) and contract_topic.strip():
                    contract_topic_key = contract_topic.strip()
                subject_strategy = _extract_subject_strategy(schema_payload)
                entry = self._build_schema_version_snapshot(schema_payload)
                schema_snapshot.latest = entry
                version_number = entry.version
                if version_number is not None:
                    schema_snapshot.versions[version_number] = entry

            try:
                raw_versions = session.list_versions(subject) or []
            except SchemaRegistryError:
                raw_versions = []
            seen_versions = set(schema_snapshot.versions)
            for value in raw_versions:
                try:
                    number = int(value)
                except (TypeError, ValueError):
                    continue
                if number in seen_versions:
                    continue
                schema_snapshot.versions[number] = SchemaVersionSnapshot(
                    version=number,
                    schema_id=None,
                    schema=None,
                    schema_type=None,
                )
                seen_versions.add(number)
            schema_cache_updates[subject] = schema_snapshot

            resolved_topic = transport.resolve_topic(
                subject=subject,
                client_properties=client_properties,
                subject_strategy=subject_strategy,
            )
            configured_topic = None
            if hasattr(transport, "_extract_configured_topic"):
                try:
                    configured_topic = transport._extract_configured_topic(  # type: ignore[attr-defined]
                        subject, client_properties
                    )
                except Exception:
                    configured_topic = None

            inferred_candidates = transport.infer_topic_candidates(
                subject, strategy=subject_strategy
            )
            formatted_candidates: CandidateList = []
            seen_topics: set[str] = set()

            if contract_topic_key:
                formatted_candidates.append(
                    {"topic": contract_topic_key, "strategy": "data-contract"}
                )
                seen_topics.add(contract_topic_key)

            for topic_candidate, strategy in inferred_candidates:
                topic_key = topic_candidate.strip()
                if not topic_key or topic_key in seen_topics:
                    continue
                formatted_candidates.append({"topic": topic_key, "strategy": strategy})
                seen_topics.add(topic_key)

            if configured_topic and isinstance(configured_topic, str):
                configured_key = configured_topic.strip()
                if configured_key and configured_key not in seen_topics:
                    formatted_candidates.append(
                        {"topic": configured_key, "strategy": "configured"}
                    )
                    seen_topics.add(configured_key)

            if resolved_topic and isinstance(resolved_topic, str):
                resolved_key = resolved_topic.strip()
                if resolved_key and resolved_key not in seen_topics:
                    formatted_candidates.append(
                        {"topic": resolved_key, "strategy": "resolved"}
                    )
                    seen_topics.add(resolved_key)

            if not formatted_candidates:
                dropped_subjects[subject] = "no-candidates"
                continue

            subject_candidates[subject] = formatted_candidates
            chosen_topic = formatted_candidates[0]["topic"]
            candidate_topics.add(chosen_topic)
            subject_strategies[subject] = formatted_candidates[0].get("strategy", "")
            chosen_topics[subject] = chosen_topic
            for entry in formatted_candidates[1:]:
                candidate_topics.add(entry["topic"])

        partition_lookup_failed = False
        try:
            topic_partitions = transport.fetch_topic_partitions(
                list(candidate_topics), client_properties=client_properties
            )
        except Exception as exc:  # pragma: no cover - defensive fallback
            logger.warning(
                "Failed to fetch topic partitions for session %s: %s",
                session_id,
                exc,
                exc_info=True,
            )
            partition_lookup_failed = True
            topic_partitions = {}

        if partition_lookup_failed:
            filtered_partitions: Dict[str, int] = {}
        else:
            filtered_partitions = {
                topic: count
                for topic, count in topic_partitions.items()
                if isinstance(count, int) and count > 0
            }

        available_topics = (
            set(filtered_partitions)
            if not partition_lookup_failed
            else set(candidate_topics)
        )
        zero_partition_topics = (
            {topic for topic, count in topic_partitions.items() if count == 0}
            if not partition_lookup_failed
            else set()
        )

        if zero_partition_topics:
            for subject, topic in list(chosen_topics.items()):
                if topic in zero_partition_topics:
                    dropped_subjects[subject] = "no-partitions"
                    chosen_topics.pop(subject, None)

        filtered_candidates: Dict[str, CandidateList] = {}
        chosen_topics = {
            subject: candidates[0]["topic"]
            for subject, candidates in subject_candidates.items()
        }
        subject_strategies = {
            subject: candidates[0].get("strategy", "")
            for subject, candidates in subject_candidates.items()
        }

        if zero_partition_topics:
            for subject, topic in list(chosen_topics.items()):
                if topic in zero_partition_topics:
                    dropped_subjects[subject] = "no-partitions"
                    chosen_topics.pop(subject, None)
                    subject_candidates.pop(subject, None)
                    subject_strategies.pop(subject, None)

        if available_topics:
            filtered_candidates: Dict[str, CandidateList] = {}
            for subject, candidates in subject_candidates.items():
                filtered = [
                    candidate
                    for candidate in candidates
                    if candidate.get("topic") in available_topics
                ]
                if not filtered:
                    if subject not in dropped_subjects:
                        dropped_subjects[subject] = "unavailable-topic"
                    continue
                filtered_candidates[subject] = filtered

            subject_candidates = filtered_candidates
            chosen_topics = {
                subject: candidates[0]["topic"]
                for subject, candidates in subject_candidates.items()
            }
            subject_strategies = {
                subject: candidates[0].get("strategy", "")
                for subject, candidates in subject_candidates.items()
            }

        topics = sorted(filtered_partitions.keys())

        topic_subjects: Dict[str, List[str]] = {}
        topic_strategies: Dict[str, Dict[str, str]] = {}
        for subject, topic in chosen_topics.items():
            topic_subjects.setdefault(topic, []).append(subject)
            topic_strategies.setdefault(topic, {})[subject] = subject_strategies.get(
                subject, ""
            )

        for subject_list in topic_subjects.values():
            subject_list.sort()

        key_subjects = sorted(
            subject
            for subject in chosen_topics
            if subject.lower().endswith(("-key", ".key", "_key"))
            or subject.lower().startswith("key.")
        )

        generic_topics = self._collect_generic_topics(client_properties)

        identifier_value: Optional[str]
        if registry_identifier is None:
            identifier_value = None
        elif hasattr(registry_identifier, "canonical"):
            identifier_value = str(registry_identifier.canonical)
        else:
            identifier_value = str(registry_identifier)

        snapshot = TopicSchemaMappingSnapshot(
            session_id=session_id,
            generated_at=time.time(),
            topics=topics,
            subject_topics=chosen_topics,
            topic_partitions=filtered_partitions,
            subject_candidates=subject_candidates,
            topic_subjects=topic_subjects,
            topic_strategies=topic_strategies,
            subject_strategies=subject_strategies,
            key_subjects=key_subjects,
            generic_topics=generic_topics,
            registry_identifier=identifier_value,
            dropped_subjects=dropped_subjects,
        )

        return snapshot, schema_cache_updates

    def _collect_generic_topics(
        self, client_properties: Mapping[str, Any] | None
    ) -> List[str]:
        if not isinstance(client_properties, Mapping):
            return []
        topics: set[str] = set()
        default_topic = client_properties.get(
            "streamweaver.producer.topic"
        ) or client_properties.get("topic")
        if isinstance(default_topic, str) and default_topic.strip():
            topics.add(default_topic.strip())
        env_default = getattr(self._transport, "_env", {}).get(
            "STREAM_WEAVER_KAFKA_TOPIC"
        )
        if isinstance(env_default, str) and env_default.strip():
            topics.add(env_default.strip())
        return sorted(topics)

    def _fetch_schema_payload(
        self,
        session: SchemaRegistrySessionProtocol,
        subject: str,
        version: int,
    ) -> Mapping[str, Any]:
        return session.get_schema(subject, version=version)

    @staticmethod
    def _build_schema_version_snapshot(
        payload: Mapping[str, Any] | None,
    ) -> SchemaVersionSnapshot:
        version_number = None
        schema_id = None
        schema_type = None
        schema_text = None
        references = None

        if isinstance(payload, Mapping):
            version_raw = payload.get("version")
            try:
                version_number = int(version_raw)
            except (TypeError, ValueError):
                version_number = None
            schema_id_value = payload.get("id")
            try:
                schema_id = int(schema_id_value)
            except (TypeError, ValueError):
                schema_id = None
            schema_type_value = payload.get("schemaType") or payload.get("schema_type")
            if isinstance(schema_type_value, str):
                schema_type = schema_type_value
            schema_raw = payload.get("schema")
            if isinstance(schema_raw, str):
                schema_text = schema_raw
            references_value = payload.get("references")
            if references_value is not None:
                references = references_value

        return SchemaVersionSnapshot(
            version=version_number,
            schema_id=schema_id,
            schema=schema_text,
            schema_type=schema_type,
            references=references,
            raw=payload,
        )


# Shared singleton used across blueprints.
TOPIC_SCHEMA_MAPPING_SERVICE = TopicSchemaMappingService()

logger = logging.getLogger(__name__)
