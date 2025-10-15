"""Topic/schema mapping service for Kafka workflows."""

# TSM_OLD: retained for reference until legacy paths are removed.

from __future__ import annotations

import logging
import queue
import re
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

from .registry import SchemaRegistryError, SchemaRegistrySessionProtocol
from .transports import DEFAULT_ROLE_SUFFIXES, KAFKA_TRANSPORT, KafkaTransport

__all__ = [
    "TopicSchemaMappingSnapshot",
    "TopicSchemaMappingService",
]


CandidateList = List[Dict[str, str]]


_ROLE_PREFIXES: Tuple[str, ...] = ("key.", "value.")
_SERIALIZATION_SUFFIXES: Tuple[str, ...] = (
    "json",
    "avro",
    "proto",
    "protobuf",
    "binary",
)
_RECORD_NAME_PATTERN = re.compile(
    r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$"
)


def _strip_role_prefix(text: str) -> str:
    lowered = text.lower()
    for prefix in _ROLE_PREFIXES:
        if lowered.startswith(prefix):
            remainder = text[len(prefix) :].strip()
            if remainder:
                return remainder
            break
    return text


def _strip_role_suffix(text: str) -> Tuple[str, bool]:
    lowered = text.lower()
    for suffix, _label in DEFAULT_ROLE_SUFFIXES:
        suffix_lower = suffix.lower()
        if lowered.endswith(suffix_lower):
            base = text[: -len(suffix)].strip()
            if base:
                return base, True
            break
    return text.strip(), False


def _strip_serialization_suffix(text: str) -> Tuple[str, Optional[str]]:
    if "-" not in text:
        return text.strip(), None

    base, suffix = text.rsplit("-", 1)
    suffix_key = suffix.strip().lower()
    if suffix_key in _SERIALIZATION_SUFFIXES:
        return base.strip(), suffix_key
    return text.strip(), None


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


def _infer_trns_candidate(text: str) -> Tuple[Optional[str], Optional[str]]:
    pivot = text.rfind("-")
    while pivot > 0:
        record = text[pivot + 1 :].strip()
        base = text[:pivot].strip()
        if not base or not record:
            pivot = text.rfind("-", 0, pivot)
            continue
        record_lower = record.lower()
        if record_lower in {"key", "value"}:
            pivot = text.rfind("-", 0, pivot)
            continue
        if _RECORD_NAME_PATTERN.match(record):
            tail = record.rsplit(".", 1)[-1]
            if any(ch.isalpha() and ch.isupper() for ch in tail):
                return base, record
        pivot = text.rfind("-", 0, pivot)
    return None, None


def _extract_rns_topic(record: str) -> Optional[str]:
    if not record:
        return None
    candidate = record.rsplit(".", 1)[-1].strip()
    if not candidate:
        return None
    lowered = candidate.lower()
    if lowered in {"key", "value"}:
        return None
    if not any(ch.isalpha() and ch.isupper() for ch in candidate):
        return None
    return candidate


def _derive_subject_candidates(subject: str) -> List[Tuple[str, str]]:
    if not isinstance(subject, str):
        return []

    subject_key = subject.strip()
    if not subject_key:
        return []

    candidates: List[Tuple[str, str]] = []
    seen: set[str] = set()

    def _add(topic: Optional[str], strategy: str) -> None:
        if not isinstance(topic, str):
            return
        topic_key = topic.strip()
        if not topic_key or topic_key in seen:
            return
        seen.add(topic_key)
        candidates.append((topic_key, strategy))

    working = _strip_role_prefix(subject_key)
    trimmed, removed_role = _strip_role_suffix(working)
    if not trimmed:
        trimmed = working
    trimmed, serial_suffix = _strip_serialization_suffix(trimmed)
    hyphen_source = trimmed or working

    trns_topic, record_fragment = _infer_trns_candidate(hyphen_source)
    if trns_topic:
        _add(trns_topic, "TRNS")

    tns_candidate = trimmed or hyphen_source
    removed_any = (
        removed_role or serial_suffix is not None or tns_candidate != subject_key
    )
    if tns_candidate and not _looks_like_topic_record_suffix(tns_candidate):
        if removed_any or "-" in tns_candidate:
            _add(tns_candidate, "TNS")

    rns_candidate = (
        _extract_rns_topic(record_fragment)
        or _extract_rns_topic(hyphen_source)
        or _extract_rns_topic(subject_key)
    )
    if rns_candidate:
        _add(rns_candidate, "RNS")

    return candidates


def _is_key_subject(subject: str) -> bool:
    lowered = subject.lower()
    return lowered.endswith(("-key", ".key", "_key")) or lowered.startswith("key.")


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

        subject_list = sorted({subject for subject in subject_list if subject})

        dropped_subjects: Dict[str, str] = {}
        schema_cache_updates: Dict[str, SubjectSchemaSnapshot] = {}

        for subject in subject_list:
            schema_snapshot = SubjectSchemaSnapshot(subject=subject)

            try:
                schema_payload = session.get_schema(subject, version="latest")
            except SchemaRegistryError:
                schema_payload = None

            if isinstance(schema_payload, Mapping):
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

        candidate_topics: set[str] = set()
        raw_candidates: Dict[str, List[Tuple[str, str]]] = {}
        for subject in subject_list:
            inferred_candidates = _derive_subject_candidates(subject)
            if not inferred_candidates:
                dropped_subjects.setdefault(subject, "no-candidates")
                continue
            raw_candidates[subject] = inferred_candidates
            for topic, _strategy in inferred_candidates:
                candidate_topics.add(topic)

        partition_lookup_failed = False
        try:
            topic_partitions = transport.fetch_topic_partitions(
                sorted(candidate_topics), client_properties=client_properties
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
            set(candidate_topics)
            if partition_lookup_failed
            else set(filtered_partitions)
        )
        zero_partition_topics = (
            {topic for topic, count in topic_partitions.items() if count == 0}
            if not partition_lookup_failed
            else set()
        )

        filtered_candidates_raw: Dict[str, List[Tuple[str, str]]] = {}
        subject_topics_map: Dict[str, str] = {}
        subject_strategies_map: Dict[str, str] = {}

        for subject in subject_list:
            candidates = raw_candidates.get(subject)
            if not candidates:
                continue
            filtered: List[Tuple[str, str]] = []
            encountered_zero = False
            for topic, strategy in candidates:
                if topic in zero_partition_topics:
                    encountered_zero = True
                    continue
                if available_topics and topic not in available_topics:
                    continue
                filtered.append((topic, strategy))
            if not filtered:
                if encountered_zero:
                    dropped_subjects.setdefault(subject, "no-partitions")
                    continue
                if available_topics:
                    if subject not in dropped_subjects:
                        dropped_subjects[subject] = "unavailable-topic"
                    continue
                filtered = list(candidates)
            filtered_candidates_raw[subject] = filtered
            chosen_topic, chosen_strategy = filtered[0]
            subject_topics_map[subject] = chosen_topic
            subject_strategies_map[subject] = chosen_strategy

        subject_candidates: Dict[str, CandidateList] = {
            subject: [
                {"topic": topic, "strategy": strategy}
                for topic, strategy in filtered_candidates_raw[subject]
            ]
            for subject in sorted(filtered_candidates_raw)
        }

        subject_topics = {
            subject: subject_topics_map[subject]
            for subject in sorted(subject_topics_map)
            if subject in filtered_candidates_raw
        }

        subject_strategies = {
            subject: subject_strategies_map[subject] for subject in subject_topics
        }

        topics = sorted(filtered_partitions.keys())

        topic_subjects_unsorted: Dict[str, List[str]] = {}
        topic_strategies_map: Dict[str, Dict[str, str]] = {}
        for subject, topic in subject_topics.items():
            topic_subjects_unsorted.setdefault(topic, []).append(subject)
            topic_strategies_map.setdefault(topic, {})[subject] = subject_strategies[
                subject
            ]

        topic_subjects = {
            topic: sorted(entries) for topic, entries in topic_subjects_unsorted.items()
        }
        topic_subjects = {
            topic: topic_subjects[topic] for topic in sorted(topic_subjects)
        }

        topic_strategies = {
            topic: {
                subject: topic_strategies_map[topic][subject]
                for subject in sorted(topic_strategies_map[topic])
            }
            for topic in sorted(topic_strategies_map)
        }

        key_subjects = sorted(
            subject for subject in subject_topics if _is_key_subject(subject)
        )

        generic_topics = self._collect_generic_topics(client_properties)
        dropped_subjects = dict(sorted(dropped_subjects.items()))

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
            subject_topics=subject_topics,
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

SchemaVersionSnapshot.TSM_OLD = True  # type: ignore[attr-defined]
SubjectSchemaSnapshot.TSM_OLD = True  # type: ignore[attr-defined]
TopicSchemaMappingSnapshot.TSM_OLD = True  # type: ignore[attr-defined]
TopicSchemaMappingService.TSM_OLD = True  # type: ignore[attr-defined]

logger = logging.getLogger(__name__)
