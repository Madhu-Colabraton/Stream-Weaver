"""Implementation of the Topic Subject Mapping (TSM) routine."""

from __future__ import annotations

import copy
import json
import sys
import threading
import time
import weakref
from dataclasses import dataclass, field
from typing import (
    Any,
    Dict,
    Iterable,
    List,
    Mapping,
    MutableMapping,
    Optional,
    Sequence,
    Tuple,
)

from flask import current_app

from .registry import SchemaRegistryError, SchemaRegistrySessionProtocol
from .topics import _extract_contract_topic, _extract_subject_strategy
from .transports import DEFAULT_ROLE_SUFFIXES, KAFKA_TRANSPORT, KafkaTransport

__all__ = [
    "SubjectTopicRecord",
    "TopicMappingBundle",
    "build_topic_subject_mapping",
    "request_subject_schema",
]


TWO_MINUTES = 120.0


def _http_debug_enabled() -> bool:
    try:
        return bool(current_app.config.get("HTTP_DEBUG_ENABLED"))
    except RuntimeError:  # pragma: no cover - outside Flask context
        return False


def _debug_dump(step: str, payload: Mapping[str, Any]) -> None:
    if not _http_debug_enabled():
        return
    serialised = json.dumps(payload, default=str, sort_keys=True)
    print(f"TBDMK[{step}] {serialised}", file=sys.stderr)


def _resolve_registry_identifier(session: SchemaRegistrySessionProtocol) -> str:
    identifier = getattr(session, "registry_identifier", None)
    if isinstance(identifier, str) and identifier.strip():
        return identifier.strip()

    base_url = getattr(session, "base_url", None)
    if isinstance(base_url, str) and base_url.strip():
        return base_url.strip()

    return f"registry://{id(session)}"


def _normalise_subjects(subjects: Iterable[str]) -> List[str]:
    seen: set[str] = set()
    cleaned: List[str] = []
    for entry in subjects:
        if not isinstance(entry, str):
            continue
        candidate = entry.strip()
        if not candidate or candidate in seen:
            continue
        seen.add(candidate)
        cleaned.append(candidate)
    return cleaned


def _classify_subject(subject: str) -> str:
    lowered = subject.lower()
    for suffix, label in DEFAULT_ROLE_SUFFIXES:
        if lowered.endswith(suffix):
            return label
    return "generic"


def _schema_declares_key(payload: Mapping[str, Any]) -> bool:
    if not isinstance(payload, Mapping):
        return False

    schema_type_candidate = payload.get("schemaType") or payload.get("schema_type")
    if isinstance(schema_type_candidate, str):
        if schema_type_candidate.strip().lower() in {"key", "keys"}:
            return True

    def _search(container: Any, seen: set[int]) -> bool:
        if isinstance(container, Mapping):
            container_id = id(container)
            if container_id in seen:
                return False
            seen.add(container_id)
            for key, value in container.items():
                if isinstance(key, str):
                    normalised_key = key.strip().lower()
                    if normalised_key in {
                        "role",
                        "schema_role",
                        "schemarole",
                        "subject_role",
                        "subjectrole",
                        "usage",
                        "type",
                    }:
                        if isinstance(value, str) and value.strip().lower() in {
                            "key",
                            "keys",
                        }:
                            return True
                if _search(value, seen):
                    return True
        elif isinstance(container, (list, tuple, set)):
            container_id = id(container)
            if container_id in seen:
                return False
            seen.add(container_id)
            for item in container:
                if _search(item, seen):
                    return True
        return False

    for section_key in ("metadata", "schemaMetadata"):
        section = payload.get(section_key)
        if _search(section, set()):
            return True

    return False


def _version_key(version: Optional[str | int]) -> str:
    if version in (None, "latest"):
        return "latest"
    return str(version)


@dataclass
class SubjectTopicRecord:
    """Association between a Schema Registry subject and a Kafka topic."""

    subject: str
    subject_type: str
    topic: str
    strategy: str | None
    qualifier: str
    candidates: List[Tuple[str, str]]

    def as_dict(self) -> Dict[str, Any]:
        return {
            "subject": self.subject,
            "type": self.subject_type,
            "topic": self.topic,
            "strategy": self.strategy,
            "qualifier": self.qualifier,
            "candidates": list(self.candidates),
        }


@dataclass
class TopicMappingBundle:
    """Return bundle produced by the TSM routine."""

    registry_id: str
    topics: List[str]
    mapped_topics: List[str]
    generic_topics: List[str]
    subject_topics: Dict[str, str]
    topic_subjects: Dict[str, List[Dict[str, Any]]]
    topic_partitions: Dict[str, int]
    value_subjects: List[str]
    key_subjects: List[str]
    generic_subjects: List[str]
    dropped_subjects: List[str]
    subject_candidates: Dict[str, List[Tuple[str, str]]]
    schema_scaffold: Dict[str, Any]


@dataclass
class _RegistryState:
    lock: threading.RLock = field(default_factory=threading.RLock)
    value_subjects: set[str] = field(default_factory=set)
    key_subjects: set[str] = field(default_factory=set)
    generic_subjects: set[str] = field(default_factory=set)
    dropped_subjects: set[str] = field(default_factory=set)
    topic_subjects: Dict[str, List[Dict[str, Any]]] = field(default_factory=dict)
    schema_scaffold: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    schema_cache: Dict[Tuple[str, str], Mapping[str, Any]] = field(default_factory=dict)
    worker_thread: threading.Thread | None = None
    worker_trigger: threading.Event = field(default_factory=threading.Event)
    worker_stop: threading.Event = field(default_factory=threading.Event)
    pending_topics: List[str] = field(default_factory=list)
    pending_generic_subjects: List[str] = field(default_factory=list)
    session_ref: weakref.ReferenceType[SchemaRegistrySessionProtocol] | None = None


_REGISTRY_STATE: Dict[str, _RegistryState] = {}
_STATE_LOCK = threading.RLock()


def _get_registry_state(identifier: str) -> _RegistryState:
    with _STATE_LOCK:
        state = _REGISTRY_STATE.get(identifier)
        if state is None:
            state = _RegistryState()
            _REGISTRY_STATE[identifier] = state
        return state


def _register_session(
    state: _RegistryState, session: SchemaRegistrySessionProtocol
) -> None:
    state.session_ref = weakref.ref(session)


def _ensure_schema_scaffold(state: _RegistryState, subject: str) -> Dict[str, Any]:
    scaffold = state.schema_scaffold.setdefault(
        subject,
        {
            "versions": {},
            "latest": None,
        },
    )
    return scaffold


def _store_schema_payload(
    state: _RegistryState,
    subject: str,
    version: Optional[str | int],
    payload: Mapping[str, Any],
) -> None:
    version_key = _version_key(version)
    cache_key = (subject, version_key)
    state.schema_cache[cache_key] = dict(payload)

    scaffold = _ensure_schema_scaffold(state, subject)
    version_number = payload.get("version")
    if isinstance(version_number, int):
        scaffold.setdefault("versions", {})
        versions = scaffold["versions"]
        if isinstance(versions, MutableMapping):
            versions.setdefault(version_number, {"id": payload.get("id")})
        scaffold["latest"] = version_number

    if _classify_subject(subject) == "key" or _schema_declares_key(payload):
        state.key_subjects.add(subject)
        state.value_subjects.discard(subject)
        state.generic_subjects.discard(subject)


def _fetch_schema(
    state: _RegistryState,
    session: SchemaRegistrySessionProtocol,
    subject: str,
    version: Optional[str | int] = "latest",
    *,
    strict: bool = False,
) -> Mapping[str, Any] | None:
    return _fetch_schema_internal(
        state, session, subject, version=version, strict=strict
    )


def _fetch_schema_internal(
    state: _RegistryState,
    session: SchemaRegistrySessionProtocol,
    subject: str,
    version: Optional[str | int] = "latest",
    *,
    strict: bool,
) -> Mapping[str, Any] | None:
    cache_key = (subject, _version_key(version))
    cached = state.schema_cache.get(cache_key)
    if cached is not None:
        return dict(cached)

    try:
        payload = session.get_schema(subject, version=version)
    except SchemaRegistryError as exc:
        if strict:
            raise
        return None
    except Exception as exc:  # pragma: no cover - defensive guard
        if strict:
            raise
        return None

    _store_schema_payload(state, subject, version, payload)
    return dict(payload)


def _preload_topic_schemas(
    state: _RegistryState,
    session: SchemaRegistrySessionProtocol,
    topics: Sequence[str],
) -> Dict[str, List[str]]:
    hydrated: Dict[str, List[str]] = {}
    for topic in topics:
        subjects = []
        entries = state.topic_subjects.get(topic, [])
        for record in entries:
            subject = record.get("subject")
            if not isinstance(subject, str):
                continue
            subjects.append(subject)
            _fetch_schema(state, session, subject, version="latest")
        if subjects:
            hydrated[topic] = subjects
    return hydrated


def _start_worker(
    identifier: str,
    state: _RegistryState,
) -> None:
    if state.worker_thread and state.worker_thread.is_alive():
        state.worker_trigger.set()
        return

    def _worker_loop() -> None:
        while not state.worker_stop.is_set():
            state.worker_trigger.wait(timeout=TWO_MINUTES)
            state.worker_trigger.clear()
            if state.worker_stop.is_set():
                break

            session = state.session_ref() if state.session_ref else None
            if session is None:
                continue

            with state.lock:
                if (
                    not state.pending_topics
                    and state.generic_subjects
                    and not state.pending_generic_subjects
                ):
                    state.pending_generic_subjects = sorted(state.generic_subjects)

            while not state.worker_stop.is_set():
                with state.lock:
                    topics_snapshot = list(state.pending_topics)
                    generic_snapshot = (
                        [] if topics_snapshot else list(state.pending_generic_subjects)
                    )

                if not topics_snapshot and not generic_snapshot:
                    break

                if topics_snapshot:
                    _debug_dump(
                        "13-worker-pass",
                        {
                            "registry": identifier,
                            "topics": topics_snapshot,
                        },
                    )

                    processed_topics: List[str] = []
                    for topic in topics_snapshot:
                        if state.worker_stop.is_set():
                            break
                        entries = state.topic_subjects.get(topic, [])
                        for record in entries:
                            subject = record.get("subject")
                            if not isinstance(subject, str):
                                continue
                            _fetch_schema(state, session, subject, version="latest")
                        processed_topics.append(topic)

                    with state.lock:
                        if processed_topics:
                            state.pending_topics = [
                                topic
                                for topic in state.pending_topics
                                if topic not in processed_topics
                            ]
                            if (
                                not state.pending_topics
                                and state.generic_subjects
                                and not state.pending_generic_subjects
                            ):
                                state.pending_generic_subjects = sorted(
                                    state.generic_subjects
                                )

                    if state.worker_stop.is_set():
                        break

                    continue

                processed_subjects: List[str] = []
                promoted_keys: List[str] = []

                for subject in generic_snapshot:
                    if state.worker_stop.is_set():
                        break
                    if not isinstance(subject, str):
                        continue
                    with state.lock:
                        was_key = subject in state.key_subjects
                    _fetch_schema(state, session, subject, version="latest")
                    processed_subjects.append(subject)
                    with state.lock:
                        is_key = subject in state.key_subjects
                        if is_key:
                            state.value_subjects.discard(subject)
                            state.generic_subjects.discard(subject)
                    if not was_key and is_key:
                        promoted_keys.append(subject)

                with state.lock:
                    if processed_subjects:
                        remaining = [
                            subject
                            for subject in state.pending_generic_subjects
                            if subject not in processed_subjects
                        ]
                        state.pending_generic_subjects = remaining

                _debug_dump(
                    "14-worker-generic",
                    {
                        "registry": identifier,
                        "subjects": processed_subjects,
                        "promoted_keys": promoted_keys,
                    },
                )

                if state.worker_stop.is_set():
                    break

    worker = threading.Thread(
        target=_worker_loop,
        name=f"topic-mapping:{identifier}",
        daemon=True,
    )
    state.worker_thread = worker
    worker.start()
    state.worker_trigger.set()


def build_topic_subject_mapping(
    session: SchemaRegistrySessionProtocol,
    subjects: Optional[Iterable[str]] = None,
    *,
    transport: Optional[KafkaTransport] = None,
) -> TopicMappingBundle:
    registry_id = _resolve_registry_identifier(session)
    state = _get_registry_state(registry_id)
    _register_session(state, session)

    transport_instance = transport or KAFKA_TRANSPORT

    resolved_subjects = (
        _normalise_subjects(subjects or []) if subjects is not None else []
    )
    if not resolved_subjects:
        resolved_subjects = _normalise_subjects(session.list_subjects() or [])

    _debug_dump(
        "01-subjects",
        {"registry": registry_id, "subjects": resolved_subjects},
    )

    value_subjects: List[str] = []
    key_subjects: List[str] = []
    generic_subjects: List[str] = []
    for subject in resolved_subjects:
        role = _classify_subject(subject)
        if role == "value":
            value_subjects.append(subject)
        elif role == "key":
            key_subjects.append(subject)
        else:
            generic_subjects.append(subject)

    _debug_dump(
        "02-classify",
        {
            "registry": registry_id,
            "value": value_subjects,
            "key": key_subjects,
            "generic": generic_subjects,
        },
    )

    subject_topics: Dict[str, str] = {}
    subject_candidates: Dict[str, List[Tuple[str, str]]] = {}
    candidate_topics: set[str] = set()
    dropped_subjects: set[str] = set()

    client_properties = getattr(session, "client_properties", None)

    schema_payload_cache: Dict[str, Optional[Mapping[str, Any]]] = {}
    strategy_cache: Dict[str, Optional[str]] = {}

    for subject in resolved_subjects:
        contract_topic_key: Optional[str] = None

        schema_payload: Optional[Mapping[str, Any]]
        if subject in schema_payload_cache:
            schema_payload = schema_payload_cache[subject]
        else:
            schema_payload = _fetch_schema(
                state, session, subject, version="latest", strict=False
            )
            schema_payload_cache[subject] = schema_payload

        if isinstance(schema_payload, Mapping):
            contract_topic = _extract_contract_topic(schema_payload)
            if isinstance(contract_topic, str) and contract_topic.strip():
                contract_topic_key = contract_topic.strip()
            if subject not in strategy_cache:
                strategy_cache[subject] = _extract_subject_strategy(schema_payload)
        elif subject not in strategy_cache:
            strategy_cache[subject] = None

        subject_strategy = strategy_cache.get(subject)

        resolved_topic = transport_instance.resolve_topic(
            subject=subject,
            client_properties=client_properties,
            subject_strategy=subject_strategy,
        )

        configured_topic_key: Optional[str] = None
        configured_topic = None
        if hasattr(transport_instance, "_extract_configured_topic"):
            try:
                configured_topic = transport_instance._extract_configured_topic(  # type: ignore[attr-defined]
                    subject,
                    client_properties,
                )
            except Exception:  # pragma: no cover - defensive
                configured_topic = None
        if isinstance(configured_topic, str) and configured_topic.strip():
            configured_topic_key = configured_topic.strip()

        inferred_candidates: List[Tuple[str, str]] = []
        for topic_candidate, strategy in transport_instance.infer_topic_candidates(
            subject,
            strategy=subject_strategy,
        ):
            topic_key = topic_candidate.strip()
            if not topic_key:
                continue
            inferred_candidates.append((topic_key, strategy))

        chosen_topic: Optional[str] = None
        chosen_strategy: Optional[str] = None

        if contract_topic_key:
            chosen_topic = contract_topic_key
            chosen_strategy = "data-contract"

        strategy_priority = (
            "topic-record-name",
            "topic-name",
            "record-name",
        )

        if not chosen_topic:
            for preferred in strategy_priority:
                for topic_key, strategy in inferred_candidates:
                    if strategy == preferred:
                        chosen_topic = topic_key
                        chosen_strategy = strategy
                        break
                if chosen_topic:
                    break

        if not chosen_topic and configured_topic_key:
            chosen_topic = configured_topic_key
            chosen_strategy = "configured"

        if (
            not chosen_topic
            and isinstance(resolved_topic, str)
            and resolved_topic.strip()
        ):
            chosen_topic = resolved_topic.strip()
            chosen_strategy = chosen_strategy or "resolved"

        formatted_candidates: List[Tuple[str, str]] = []
        seen_candidate_topics: set[str] = set()

        if chosen_topic:
            if contract_topic_key and chosen_topic == contract_topic_key:
                primary_strategy = "data-contract"
            elif configured_topic_key and chosen_topic == configured_topic_key:
                primary_strategy = "configured"
            else:
                primary_strategy = chosen_strategy or ""
            formatted_candidates.append((chosen_topic, primary_strategy))
            seen_candidate_topics.add(chosen_topic)

        if contract_topic_key and contract_topic_key not in seen_candidate_topics:
            formatted_candidates.insert(0, (contract_topic_key, "data-contract"))
            seen_candidate_topics.add(contract_topic_key)

        if configured_topic_key and configured_topic_key not in seen_candidate_topics:
            formatted_candidates.append((configured_topic_key, "configured"))
            seen_candidate_topics.add(configured_topic_key)

        for topic_key, strategy in inferred_candidates:
            if topic_key in seen_candidate_topics:
                continue
            formatted_candidates.append((topic_key, strategy))
            seen_candidate_topics.add(topic_key)

        if formatted_candidates:
            subject_candidates[subject] = formatted_candidates
            for topic, _ in formatted_candidates:
                candidate_topics.add(topic)

        if chosen_topic:
            subject_topics[subject] = chosen_topic
            candidate_topics.add(chosen_topic)

    _debug_dump(
        "03-candidates",
        {
            "registry": registry_id,
            "subject_topics": subject_topics,
            "subject_candidates": subject_candidates,
        },
    )

    topic_partitions = transport_instance.fetch_topic_partitions(
        list(candidate_topics),
        client_properties=client_properties,
    )

    _debug_dump(
        "04-partitions",
        {
            "registry": registry_id,
            "partitions": topic_partitions,
        },
    )

    zero_partition_topics = {
        topic for topic, count in topic_partitions.items() if count == 0
    }
    filtered_partitions = {
        topic: count for topic, count in topic_partitions.items() if count > 0
    }

    if zero_partition_topics:
        for subject, topic in list(subject_topics.items()):
            if topic in zero_partition_topics:
                subject_topics.pop(subject, None)
                dropped_subjects.add(subject)

        for subject, candidates in list(subject_candidates.items()):
            filtered_candidates = [
                (topic, strategy)
                for topic, strategy in candidates
                if topic not in zero_partition_topics
            ]
            if filtered_candidates:
                subject_candidates[subject] = filtered_candidates
            else:
                subject_candidates.pop(subject, None)
                dropped_subjects.add(subject)

    _debug_dump(
        "05-filtered-zero",
        {
            "registry": registry_id,
            "dropped": sorted(dropped_subjects),
            "remaining_candidates": subject_candidates,
        },
    )

    available_topics = set(filtered_partitions)
    if available_topics:
        filtered_candidate_map: Dict[str, List[Tuple[str, str]]] = {}
        for subject, candidates in subject_candidates.items():
            filtered = [
                (topic, strategy)
                for topic, strategy in candidates
                if topic in available_topics
            ]
            if filtered:
                filtered_candidate_map[subject] = filtered
            else:
                dropped_subjects.add(subject)

        subject_candidates = filtered_candidate_map
        subject_topics = {
            subject: candidates[0][0]
            for subject, candidates in subject_candidates.items()
        }

    _debug_dump(
        "06-final-candidates",
        {
            "registry": registry_id,
            "subject_topics": subject_topics,
        },
    )

    topic_subjects: Dict[str, List[Dict[str, Any]]] = {}
    for subject, candidates in subject_candidates.items():
        role = _classify_subject(subject)
        chosen_topic = subject_topics.get(subject)
        qualifier = "topic-found" if chosen_topic else "generic"
        for topic, strategy in candidates:
            record = SubjectTopicRecord(
                subject=subject,
                subject_type=role,
                topic=topic,
                strategy=strategy,
                qualifier="topic-found" if topic == chosen_topic else "candidate",
                candidates=list(candidates),
            )
            topic_subjects.setdefault(topic, []).append(record.as_dict())

    generic_only_subjects = [
        subject for subject in resolved_subjects if subject not in subject_candidates
    ]
    dropped_subjects.update(generic_only_subjects)

    _debug_dump(
        "07-topic-map",
        {
            "registry": registry_id,
            "topic_subjects": topic_subjects,
            "dropped": sorted(dropped_subjects),
        },
    )

    mapped_topics = []
    generic_topics = []
    for topic, entries in topic_subjects.items():
        if any(entry.get("qualifier") == "topic-found" for entry in entries):
            mapped_topics.append(topic)
        else:
            generic_topics.append(topic)

    mapped_topics.sort()
    generic_topics.sort()
    sorted_topics = mapped_topics + generic_topics

    _debug_dump(
        "08-topic-order",
        {
            "registry": registry_id,
            "mapped": mapped_topics,
            "generic": generic_topics,
        },
    )

    with state.lock:
        state.value_subjects = set(value_subjects)
        state.key_subjects = set(key_subjects)
        state.generic_subjects = set(generic_subjects)
        state.dropped_subjects = set(dropped_subjects)
        state.topic_subjects = {
            topic: [dict(record) for record in records]
            for topic, records in topic_subjects.items()
        }

    preload_topics = sorted_topics[:5]
    hydrated = _preload_topic_schemas(state, session, preload_topics)

    _debug_dump(
        "09-preload",
        {
            "registry": registry_id,
            "topics": preload_topics,
            "hydrated": hydrated,
        },
    )

    remaining_topics = sorted_topics[5:]
    with state.lock:
        state.pending_topics = list(remaining_topics)
        state.pending_generic_subjects = []
    if remaining_topics:
        _debug_dump(
            "10-worker-plan",
            {"registry": registry_id, "topics": remaining_topics},
        )
        _start_worker(registry_id, state)
    else:
        _debug_dump(
            "10-worker-plan",
            {"registry": registry_id, "topics": []},
        )

    bundle = TopicMappingBundle(
        registry_id=registry_id,
        topics=sorted_topics,
        mapped_topics=mapped_topics,
        generic_topics=generic_topics,
        subject_topics=dict(subject_topics),
        topic_subjects={
            topic: [dict(entry) for entry in entries]
            for topic, entries in state.topic_subjects.items()
        },
        topic_partitions=dict(filtered_partitions),
        value_subjects=sorted(state.value_subjects),
        key_subjects=sorted(state.key_subjects),
        generic_subjects=sorted(state.generic_subjects),
        dropped_subjects=sorted(state.dropped_subjects),
        subject_candidates={
            subject: list(candidates)
            for subject, candidates in subject_candidates.items()
        },
        schema_scaffold=copy.deepcopy(state.schema_scaffold),
    )

    _debug_dump(
        "11-bundle",
        {
            "registry": registry_id,
            "topics": bundle.topics,
            "value_subjects": bundle.value_subjects,
            "key_subjects": bundle.key_subjects,
            "generic_subjects": bundle.generic_subjects,
            "dropped_subjects": bundle.dropped_subjects,
        },
    )

    return bundle


def request_subject_schema(
    session: SchemaRegistrySessionProtocol,
    subject: str,
    *,
    version: Optional[str | int] = "latest",
) -> Mapping[str, Any] | None:
    registry_id = _resolve_registry_identifier(session)
    state = _get_registry_state(registry_id)
    _register_session(state, session)
    payload = _fetch_schema(state, session, subject, version=version, strict=True)
    _debug_dump(
        "12-request",
        {
            "registry": registry_id,
            "subject": subject,
            "version": _version_key(version),
            "cached": bool(payload),
        },
    )
    return payload
