"""Implementation of the Topic Subject Mapping (TSM) routine."""

from __future__ import annotations

import copy
import json
import re
import sys
import threading
import time
import weakref
from contextlib import suppress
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
    Set,
    Tuple,
)

from flask import current_app

from .json_utils import json_safe_data
from .registry import SchemaRegistryError, SchemaRegistrySessionProtocol
from .transports import DEFAULT_ROLE_SUFFIXES, KAFKA_TRANSPORT, KafkaTransport

__all__ = [
    "SubjectTopicRecord",
    "TopicMappingBundle",
    "build_topic_subject_mapping",
    "normalise_topic_subject_records",
    "topic_bundle_to_payload",
    "request_subject_schema",
    "get_subject_schema_metadata",
    "get_subject_schema_version",
    "reset_topic_mapping_state",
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
    def _clean(candidate: Any) -> str | None:
        if isinstance(candidate, str):
            trimmed = candidate.strip()
            if trimmed:
                return trimmed
        return None

    def _structured_identifier(value: Any) -> str | None:
        url_candidate: Any = getattr(value, "url", None)
        username_candidate: Any = getattr(value, "username", None)

        if isinstance(value, Mapping):
            url_candidate = value.get("url", url_candidate)
            username_candidate = value.get("username", username_candidate)

        def _as_clean_string(candidate: Any) -> str | None:
            cleaned = _clean(candidate)
            if cleaned:
                return cleaned
            if candidate is None:
                return None
            try:
                return _clean(str(candidate))
            except Exception:  # pragma: no cover - defensive guard
                return None

        canonical_url = _as_clean_string(url_candidate)
        if not canonical_url:
            return None

        canonical_username = _as_clean_string(username_candidate) or ""
        return f"{canonical_url}|{canonical_username}"

    def _canonicalise(value: Any) -> str | None:
        cleaned = _clean(value)
        if cleaned:
            return cleaned

        if value is None:
            return None

        canonical_attr = getattr(value, "canonical", None)
        if canonical_attr is not None:
            try:
                candidate = (
                    canonical_attr() if callable(canonical_attr) else canonical_attr
                )
            except TypeError:
                candidate = canonical_attr
            cleaned = _clean(candidate)
            if cleaned:
                return cleaned

        structured = _structured_identifier(value)
        if structured:
            return structured

        try:
            stringified = str(value)
        except Exception:  # pragma: no cover - defensive guard
            return None
        return _clean(stringified)

    identifier = getattr(session, "registry_identifier", None)
    canonical_identifier = _canonicalise(identifier)
    if canonical_identifier:
        return canonical_identifier

    base_url = getattr(session, "base_url", None)
    session_username = getattr(session, "username", None)
    if session_username is None:
        session_username = getattr(session, "registry_username", None)

    structured_session_identifier = _structured_identifier(
        {"url": base_url, "username": session_username}
    )
    if structured_session_identifier and session_username is not None:
        return structured_session_identifier

    canonical_base_url = _canonicalise(base_url)
    if canonical_base_url:
        return canonical_base_url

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


def _normalise_schema_snapshot_payload(
    payload: Mapping[str, Any] | None,
) -> Dict[str, Any]:
    if not isinstance(payload, Mapping):
        return {}

    snapshot: Dict[str, Any] = {}

    version_value = payload.get("version")
    if isinstance(version_value, int):
        snapshot["version"] = version_value
    else:
        try:
            if version_value not in (None, ""):
                snapshot["version"] = int(str(version_value))
        except (TypeError, ValueError):
            pass

    schema_id = payload.get("id")
    if schema_id is not None:
        snapshot["id"] = schema_id

    schema_type = payload.get("schemaType") or payload.get("schema_type")
    if isinstance(schema_type, str) and schema_type.strip():
        snapshot["schema_type"] = schema_type

    if "schema" in payload:
        snapshot["schema"] = payload.get("schema")

    references = payload.get("references")
    if references:
        try:
            snapshot["references"] = json_safe_data(references)
        except TypeError:
            snapshot["references"] = references

    metadata: Dict[str, Any] = {}
    for key in ("metadata", "schemaMetadata"):
        section = payload.get(key)
        if isinstance(section, Mapping):
            try:
                metadata.update(json_safe_data(section))
            except TypeError:
                metadata.update(dict(section))
    name_value = payload.get("name")
    if isinstance(name_value, str) and name_value.strip():
        metadata.setdefault("name", name_value.strip())
    if metadata:
        snapshot["metadata"] = metadata

    return snapshot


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

TSM_STRATEGY_CONTRACT = "TSM:contract"
TSM_STRATEGY_CONFIGURED_SUBJECT = "TSM:configured:subject"
TSM_STRATEGY_CONFIGURED_DEFAULT = "TSM:configured:default"
TSM_STRATEGY_CONFIGURED_PREFIX = "TSM:configured:prefix"
TSM_STRATEGY_CONFIGURED_ENV = "TSM:configured:env"
TSM_STRATEGY_TRNS = "TSM:TRNS"
TSM_STRATEGY_TNS = "TSM:TNS"
TSM_STRATEGY_RNS = "TSM:RNS"


def _extract_contract_topic(payload: Mapping[str, Any] | None) -> Optional[str]:
    if not isinstance(payload, Mapping):
        return None

    def _normalise_value(value: Any) -> Optional[str]:
        if isinstance(value, str):
            candidate = value.strip()
            return candidate or None
        if isinstance(value, Mapping):
            for key in ("value", "default", "topic", "name"):
                nested = value.get(key)
                if isinstance(nested, str):
                    candidate = nested.strip()
                    if candidate:
                        return candidate
        if isinstance(value, (list, tuple, set)):
            for item in value:
                candidate = _normalise_value(item)
                if candidate:
                    return candidate
        return None

    def _search(container: Any, seen: Set[int]) -> Optional[str]:
        if isinstance(container, Mapping):
            container_id = id(container)
            if container_id in seen:
                return None
            seen.add(container_id)
            for key, value in container.items():
                if isinstance(key, str) and key.lower() == "topic":
                    candidate = _normalise_value(value)
                    if candidate:
                        return candidate
                candidate = _search(value, seen)
                if candidate:
                    return candidate
        elif isinstance(container, (list, tuple, set)):
            container_id = id(container)
            if container_id in seen:
                return None
            seen.add(container_id)
            for item in container:
                candidate = _search(item, seen)
                if candidate:
                    return candidate
        return None

    for key in ("metadata", "schemaMetadata"):
        section = payload.get(key)
        if isinstance(section, Mapping):
            candidate = _search(section, set())
            if candidate:
                return candidate

    return None


def _extract_subject_strategy(payload: Mapping[str, Any] | None) -> Optional[str]:
    if not isinstance(payload, Mapping):
        return None

    def _search(container: Any, seen: Set[int]) -> Optional[str]:
        if isinstance(container, Mapping):
            container_id = id(container)
            if container_id in seen:
                return None
            seen.add(container_id)
            for key in ("subjectNameStrategy", "strategy"):
                value = container.get(key)
                if isinstance(value, str):
                    candidate = value.strip()
                    if candidate:
                        return candidate
            for value in container.values():
                candidate = _search(value, seen)
                if candidate:
                    return candidate
        elif isinstance(container, (list, tuple, set)):
            container_id = id(container)
            if container_id in seen:
                return None
            seen.add(container_id)
            for item in container:
                candidate = _search(item, seen)
                if candidate:
                    return candidate
        return None

    for key in ("metadata", "schemaMetadata"):
        section = payload.get(key)
        if section is None:
            continue
        candidate = _search(section, set())
        if candidate:
            return candidate

    return None


def _normalise_subject_strategy(value: Optional[str]) -> Optional[str]:
    if not isinstance(value, str):
        return None
    candidate = value.strip()
    if not candidate:
        return None
    lowered = candidate.lower()
    if "topicrecordnamestrategy" in lowered or "topic_record_name" in lowered:
        return "topic-record-name"
    if "recordnamestrategy" in lowered or "record_name_strategy" in lowered:
        return "record-name"
    if "topicnamestrategy" in lowered or "topic_name_strategy" in lowered:
        return "topic-name"
    return candidate


def _normalise_subject_for_topic(subject: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]+", "-", subject)


def _normalise_subject_for_env(subject: str) -> str:
    return re.sub(r"[^A-Z0-9]+", "_", subject.upper())


def _strip_role_prefix(text: str) -> str:
    lowered = text.lower()
    for prefix in ("key.", "value."):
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


def _heuristic_strategy_order(strategy_hint: Optional[str]) -> Tuple[str, ...]:
    if strategy_hint == "record-name":
        return (TSM_STRATEGY_RNS, TSM_STRATEGY_TRNS, TSM_STRATEGY_TNS)
    if strategy_hint == "topic-record-name":
        return (TSM_STRATEGY_TRNS, TSM_STRATEGY_RNS, TSM_STRATEGY_TNS)
    return (TSM_STRATEGY_TNS, TSM_STRATEGY_TRNS, TSM_STRATEGY_RNS)


def _preferred_strategy_order(strategy_hint: Optional[str]) -> Tuple[str, ...]:
    heuristic_order = _heuristic_strategy_order(strategy_hint)
    configured_order = (
        TSM_STRATEGY_CONFIGURED_SUBJECT,
        TSM_STRATEGY_CONFIGURED_DEFAULT,
        TSM_STRATEGY_CONFIGURED_PREFIX,
        TSM_STRATEGY_CONFIGURED_ENV,
    )
    return (TSM_STRATEGY_CONTRACT,) + heuristic_order + configured_order


@dataclass
class _SubjectCandidateState:
    subject: str
    subject_key: str
    strategy_hint: Optional[str]
    preference_order: Tuple[str, ...]
    schema_payload: Mapping[str, Any] | None
    working: str
    trimmed: str
    hyphen_source: str
    removed_role: bool
    serial_suffix: Optional[str]
    removed_any: bool
    tns_candidate: Optional[str]
    agreed_strategy: Optional[str] = None
    candidates: List[Tuple[str, str]] = field(default_factory=list)
    seen_topics: Set[str] = field(default_factory=set)

    def add_candidate(self, topic: Optional[str], strategy: str) -> None:
        if not isinstance(topic, str):
            return
        topic_key = topic.strip()
        if not topic_key or topic_key in self.seen_topics:
            return
        self.seen_topics.add(topic_key)
        self.candidates.append((topic_key, strategy))


def _reorder_candidates(
    candidates: Sequence[Tuple[str, str]], chosen_topic: Optional[str]
) -> List[Tuple[str, str]]:
    if not candidates:
        return []
    if not chosen_topic:
        return list(candidates)

    primary: List[Tuple[str, str]] = []
    secondary: List[Tuple[str, str]] = []
    for topic, strategy in candidates:
        if topic == chosen_topic:
            primary.append((topic, strategy))
        else:
            secondary.append((topic, strategy))
    return primary + secondary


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
    subject_strategies: Dict[str, str]
    topic_subjects: Dict[str, List[Dict[str, Any]]]
    topic_partitions: Dict[str, int]
    value_subjects: List[str]
    key_subjects: List[str]
    generic_subjects: List[str]
    dropped_subjects: List[str]
    subject_candidates: Dict[str, List[Tuple[str, str]]]
    schema_scaffold: Dict[str, Any]


def normalise_topic_subject_records(
    entries: Sequence[Mapping[str, Any]] | None,
) -> List[Dict[str, Any]]:
    """Normalise topic-subject records into a JSON serialisable structure."""

    normalised: List[Dict[str, Any]] = []
    if not entries:
        return normalised

    for entry in entries:
        if not isinstance(entry, Mapping):
            continue
        subject = entry.get("subject")
        if not isinstance(subject, str):
            continue
        subject_key = subject.strip()
        if not subject_key:
            continue

        subject_type = str(entry.get("type") or "").strip()
        qualifier = str(entry.get("qualifier") or "").strip()
        strategy = str(entry.get("strategy") or "").strip()
        candidates_raw = entry.get("candidates") or []
        candidate_list: List[Dict[str, str]] = []

        if isinstance(candidates_raw, Iterable):
            for candidate in candidates_raw:
                topic_value = ""
                strategy_value = ""
                if isinstance(candidate, Mapping):
                    topic_value = str(candidate.get("topic") or "").strip()
                    strategy_value = str(candidate.get("strategy") or "").strip()
                else:
                    try:
                        topic_raw, strategy_raw = candidate  # type: ignore[misc]
                    except Exception:
                        continue
                    topic_value = str(topic_raw or "").strip()
                    strategy_value = str(strategy_raw or "").strip()
                if not topic_value:
                    continue
                candidate_list.append(
                    {"topic": topic_value, "strategy": strategy_value}
                )

        normalised.append(
            {
                "subject": subject_key,
                "type": subject_type,
                "qualifier": qualifier,
                "strategy": strategy,
                "candidates": candidate_list,
            }
        )

    return normalised


def _normalise_subject_candidates(
    candidate_map: Mapping[str, Sequence[Tuple[str, str]]] | None,
) -> Dict[str, List[Dict[str, str]]]:
    if not candidate_map:
        return {}

    formatted: Dict[str, List[Dict[str, str]]] = {}
    for subject, entries in candidate_map.items():
        if not isinstance(subject, str):
            continue
        subject_key = subject.strip()
        if not subject_key:
            continue
        normalised_entries: List[Dict[str, str]] = []
        for topic, strategy in entries or []:
            topic_key = str(topic or "").strip()
            if not topic_key:
                continue
            strategy_value = str(strategy or "").strip()
            normalised_entries.append({"topic": topic_key, "strategy": strategy_value})
        if normalised_entries:
            formatted[subject_key] = normalised_entries

    return formatted


def topic_bundle_to_payload(
    bundle: "TopicMappingBundle", *, include_generated_at: bool = False
) -> Dict[str, Any]:
    """Serialise a :class:`TopicMappingBundle` for API responses."""

    topic_records: Dict[str, List[Dict[str, Any]]] = {}
    for topic, entries in (bundle.topic_subjects or {}).items():
        topic_key = str(topic or "").strip()
        if not topic_key:
            continue
        topic_records[topic_key] = normalise_topic_subject_records(entries)

    topic_subject_names = {
        topic: [record["subject"] for record in records]
        for topic, records in topic_records.items()
    }

    topic_strategies: Dict[str, Dict[str, str]] = {}
    for topic, records in topic_records.items():
        strategies: Dict[str, str] = {}
        for record in records:
            subject = record.get("subject")
            strategy = record.get("strategy")
            chosen = bundle.subject_strategies.get(subject or "")
            if subject and (chosen or strategy):
                strategies[subject] = chosen or strategy
        if strategies:
            topic_strategies[topic] = strategies

    subject_strategies: Dict[str, str] = dict(bundle.subject_strategies)
    for records in topic_records.values():
        for record in records:
            subject = record.get("subject")
            strategy = record.get("strategy")
            qualifier = str(record.get("qualifier") or "").strip().lower()
            if not subject or not strategy:
                continue
            if qualifier == "topic-found" and subject not in subject_strategies:
                subject_strategies[subject] = strategy

    for subject, entries in (bundle.subject_candidates or {}).items():
        if subject in subject_strategies:
            continue
        for _topic, strategy in entries:
            strategy_text = str(strategy or "").strip()
            if strategy_text:
                subject_strategies[subject] = strategy_text
                break

    subject_candidates = _normalise_subject_candidates(bundle.subject_candidates)

    dropped_subjects = {subject: "dropped" for subject in bundle.dropped_subjects}

    payload: Dict[str, Any] = {
        "registry_identifier": bundle.registry_id,
        "topics": list(bundle.topics),
        "mapped_topics": list(bundle.mapped_topics),
        "generic_topics": list(bundle.generic_topics),
        "subject_topics": dict(bundle.subject_topics),
        "topic_subjects": topic_records,
        "topic_subject_names": topic_subject_names,
        "topic_partitions": dict(bundle.topic_partitions),
        "topic_strategies": topic_strategies,
        "subject_strategies": subject_strategies,
        "subject_topic_candidates": subject_candidates,
        "value_subjects": list(bundle.value_subjects),
        "key_subjects": list(bundle.key_subjects),
        "generic_subjects": list(bundle.generic_subjects),
        "dropped_subjects": dropped_subjects,
        "dropped_subject_list": list(bundle.dropped_subjects),
        "schema_scaffold": json_safe_data(bundle.schema_scaffold),
    }

    if include_generated_at:
        payload["generated_at"] = time.time()

    return payload


normalise_topic_subject_records.TSM_OLD = True  # type: ignore[attr-defined]
topic_bundle_to_payload.TSM_OLD = True  # type: ignore[attr-defined]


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


def _get_registry_state(registry_key: str) -> _RegistryState:
    with _STATE_LOCK:
        state = _REGISTRY_STATE.get(registry_key)
        if state is None:
            state = _RegistryState()
            _REGISTRY_STATE[registry_key] = state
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
    registry_key: str,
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
                            "registry": registry_key,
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
                            "registry": registry_key,
                            "subjects": processed_subjects,
                            "promoted_keys": promoted_keys,
                        },
                    )

                if state.worker_stop.is_set():
                    break

    worker_name = f"topic-mapping:{registry_key}"
    worker = threading.Thread(
        target=_worker_loop,
        name=worker_name,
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
    transport_env = getattr(transport_instance, "_env", None)
    if not isinstance(transport_env, Mapping):
        transport_env = {}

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
    client_property_map = (
        client_properties if isinstance(client_properties, Mapping) else None
    )
    properties: Mapping[str, Any] = (
        client_property_map if isinstance(client_property_map, Mapping) else {}
    )
    env_values: Mapping[str, Any] = (
        transport_env if isinstance(transport_env, Mapping) else {}
    )

    subject_preference_order: Dict[str, Tuple[str, ...]] = {}
    preliminary_subject_topics: Dict[str, str] = {}

    schema_payload_cache: Dict[str, Optional[Mapping[str, Any]]] = {}
    subject_states: Dict[str, _SubjectCandidateState] = {}

    for subject in resolved_subjects:
        if subject in schema_payload_cache:
            schema_payload = schema_payload_cache[subject]
        else:
            schema_payload = _fetch_schema(
                state, session, subject, version="latest", strict=False
            )
            schema_payload_cache[subject] = schema_payload

        if isinstance(schema_payload, Mapping):
            strategy_value = _extract_subject_strategy(schema_payload)
        else:
            strategy_value = None

        strategy_hint = _normalise_subject_strategy(strategy_value)
        preference_order = _preferred_strategy_order(strategy_hint)
        subject_preference_order[subject] = preference_order

        if not isinstance(subject, str):
            continue

        subject_key = subject.strip()
        if not subject_key:
            continue

        working = _strip_role_prefix(subject_key)
        trimmed, removed_role = _strip_role_suffix(working)
        if not trimmed:
            trimmed = working
        trimmed, serial_suffix = _strip_serialization_suffix(trimmed)
        hyphen_source = (trimmed or working).strip()
        tns_candidate_value = trimmed or hyphen_source
        tns_candidate = tns_candidate_value if tns_candidate_value else None
        removed_any = (
            removed_role
            or serial_suffix is not None
            or (tns_candidate is not None and tns_candidate != subject_key)
        )

        subject_states[subject] = _SubjectCandidateState(
            subject=subject,
            subject_key=subject_key,
            strategy_hint=strategy_hint,
            preference_order=preference_order,
            schema_payload=(
                schema_payload if isinstance(schema_payload, Mapping) else None
            ),
            working=working,
            trimmed=trimmed,
            hyphen_source=hyphen_source,
            removed_role=removed_role,
            serial_suffix=serial_suffix,
            removed_any=removed_any,
            tns_candidate=tns_candidate,
        )

    # Step 1 – data contract metadata
    for state_entry in subject_states.values():
        contract_topic = _extract_contract_topic(state_entry.schema_payload)
        if contract_topic:
            state_entry.add_candidate(contract_topic, TSM_STRATEGY_CONTRACT)

    # Step 2 – subject-level configuration
    for state_entry in subject_states.values():
        property_key = f"streamweaver.producer.topic.{state_entry.subject_key}"
        property_topic = properties.get(property_key)
        if isinstance(property_topic, str) and property_topic.strip():
            state_entry.add_candidate(property_topic, TSM_STRATEGY_CONFIGURED_SUBJECT)

        env_subject_key = f"STREAM_WEAVER_KAFKA_TOPIC_{_normalise_subject_for_env(state_entry.subject_key)}"
        env_subject_topic = env_values.get(env_subject_key)
        if isinstance(env_subject_topic, str) and env_subject_topic.strip():
            state_entry.add_candidate(
                env_subject_topic, TSM_STRATEGY_CONFIGURED_SUBJECT
            )

    # Step 3 – default configuration hints
    default_topic = properties.get("streamweaver.producer.topic") or properties.get(
        "topic"
    )
    for state_entry in subject_states.values():
        if isinstance(default_topic, str) and default_topic.strip():
            state_entry.add_candidate(default_topic, TSM_STRATEGY_CONFIGURED_DEFAULT)

        env_default = env_values.get("STREAM_WEAVER_KAFKA_TOPIC")
        if isinstance(env_default, str) and env_default.strip():
            state_entry.add_candidate(env_default, TSM_STRATEGY_CONFIGURED_ENV)

        prefix = properties.get("streamweaver.producer.topic_prefix")
        if isinstance(prefix, str) and prefix.strip():
            state_entry.add_candidate(
                f"{prefix.strip()}{_normalise_subject_for_topic(state_entry.subject_key)}",
                TSM_STRATEGY_CONFIGURED_PREFIX,
            )

        env_prefix = env_values.get("STREAM_WEAVER_KAFKA_TOPIC_PREFIX")
        if isinstance(env_prefix, str) and env_prefix.strip():
            state_entry.add_candidate(
                f"{env_prefix.strip()}{_normalise_subject_for_topic(state_entry.subject_key)}",
                TSM_STRATEGY_CONFIGURED_ENV,
            )

    # Step 4 – suffix filtering
    for state_entry in subject_states.values():
        candidate = state_entry.tns_candidate
        candidate_key = candidate.strip() if isinstance(candidate, str) else ""
        if not candidate_key:
            continue
        if _looks_like_topic_record_suffix(candidate_key):
            continue
        if not (state_entry.removed_any or "-" in candidate_key):
            continue
        state_entry.add_candidate(candidate_key, TSM_STRATEGY_TNS)

    # Step 5 – hyphen parsing for TRNS/RNS
    for state_entry in subject_states.values():
        trns_topic, record_fragment = _infer_trns_candidate(state_entry.hyphen_source)
        if trns_topic:
            state_entry.add_candidate(trns_topic, TSM_STRATEGY_TRNS)

        rns_candidate = (
            _extract_rns_topic(record_fragment)
            or _extract_rns_topic(state_entry.hyphen_source)
            or _extract_rns_topic(state_entry.subject_key)
        )
        if rns_candidate:
            state_entry.add_candidate(rns_candidate, TSM_STRATEGY_RNS)

    # Step 6 – candidate qualification and ordering
    preliminary_candidates: Dict[str, List[Tuple[str, str]]] = {}
    preliminary_subject_strategies: Dict[str, str] = {}

    for subject_key in sorted(subject_states):
        state_entry = subject_states[subject_key]

        if not state_entry.candidates:
            dropped_subjects.add(state_entry.subject)
            continue

        chosen_topic: Optional[str] = None
        for strategy_label in state_entry.preference_order:
            for topic, label in state_entry.candidates:
                if label == strategy_label:
                    chosen_topic = topic
                    break
            if chosen_topic:
                break

        chosen_label: Optional[str] = None
        if chosen_topic is None:
            dropped_subjects.add(state_entry.subject)
            continue

        for topic, label in state_entry.candidates:
            if topic == chosen_topic:
                chosen_label = label
                break

        if chosen_label is None and state_entry.candidates:
            chosen_label = state_entry.candidates[0][1]

        if chosen_label:
            state_entry.agreed_strategy = chosen_label
            preliminary_subject_strategies[state_entry.subject] = chosen_label

        reordered_candidates = _reorder_candidates(
            list(state_entry.candidates), chosen_topic
        )
        state_entry.candidates = reordered_candidates
        preliminary_candidates[state_entry.subject] = reordered_candidates
        preliminary_subject_topics[state_entry.subject] = chosen_topic

        for topic, _ in reordered_candidates:
            candidate_topics.add(topic)

    subject_candidates = preliminary_candidates
    subject_strategies = preliminary_subject_strategies

    _debug_dump(
        "03-candidates",
        {
            "registry": registry_id,
            "subject_topics": preliminary_subject_topics,
            "subject_strategies": subject_strategies,
            "subject_candidates": subject_candidates,
            "topics": sorted(
                {
                    topic
                    for candidates in subject_candidates.values()
                    for topic, _ in candidates
                }
            ),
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

    final_candidates: Dict[str, List[Tuple[str, str]]] = {}
    final_subject_topics: Dict[str, str] = {}
    final_subject_strategies: Dict[str, str] = {}

    for subject, candidates in subject_candidates.items():
        order = subject_preference_order.get(subject, _preferred_strategy_order(None))
        chosen_topic: Optional[str] = None

        if available_topics:
            for strategy_label in order:
                for topic, label in candidates:
                    if label == strategy_label and topic in available_topics:
                        chosen_topic = topic
                        break
                if chosen_topic:
                    break
            if chosen_topic is None:
                dropped_subjects.add(subject)
                continue
        else:
            for strategy_label in order:
                for topic, label in candidates:
                    if label == strategy_label:
                        chosen_topic = topic
                        break
                if chosen_topic:
                    break
            if chosen_topic is None and candidates:
                chosen_topic = candidates[0][0]

        if chosen_topic is None:
            dropped_subjects.add(subject)
            continue

        final_candidates[subject] = _reorder_candidates(candidates, chosen_topic)
        final_subject_topics[subject] = chosen_topic
        preliminary_subject_topics[subject] = chosen_topic
        chosen_label = next(
            (
                label
                for topic, label in final_candidates[subject]
                if topic == chosen_topic
            ),
            None,
        )
        if chosen_label:
            final_subject_strategies[subject] = chosen_label
        elif final_candidates[subject]:
            fallback_label = final_candidates[subject][0][1]
            final_subject_strategies[subject] = fallback_label

    subject_candidates = final_candidates
    subject_topics = final_subject_topics
    subject_strategies = final_subject_strategies or subject_strategies

    _debug_dump(
        "06-final-candidates",
        {
            "registry": registry_id,
            "subject_topics": subject_topics,
            "subject_strategies": subject_strategies,
        },
    )

    topic_subjects: Dict[str, List[Dict[str, Any]]] = {}
    for subject, candidates in sorted(subject_candidates.items()):
        role = _classify_subject(subject)
        chosen_topic = subject_topics.get(subject)
        chosen_strategy = subject_strategies.get(subject)
        qualifier = "topic-found" if chosen_topic else "generic"
        for topic, strategy in candidates:
            record_strategy = strategy
            if topic == chosen_topic and chosen_strategy:
                record_strategy = chosen_strategy
            record = SubjectTopicRecord(
                subject=subject,
                subject_type=role,
                topic=topic,
                strategy=record_strategy,
                qualifier="topic-found" if topic == chosen_topic else "candidate",
                candidates=list(candidates),
            )
            topic_subjects.setdefault(topic, []).append(record.as_dict())

    generic_only_subjects = [
        subject for subject in resolved_subjects if subject not in subject_candidates
    ]
    dropped_subjects.update(generic_only_subjects)

    topic_subjects_payload: Dict[str, List[Dict[str, Any]]] = {
        topic: [
            dict(entry)
            for entry in sorted(
                entries,
                key=lambda entry: (
                    (
                        0
                        if str(entry.get("qualifier") or "").lower() == "topic-found"
                        else 1
                    ),
                    str(entry.get("subject") or ""),
                    str(entry.get("strategy") or ""),
                ),
            )
        ]
        for topic, entries in sorted(topic_subjects.items())
    }

    _debug_dump(
        "07-topic-map",
        {
            "registry": registry_id,
            "topic_subjects": topic_subjects_payload,
            "topics": sorted(topic_subjects_payload),
            "dropped": sorted(dropped_subjects),
        },
    )

    mapped_topics = []
    generic_topics = []
    for topic, entries in topic_subjects_payload.items():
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
            "key_subjects": sorted(key_subjects),
            "generic_subjects": sorted(generic_subjects),
            "dropped_subjects": sorted(dropped_subjects),
        },
    )

    with state.lock:
        state.value_subjects = set(value_subjects)
        state.key_subjects = set(key_subjects)
        state.generic_subjects = set(generic_subjects)
        state.dropped_subjects = set(dropped_subjects)
        state.topic_subjects = {
            topic: [dict(record) for record in records]
            for topic, records in topic_subjects_payload.items()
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
        subject_topics=dict(sorted(subject_topics.items())),
        subject_strategies=dict(sorted(subject_strategies.items())),
        topic_subjects={
            topic: [dict(entry) for entry in entries]
            for topic, entries in topic_subjects_payload.items()
        },
        topic_partitions=dict(filtered_partitions),
        value_subjects=sorted(state.value_subjects),
        key_subjects=sorted(state.key_subjects),
        generic_subjects=sorted(state.generic_subjects),
        dropped_subjects=sorted(state.dropped_subjects),
        subject_candidates={
            subject: list(candidates)
            for subject, candidates in sorted(subject_candidates.items())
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


def get_subject_schema_metadata(
    session: SchemaRegistrySessionProtocol, subject: str
) -> Dict[str, Any]:
    registry_id = _resolve_registry_identifier(session)
    state = _get_registry_state(registry_id)
    _register_session(state, session)

    subject_key = (subject or "").strip()
    if not subject_key:
        raise ValueError("Provide a Schema Registry subject.")

    latest_payload = _fetch_schema(
        state, session, subject_key, version="latest", strict=False
    )
    latest_snapshot = _normalise_schema_snapshot_payload(latest_payload)

    try:
        raw_versions = session.list_versions(subject_key) or []
    except SchemaRegistryError:
        raise

    versions: List[int] = []
    version_details: List[Dict[str, Any]] = []
    seen_versions: set[int] = set()
    scaffold_updates: Dict[int, Dict[str, Any]] = {}

    for value in raw_versions:
        try:
            number = int(value)
        except (TypeError, ValueError):
            continue
        if number in seen_versions:
            continue
        seen_versions.add(number)
        versions.append(number)

        cache_key = (subject_key, _version_key(number))
        cached_payload = state.schema_cache.get(cache_key)
        if cached_payload is None and isinstance(latest_payload, Mapping):
            latest_version = latest_payload.get("version")
            try:
                latest_number = int(str(latest_version))
            except (TypeError, ValueError):
                latest_number = None
            if latest_number == number:
                cached_payload = latest_payload

        detail_snapshot = _normalise_schema_snapshot_payload(cached_payload)
        detail_entry: Dict[str, Any] = {"version": number}
        for key, value in detail_snapshot.items():
            if key == "schema":
                continue
            detail_entry[key] = value
        version_details.append(detail_entry)

        if isinstance(cached_payload, Mapping):
            schema_id = cached_payload.get("id")
            if schema_id is not None:
                scaffold_updates.setdefault(number, {})["id"] = schema_id

    versions.sort()
    version_details.sort(key=lambda entry: entry.get("version", 0))

    with state.lock:
        scaffold = _ensure_schema_scaffold(state, subject_key)
        versions_map = scaffold.setdefault("versions", {})
        if isinstance(versions_map, MutableMapping):
            for number in versions:
                entry = versions_map.setdefault(number, {})
                if isinstance(entry, MutableMapping):
                    entry.update(scaffold_updates.get(number, {}))
        latest_number = latest_snapshot.get("version")
        if isinstance(latest_number, int):
            scaffold["latest"] = latest_number
        scaffold_copy = copy.deepcopy(scaffold)

    payload = {
        "subject": subject_key,
        "registry_identifier": registry_id,
        "versions": versions,
        "version_details": version_details,
        "latest": latest_snapshot,
        "schema_scaffold": scaffold_copy,
    }

    _debug_dump(
        "12-metadata",
        {
            "registry": registry_id,
            "subject": subject_key,
            "versions": versions,
        },
    )

    return payload


def get_subject_schema_version(
    session: SchemaRegistrySessionProtocol,
    subject: str,
    version: int | str,
) -> Mapping[str, Any]:
    registry_id = _resolve_registry_identifier(session)
    state = _get_registry_state(registry_id)
    _register_session(state, session)

    subject_key = (subject or "").strip()
    if not subject_key:
        raise ValueError("Provide a Schema Registry subject.")

    if version in (None, "", "latest"):
        version_value: str | int = "latest"
    else:
        try:
            version_value = int(str(version))
        except (TypeError, ValueError) as exc:
            raise ValueError("Schema version must be an integer.") from exc

    payload = _fetch_schema(
        state, session, subject_key, version=version_value, strict=True
    )
    snapshot = _normalise_schema_snapshot_payload(payload)
    snapshot.setdefault("version", snapshot.get("version") or version_value)
    snapshot["subject"] = subject_key
    snapshot["registry_identifier"] = registry_id

    _debug_dump(
        "12-version",
        {
            "registry": registry_id,
            "subject": subject_key,
            "version": _version_key(version_value),
        },
    )

    return snapshot


def reset_topic_mapping_state() -> None:
    with _STATE_LOCK:
        items = list(_REGISTRY_STATE.items())
        _REGISTRY_STATE.clear()

    for _identifier, state in items:
        state.worker_stop.set()
        state.worker_trigger.set()
        thread = state.worker_thread
        if thread and thread.is_alive():
            with suppress(Exception):
                thread.join(timeout=1.0)
        with state.lock:
            state.value_subjects.clear()
            state.key_subjects.clear()
            state.generic_subjects.clear()
            state.dropped_subjects.clear()
            state.topic_subjects.clear()
            state.schema_scaffold.clear()
            state.schema_cache.clear()
            state.pending_topics.clear()
            state.pending_generic_subjects.clear()
            state.session_ref = None
