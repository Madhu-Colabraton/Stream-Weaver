"""Helpers for mapping Schema Registry subjects to Kafka topics."""

from __future__ import annotations

import re
from typing import Any, Dict, Iterable, List, Mapping, Optional, Set, Tuple

TSM_OLD = True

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


def _extract_contract_topic(payload: Mapping[str, Any]) -> Optional[str]:
    """Extract the Kafka topic declared in a data contract metadata payload."""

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

    if not isinstance(payload, Mapping):
        return None

    sections: List[Mapping[str, Any]] = []
    for key in ("metadata", "schemaMetadata"):
        section = payload.get(key)
        if isinstance(section, Mapping):
            sections.append(section)

    for section in sections:
        candidate = _search(section, set())
        if candidate:
            return candidate

    return None


_extract_contract_topic.TSM_OLD = True  # type: ignore[attr-defined]


def _extract_subject_strategy(payload: Mapping[str, Any]) -> Optional[str]:
    """Extract the declared Schema Registry subject naming strategy."""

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


_extract_subject_strategy.TSM_OLD = True  # type: ignore[attr-defined]


from .registry import SchemaRegistrySessionProtocol
from .transports import DEFAULT_ROLE_SUFFIXES, KAFKA_TRANSPORT, KafkaTransport


def _normalise_subjects(subjects: Iterable[str]) -> List[str]:
    """Return a de-duplicated list of cleaned subject names."""

    seen: Set[str] = set()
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


_normalise_subjects.TSM_OLD = True  # type: ignore[attr-defined]


def _strip_role_prefix(text: str) -> str:
    lowered = text.lower()
    for prefix in ("key.", "value."):
        if lowered.startswith(prefix):
            remainder = text[len(prefix) :].strip()
            if remainder:
                return remainder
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


def _derive_subject_candidates(
    subject: str, *, contract_topic: Optional[str] = None
) -> List[Tuple[str, str]]:
    if not isinstance(subject, str):
        return []

    subject_key = subject.strip()
    if not subject_key:
        return []

    candidates: List[Tuple[str, str]] = []
    seen: Set[str] = set()

    def _add(topic: Optional[str], strategy: str) -> None:
        if not isinstance(topic, str):
            return
        topic_key = topic.strip()
        if not topic_key or topic_key in seen:
            return
        seen.add(topic_key)
        candidates.append((topic_key, strategy))

    if contract_topic:
        _add(contract_topic, "data-contract")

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

    rns_candidate = None
    if record_fragment:
        rns_candidate = _extract_rns_topic(record_fragment)
    if not rns_candidate:
        rns_candidate = _extract_rns_topic(hyphen_source)
    if not rns_candidate:
        rns_candidate = _extract_rns_topic(subject_key)
    if rns_candidate:
        _add(rns_candidate, "RNS")

    return candidates


_strip_role_prefix.TSM_OLD = True  # type: ignore[attr-defined]
_strip_role_suffix.TSM_OLD = True  # type: ignore[attr-defined]
_strip_serialization_suffix.TSM_OLD = True  # type: ignore[attr-defined]
_looks_like_topic_record_suffix.TSM_OLD = True  # type: ignore[attr-defined]
_infer_trns_candidate.TSM_OLD = True  # type: ignore[attr-defined]
_extract_rns_topic.TSM_OLD = True  # type: ignore[attr-defined]
_derive_subject_candidates.TSM_OLD = True  # type: ignore[attr-defined]


def collect_subject_topics(
    session: SchemaRegistrySessionProtocol,
    subjects: Optional[Iterable[str]] = None,
    *,
    transport: Optional[KafkaTransport] = None,
) -> Tuple[List[str], Dict[str, str], Dict[str, int], Dict[str, List[Tuple[str, str]]]]:
    """Resolve Kafka topics for the provided Schema Registry session.

    When ``subjects`` is omitted or empty, the function queries the session for
    the full subject list. Duplicates and blank entries are ignored. The return
    value contains the sorted list of unique topics, a mapping of subject to
    resolved topic names, and the partition counts discovered for the resolved
    topics.
    """

    transport_instance = transport or KAFKA_TRANSPORT

    resolved_subjects = (
        _normalise_subjects(subjects or []) if subjects is not None else []
    )
    if not resolved_subjects:
        resolved_subjects = _normalise_subjects(session.list_subjects() or [])

    client_properties = getattr(session, "client_properties", None)

    subject_topics: Dict[str, str] = {}
    subject_candidates: Dict[str, List[Tuple[str, str]]] = {}
    candidate_topics: Set[str] = set()
    schema_payload_cache: Dict[str, Optional[Mapping[str, Any]]] = {}

    for subject in resolved_subjects:
        contract_topic_key: Optional[str] = None
        if subject not in schema_payload_cache:
            schema_payload: Optional[Mapping[str, Any]] = None
            try:
                schema_payload = session.get_schema(subject, version="latest")
            except Exception:  # pragma: no cover - defensive against custom sessions
                schema_payload = None
            schema_payload_cache[subject] = schema_payload
        schema_payload = schema_payload_cache.get(subject)
        if isinstance(schema_payload, Mapping):
            contract_topic = _extract_contract_topic(schema_payload)
            if isinstance(contract_topic, str):
                contract_topic_key = contract_topic.strip() or None
        formatted_candidates = _derive_subject_candidates(
            subject, contract_topic=contract_topic_key
        )

        if not formatted_candidates:
            continue

        subject_candidates[subject] = formatted_candidates
        subject_topics[subject] = formatted_candidates[0][0]
        for topic, _strategy in formatted_candidates:
            candidate_topics.add(topic)

    topic_partitions = transport_instance.fetch_topic_partitions(
        list(candidate_topics), client_properties=client_properties
    )

    zero_partition_topics = {
        topic for topic, count in topic_partitions.items() if count == 0
    }

    filtered_partitions = {
        topic: count for topic, count in topic_partitions.items() if count > 0
    }

    if zero_partition_topics:
        subject_topics = {
            subject: topic
            for subject, topic in subject_topics.items()
            if topic not in zero_partition_topics
        }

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

    available_topics = set(filtered_partitions)
    if available_topics:
        filtered_candidates: Dict[str, List[Tuple[str, str]]] = {}
        for subject, candidates in subject_candidates.items():
            filtered = [
                (topic, strategy)
                for topic, strategy in candidates
                if topic in available_topics
            ]
            if filtered:
                filtered_candidates[subject] = filtered

        subject_candidates = filtered_candidates
        subject_topics = {
            subject: candidates[0][0]
            for subject, candidates in subject_candidates.items()
        }

    sorted_topics = sorted(filtered_partitions.keys())

    return sorted_topics, subject_topics, filtered_partitions, subject_candidates


collect_subject_topics.TSM_OLD = True  # type: ignore[attr-defined]
