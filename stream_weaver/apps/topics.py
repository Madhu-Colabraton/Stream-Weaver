"""Helpers for mapping Schema Registry subjects to Kafka topics."""

from __future__ import annotations

from typing import Any, Dict, Iterable, List, Mapping, Optional, Set, Tuple


TSM_OLD = True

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
from .transports import KAFKA_TRANSPORT, KafkaTransport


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
    subject_strategy_cache: Dict[str, Optional[str]] = {}

    for subject in resolved_subjects:
        contract_topic_key: Optional[str] = None
        subject_strategy: Optional[str] = subject_strategy_cache.get(subject)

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
            if subject not in subject_strategy_cache:
                subject_strategy_cache[subject] = _extract_subject_strategy(
                    schema_payload
                )
        elif subject not in subject_strategy_cache:
            subject_strategy_cache[subject] = None

        subject_strategy = subject_strategy_cache.get(subject)

        resolved_topic = transport_instance.resolve_topic(
            subject=subject,
            client_properties=client_properties,
            subject_strategy=subject_strategy,
        )
        configured_topic = None
        if hasattr(transport_instance, "_extract_configured_topic"):
            try:
                configured_topic = transport_instance._extract_configured_topic(  # type: ignore[attr-defined]
                    subject, client_properties
                )
            except Exception:  # pragma: no cover - defensive against custom transports
                configured_topic = None
        inferred = transport_instance.infer_topic_candidates(
            subject, strategy=subject_strategy
        )

        configured_topic_key: Optional[str] = None
        if isinstance(configured_topic, str):
            configured_topic_key = configured_topic.strip() or None

        inferred_candidates: List[Tuple[str, str]] = []
        for topic_candidate, strategy in inferred:
            topic_key = topic_candidate.strip()
            if not topic_key:
                continue
            inferred_candidates.append((topic_key, strategy))

        chosen_topic: Optional[str] = None
        chosen_strategy: Optional[str] = None
        if contract_topic_key:
            chosen_topic = contract_topic_key
            chosen_strategy = "data-contract"
        strategy_priority: Tuple[str, ...] = (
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
        seen_candidate_topics: Set[str] = set()

        if chosen_topic:
            if contract_topic_key and chosen_topic == contract_topic_key:
                primary_strategy = "data-contract"
            elif configured_topic_key and chosen_topic == configured_topic_key:
                primary_strategy = "configured"
            else:
                primary_strategy = chosen_strategy or ""
            formatted_candidates.append((chosen_topic, primary_strategy))
            seen_candidate_topics.add(chosen_topic)

        if (
            contract_topic_key
            and contract_topic_key not in seen_candidate_topics
            and contract_topic_key
        ):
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
            for topic, _strategy in formatted_candidates:
                candidate_topics.add(topic)

        if not chosen_topic:
            continue

        subject_topics[subject] = chosen_topic
        candidate_topics.add(chosen_topic)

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
