"""Helpers for mapping Schema Registry subjects to Kafka topics."""

from __future__ import annotations

from typing import Iterable, List, Tuple, Dict, Set, Optional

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


def collect_subject_topics(
    session: SchemaRegistrySessionProtocol,
    subjects: Optional[Iterable[str]] = None,
    *,
    transport: Optional[KafkaTransport] = None,
) -> Tuple[List[str], Dict[str, str], Dict[str, int]]:
    """Resolve Kafka topics for the provided Schema Registry session.

    When ``subjects`` is omitted or empty, the function queries the session for
    the full subject list. Duplicates and blank entries are ignored. The return
    value contains the sorted list of unique topics, a mapping of subject to
    resolved topic names, and the partition counts discovered for the resolved
    topics.
    """

    transport_instance = transport or KAFKA_TRANSPORT

    resolved_subjects = _normalise_subjects(subjects or []) if subjects is not None else []
    if not resolved_subjects:
        resolved_subjects = _normalise_subjects(session.list_subjects() or [])

    client_properties = getattr(session, "client_properties", None)

    subject_topics: Dict[str, str] = {}
    unique_topics: List[str] = []
    seen_topics: Set[str] = set()

    for subject in resolved_subjects:
        topic = transport_instance.resolve_topic(subject=subject, client_properties=client_properties)
        if not topic:
            continue
        candidate = topic.strip()
        if not candidate:
            continue
        subject_topics[subject] = candidate
        if candidate not in seen_topics:
            seen_topics.add(candidate)
            unique_topics.append(candidate)

    unique_topics.sort()

    topic_partitions = transport_instance.fetch_topic_partitions(
        unique_topics, client_properties=client_properties
    )

    return unique_topics, subject_topics, topic_partitions
