from __future__ import annotations

from typing import Any, Dict, Iterable, List, Mapping, Optional

from stream_weaver.apps.topic_mapping import (
    TSM_STRATEGY_CONTRACT,
    TSM_STRATEGY_RNS,
    TSM_STRATEGY_TNS,
    build_topic_subject_mapping,
    reset_topic_mapping_state,
)


class DummySession:
    def __init__(
        self,
        subjects: Iterable[str],
        payloads: Mapping[str, Mapping[str, Any]],
        *,
        identifier: str,
        client_properties: Optional[Mapping[str, str]] = None,
    ) -> None:
        self._subjects = [subject for subject in subjects]
        self._payloads: Dict[str, Mapping[str, Any]] = {
            subject: dict(payload)
            for subject, payload in payloads.items()
        }
        self.base_url = identifier
        self.registry_identifier = identifier
        self.client_properties = dict(client_properties or {})
        self.get_schema_calls: List[tuple[str, Optional[str | int]]] = []

    def list_subjects(self) -> List[str]:
        return list(self._subjects)

    def list_versions(self, subject: str) -> List[int]:  # pragma: no cover - stub
        if subject in self._payloads:
            return [1]
        return []

    def get_schema(self, subject: str, version: Optional[str | int] = None):
        self.get_schema_calls.append((subject, version))
        payload = self._payloads.get(subject)
        if payload is None:
            raise KeyError(subject)
        return dict(payload)


class DummyTransport:
    def __init__(self) -> None:
        self._env: Mapping[str, Any] = {}

    def fetch_topic_partitions(
        self, topics: Optional[Iterable[str]] = None, *, client_properties: Any = None
    ) -> Mapping[str, int]:  # pragma: no cover - trivial
        if topics is None:
            return {}
        return {topic: 1 for topic in topics}

def test_topic_mapping_respects_record_name_strategy() -> None:
    topic_mapping_module.reset_topic_mapping_state()

def _make_schema_payload(metadata: Mapping[str, Any]) -> Mapping[str, Any]:
    return {
        "id": 1,
        "version": 1,
        "schema": "{}",
        "metadata": metadata,
    }


def test_topic_mapping_prefers_contract_topic() -> None:
    subject = "example-value"
    payloads = {
        subject: _make_schema_payload({"properties": {"topic": "contract-topic"}})
    }
    session = DummySession([subject, subject], payloads, identifier="dummy://contract")
    transport = DummyTransport()

    try:
        bundle = build_topic_subject_mapping(
            session,
            subjects=[subject, f" {subject}"],
            transport=transport,
        )
    finally:
        reset_topic_mapping_state()

    assert session.get_schema_calls == [(subject, "latest")]
    contract_topic_records = bundle.topic_subjects.get("contract-topic", [])
    assert contract_topic_records
    primary_record = next(
        (record for record in contract_topic_records if record["subject"] == subject),
        None,
    )
    assert primary_record is not None
    assert primary_record["qualifier"] == "topic-found"
    candidates = bundle.subject_candidates[subject]
    assert candidates[0] == ("contract-topic", TSM_STRATEGY_CONTRACT)
    assert any(strategy == TSM_STRATEGY_TNS for _, strategy in candidates)


def test_topic_mapping_respects_record_name_strategy() -> None:
    subject = "com.example.Customer"
    metadata = {
        "subject": {
            "subjectNameStrategy": "io.confluent.kafka.serializers.subject.RecordNameStrategy"
        }
    }
    payloads = {subject: _make_schema_payload(metadata)}
    session = DummySession([subject], payloads, identifier="dummy://record-name")
    transport = DummyTransport()

    try:
        bundle = build_topic_subject_mapping(
            session,
            subjects=[subject],
            transport=transport,
        )
    finally:
        reset_topic_mapping_state()

    assert bundle.topics == ["Customer"]
    customer_records = bundle.topic_subjects.get("Customer", [])
    subjects_for_customer = {record["subject"] for record in customer_records}
    assert subjects_for_customer == {subject}
    assert bundle.topic_partitions == {"Customer": 1}
    candidates = bundle.subject_candidates[subject]
    assert candidates
    assert all(strategy != TSM_STRATEGY_TNS for _topic, strategy in candidates)
    assert candidates[0] == ("Customer", TSM_STRATEGY_RNS)
