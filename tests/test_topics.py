from __future__ import annotations

from typing import Any, Dict, Iterable, List, Mapping, Optional

import sys
import types

import pytest

httpx_module = types.ModuleType("httpx")


class _HTTPXResponse:  # pragma: no cover - stub
    pass


httpx_module.Response = _HTTPXResponse
sys.modules.setdefault("httpx", httpx_module)

cachetools_module = types.ModuleType("cachetools")


class _CacheStub(dict):
    def __init__(self, *args, **kwargs) -> None:  # pragma: no cover - stub
        super().__init__()


cachetools_module.TTLCache = _CacheStub
cachetools_module.LRUCache = _CacheStub
sys.modules.setdefault("cachetools", cachetools_module)

authlib_module = types.ModuleType("authlib")
authlib_integrations = types.ModuleType("authlib.integrations")
authlib_httpx_client = types.ModuleType("authlib.integrations.httpx_client")


class _AsyncOAuth2Client:  # pragma: no cover - stub
    def __init__(self, *args, **kwargs) -> None:
        pass


class _OAuth2Client:  # pragma: no cover - stub
    def __init__(self, *args, **kwargs) -> None:
        pass


authlib_httpx_client.AsyncOAuth2Client = _AsyncOAuth2Client
authlib_httpx_client.OAuth2Client = _OAuth2Client
authlib_integrations.httpx_client = authlib_httpx_client
authlib_module.integrations = authlib_integrations

sys.modules.setdefault("authlib", authlib_module)
sys.modules.setdefault("authlib.integrations", authlib_integrations)
sys.modules.setdefault("authlib.integrations.httpx_client", authlib_httpx_client)

from stream_weaver.apps.topic_mapping import (
    TSM_STRATEGY_CONTRACT,
    TSM_STRATEGY_RNS,
    TSM_STRATEGY_TNS,
    build_topic_subject_mapping,
    reset_topic_mapping_state,
)
from stream_weaver.core.sw_server_core import (
    SubjectsDictionary,
    TopicSubjectsMap,
    TopicsDictionary,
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


@pytest.fixture(autouse=True)
def _reset_sw_server_core_catalogues():
    TopicsDictionary._topics_store.clear()
    TopicsDictionary._id_to_topic.clear()
    TopicsDictionary._id_counter = 1
    SubjectsDictionary._subjects_store.clear()
    SubjectsDictionary._id_to_subject.clear()
    SubjectsDictionary._id_counter = 1
    TopicSubjectsMap._topic_subject_to_strategy.clear()
    TopicSubjectsMap._topic_to_subjects.clear()
    yield
    TopicsDictionary._topics_store.clear()
    TopicsDictionary._id_to_topic.clear()
    TopicsDictionary._id_counter = 1
    SubjectsDictionary._subjects_store.clear()
    SubjectsDictionary._id_to_subject.clear()
    SubjectsDictionary._id_counter = 1
    TopicSubjectsMap._topic_subject_to_strategy.clear()
    TopicSubjectsMap._topic_to_subjects.clear()


class DummyTransport:
    def __init__(self) -> None:
        self._env: Mapping[str, Any] = {}

    def fetch_topic_partitions(
        self, topics: Optional[Iterable[str]] = None, *, client_properties: Any = None
    ) -> Mapping[str, int]:  # pragma: no cover - trivial
        if topics is None:
            return {}
        return {topic: 1 for topic in topics}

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
    contract_topic_records = bundle["topic_subjects"].get("contract-topic", [])
    assert contract_topic_records
    primary_record = next(
        (record for record in contract_topic_records if record["subject"] == subject),
        None,
    )
    assert primary_record is not None
    assert primary_record["qualifier"] == "topic-found"
    candidates = bundle["subject_candidates"][subject]
    assert candidates[0] == ("contract-topic", TSM_STRATEGY_CONTRACT)
    assert any(strategy == TSM_STRATEGY_TNS for _, strategy in candidates)

    mapping_records = {
        (entry["topic_name"], entry["subject_name"]): entry["strategy"]
        for entry in TopicSubjectsMap.get_all_details()
    }
    assert mapping_records == {("contract-topic", subject): TSM_STRATEGY_CONTRACT}
    assert TopicsDictionary.get_topic_partitions_count_by_name("contract-topic") == 1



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

    assert bundle["topics"] == ["Customer"]
    customer_records = bundle["topic_subjects"].get("Customer", [])
    subjects_for_customer = {record["subject"] for record in customer_records}
    assert subjects_for_customer == {subject}
    assert bundle["topic_partitions"] == {"Customer": 1}
    candidates = bundle["subject_candidates"][subject]
    assert candidates
    assert all(strategy != TSM_STRATEGY_TNS for _topic, strategy in candidates)
    assert candidates[0] == ("Customer", TSM_STRATEGY_RNS)

    mapping_records = {
        (entry["topic_name"], entry["subject_name"]): entry["strategy"]
        for entry in TopicSubjectsMap.get_all_details()
    }
    assert mapping_records == {("Customer", subject): TSM_STRATEGY_RNS}
    customer_topic = TopicsDictionary.get_topic_by_name("Customer")
    assert customer_topic.partitions_count == 1
