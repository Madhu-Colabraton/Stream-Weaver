import importlib.util
import sys
import types
from typing import Any, Iterable, List, Mapping, Optional

sys.modules.setdefault("httpx", types.ModuleType("httpx"))

_original_find_spec = importlib.util.find_spec


def _mocked_find_spec(name: str, package: str | None = None):
    if name.startswith("confluent_kafka"):
        return None
    return _original_find_spec(name, package)


importlib.util.find_spec = _mocked_find_spec

from stream_weaver.apps import topic_mapping as topic_mapping_module

importlib.util.find_spec = _original_find_spec


class FakeSession:
    client_properties: Optional[Mapping[str, str]] = None

    def __init__(
        self,
        subjects: Iterable[str],
        payload: Mapping[str, Any],
        *,
        identifier: str,
    ) -> None:
        self._subjects = list(subjects)
        self._payload = payload
        self._identifier = identifier
        self.registry_identifier = f"inmemory://{identifier}"
        self.get_schema_calls: List[tuple[str, Optional[str | int]]] = []

    def list_subjects(self) -> List[str]:
        return list(self._subjects)

    def get_schema(self, subject: str, version: Optional[str | int] = None):
        self.get_schema_calls.append((subject, version))
        return self._payload


class DummyTransport:
    def __init__(self) -> None:
        self._env: Mapping[str, Any] = {}

    def fetch_topic_partitions(
        self, topics: List[str], *, client_properties: Any
    ) -> Mapping[str, int]:
        return {topic: 1 for topic in topics}


def test_topic_mapping_prefers_contract_topic() -> None:
    topic_mapping_module.reset_topic_mapping_state()

    payload = {"metadata": {"properties": {"topic": "contract-topic"}}}
    session = FakeSession(
        ["example-value", "example-value"],
        payload,
        identifier="contract",
    )
    transport = DummyTransport()

    bundle = topic_mapping_module.build_topic_subject_mapping(
        session,
        subjects=["example-value", " example-value"],
        transport=transport,
    )

    assert session.get_schema_calls == [("example-value", "latest")]
    assert "contract-topic" in bundle.topics
    assert bundle.subject_topics == {"example-value": "contract-topic"}
    assert bundle.topic_partitions["contract-topic"] == 1
    assert bundle.subject_candidates["example-value"][0] == (
        "contract-topic",
        topic_mapping_module.TSM_STRATEGY_CONTRACT,
    )
    assert any(
        strategy == topic_mapping_module.TSM_STRATEGY_TNS
        for _topic, strategy in bundle.subject_candidates["example-value"]
    )

    customer_records = bundle.topic_subjects["contract-topic"]
    assert any(
        record.get("strategy") == topic_mapping_module.TSM_STRATEGY_CONTRACT
        for record in customer_records
    )


def test_topic_mapping_respects_record_name_strategy() -> None:
    topic_mapping_module.reset_topic_mapping_state()

    payload = {
        "metadata": {
            "subject": {
                "subjectNameStrategy": "io.confluent.kafka.serializers.subject.RecordNameStrategy"
            }
        }
    }
    session = FakeSession(
        ["com.example.Customer"],
        payload,
        identifier="record-name",
    )
    transport = DummyTransport()

    bundle = topic_mapping_module.build_topic_subject_mapping(
        session,
        subjects=["com.example.Customer"],
        transport=transport,
    )

    assert "Customer" in bundle.topics
    assert bundle.subject_topics == {"com.example.Customer": "Customer"}
    assert bundle.topic_partitions["Customer"] == 1
    assert bundle.subject_candidates["com.example.Customer"]
    assert all(
        strategy != topic_mapping_module.TSM_STRATEGY_TNS
        for _topic, strategy in bundle.subject_candidates["com.example.Customer"]
    )
    assert (
        bundle.subject_candidates["com.example.Customer"][0][1]
        == topic_mapping_module.TSM_STRATEGY_RNS
    )
