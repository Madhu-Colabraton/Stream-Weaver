from typing import Any, Iterable, List, Mapping, Optional

from stream_weaver.apps.topics import collect_subject_topics
from stream_weaver.apps.transports import KafkaTransport


class FakeSession:
    client_properties: Optional[Mapping[str, str]] = None

    def __init__(self, subjects: Iterable[str], payload: Mapping[str, Any]):
        self._subjects = list(subjects)
        self._payload = payload
        self.get_schema_calls: List[tuple[str, Optional[str | int]]] = []

    def list_subjects(self) -> List[str]:
        return list(self._subjects)

    def get_schema(self, subject: str, version: Optional[str | int] = None):
        self.get_schema_calls.append((subject, version))
        return self._payload


class DummyTransport:
    def resolve_topic(
        self,
        *,
        subject: str,
        client_properties: Any,
        subject_strategy: Optional[str] = None,
    ) -> Optional[str]:
        return None

    def _extract_configured_topic(
        self, subject: str, client_properties: Any
    ) -> Optional[str]:
        return None

    def infer_topic_candidates(
        self, subject: str, *, strategy: Optional[str] = None
    ):
        return [("heuristic-topic", "topic-name")]

    def fetch_topic_partitions(self, topics: List[str], client_properties: Any):
        return {topic: 1 for topic in topics}


def test_collect_subject_topics_prefers_contract_topic():
    payload = {"metadata": {"properties": {"topic": "contract-topic"}}}
    session = FakeSession(["example-value", "example-value"], payload)
    transport = DummyTransport()

    topics, subject_topics, partitions, subject_candidates = collect_subject_topics(
        session,
        subjects=["example-value", " example-value"],
        transport=transport,
    )

    assert session.get_schema_calls == [("example-value", "latest")]
    assert "contract-topic" in topics
    assert subject_topics == {"example-value": "contract-topic"}
    assert partitions["contract-topic"] == 1
    assert subject_candidates["example-value"][0] == ("contract-topic", "data-contract")
    assert any(strategy == "topic-name" for _, strategy in subject_candidates["example-value"])


class StrategyAwareTransport(KafkaTransport):
    def __init__(self) -> None:
        super().__init__(env={}, producer_factory=lambda _config: object())

    def perform_startup_check(self) -> None:  # pragma: no cover - overridden for tests
        return None

    def fetch_topic_partitions(
        self, topics: List[str], client_properties: Any
    ) -> Mapping[str, int]:
        return {topic: 1 for topic in topics}


def test_collect_subject_topics_respects_record_name_strategy() -> None:
    payload = {
        "metadata": {
            "subject": {
                "subjectNameStrategy": "io.confluent.kafka.serializers.subject.RecordNameStrategy"
            }
        }
    }
    session = FakeSession(["com.example.Customer"], payload)
    transport = StrategyAwareTransport()

    topics, subject_topics, partitions, subject_candidates = collect_subject_topics(
        session,
        subjects=["com.example.Customer"],
        transport=transport,
    )

    assert topics == ["Customer"]
    assert subject_topics == {"com.example.Customer": "Customer"}
    assert partitions == {"Customer": 1}
    assert subject_candidates["com.example.Customer"]
    assert all(
        strategy != "topic-name"
        for _topic, strategy in subject_candidates["com.example.Customer"]
    )
    assert subject_candidates["com.example.Customer"][0][1] == "record-name"
