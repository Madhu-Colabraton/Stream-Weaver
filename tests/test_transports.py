import sys
import types
from pathlib import Path
from typing import Any, Dict

import pytest

BASE_DIR = Path(__file__).resolve().parents[1]
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

_ORIGINAL_CONFLUENT = sys.modules.get("confluent_kafka")
_ORIGINAL_CONFLUENT_ADMIN = sys.modules.get("confluent_kafka.admin")
_ORIGINAL_CONFLUENT_SCHEMA = sys.modules.get("confluent_kafka.schema_registry")

if "confluent_kafka" not in sys.modules:
    confluent_stub = types.ModuleType("confluent_kafka")
    confluent_stub.__path__ = []

    class DummyProducer:
        def __init__(self, *_args, **_kwargs) -> None:
            pass

    confluent_stub.Producer = DummyProducer  # type: ignore[attr-defined]
    admin_stub = types.ModuleType("confluent_kafka.admin")

    class DummyAdminClient:
        def __init__(self, *_args, **_kwargs) -> None:
            pass

        def list_topics(self, *_args, **_kwargs) -> None:  # pragma: no cover - stub
            return None

    class DummyClusterMetadata:
        pass

    admin_stub.AdminClient = DummyAdminClient
    admin_stub.ClusterMetadata = DummyClusterMetadata

    schema_stub = types.ModuleType("confluent_kafka.schema_registry")

    class DummySchemaRegistryClient:
        def __init__(self, *_args, **_kwargs) -> None:
            pass

    schema_stub.SchemaRegistryClient = DummySchemaRegistryClient

    sys.modules["confluent_kafka"] = confluent_stub
    sys.modules["confluent_kafka.admin"] = admin_stub
    sys.modules["confluent_kafka.schema_registry"] = schema_stub

from stream_weaver.apps.transports import KafkaTransport
from stream_weaver.core.sw_server_core import TopicsDictionary


@pytest.fixture(scope="module", autouse=True)
def restore_confluent_module() -> None:
    yield
    if _ORIGINAL_CONFLUENT is None:
        sys.modules.pop("confluent_kafka", None)
    else:
        sys.modules["confluent_kafka"] = _ORIGINAL_CONFLUENT
    if _ORIGINAL_CONFLUENT_ADMIN is None:
        sys.modules.pop("confluent_kafka.admin", None)
    else:
        sys.modules["confluent_kafka.admin"] = _ORIGINAL_CONFLUENT_ADMIN
    if _ORIGINAL_CONFLUENT_SCHEMA is None:
        sys.modules.pop("confluent_kafka.schema_registry", None)
    else:
        sys.modules["confluent_kafka.schema_registry"] = _ORIGINAL_CONFLUENT_SCHEMA


@pytest.fixture(autouse=True)
def reset_topics_dictionary() -> None:
    TopicsDictionary._topics_store.clear()
    TopicsDictionary._id_to_topic.clear()
    TopicsDictionary._id_counter = 1


@pytest.fixture
def kafka_transport() -> KafkaTransport:
    return KafkaTransport(env={}, producer_factory=lambda _: object())


def _patch_dispatch(transport: KafkaTransport) -> Dict[str, Any]:
    captured: Dict[str, Any] = {}

    def fake_dispatch(
        self,
        producer: Any,
        *,
        topic: str,
        value: bytes,
        headers: tuple,
        partition: int | None,
        key: bytes | None,
    ) -> Dict[str, Any]:
        captured.update(
            {
                "producer": producer,
                "topic": topic,
                "value": value,
                "headers": headers,
                "partition": partition,
                "key": key,
            }
        )
        return {"status": "delivered", "topic": topic, "partition": partition}

    transport._dispatch = types.MethodType(fake_dispatch, transport)  # type: ignore[attr-defined]
    return captured


def test_startup_producer_initialisation_reuses_cached_instance(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fake_client_properties() -> Dict[str, str]:
        return {"bootstrap.servers": "kafka:9092"}

    class CountingProducer:
        calls = 0

        def __init__(self, config: Dict[str, str]) -> None:
            CountingProducer.calls += 1
            self.config = dict(config)

    monkeypatch.setattr(
        "stream_weaver.apps.transports.get_kafka_client_properties",
        fake_client_properties,
    )
    monkeypatch.setattr("confluent_kafka.Producer", CountingProducer)

    transport = KafkaTransport(env={})
    assert CountingProducer.calls == 1

    config = transport._build_producer_config({"bootstrap.servers": "kafka:9092"})
    assert config is not None

    producer = transport._get_producer(config)
    assert producer is transport._startup_producer
    assert CountingProducer.calls == 1


def test_startup_producer_failure_raises_runtime_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fake_client_properties() -> Dict[str, str]:
        return {"bootstrap.servers": "kafka:9092"}

    class Boom(Exception):
        pass

    def failing_producer(_config: Dict[str, str]) -> None:
        raise Boom("cannot connect")

    monkeypatch.setattr(
        "stream_weaver.apps.transports.get_kafka_client_properties",
        fake_client_properties,
    )
    monkeypatch.setattr("confluent_kafka.Producer", failing_producer)

    with pytest.raises(RuntimeError) as excinfo:
        KafkaTransport(env={})

    message = str(excinfo.value)
    assert "startup" in message.lower()
    assert "cannot connect" in message


def test_send_skips_when_topic_missing(kafka_transport: KafkaTransport) -> None:
    ack = kafka_transport.send(
        {},
        client_properties={"bootstrap.servers": "kafka:9092"},
        payload=b"sample",
    )
    assert ack == {
        "status": "skipped",
        "reason": "Kafka topic not provided.",
    }


def test_send_skips_for_invalid_topic_id(kafka_transport: KafkaTransport) -> None:
    ack = kafka_transport.send(
        {},
        client_properties={"bootstrap.servers": "kafka:9092"},
        topic_id="not-an-int",
        payload=b"sample",
    )
    assert ack["status"] == "skipped"
    assert ack["reason"] == "Kafka topic identifier must be an integer."


def test_send_resolves_topic_from_identifier(kafka_transport: KafkaTransport) -> None:
    topic_entry, _ = TopicsDictionary.get_or_create("orders", 3)
    captured = _patch_dispatch(kafka_transport)

    ack = kafka_transport.send(
        {},
        client_properties={"bootstrap.servers": "kafka:9092"},
        topic_id=topic_entry.id,
        payload=b"payload",
    )

    assert ack["status"] == "delivered"
    assert ack["topic"] == "orders"
    assert ack["topic_id"] == topic_entry.id
    assert captured["topic"] == "orders"
    assert captured["value"] == b"payload"


def test_send_resolves_topic_name_to_identifier(kafka_transport: KafkaTransport) -> None:
    topic_entry, _ = TopicsDictionary.get_or_create("payments", 4)
    captured = _patch_dispatch(kafka_transport)

    ack = kafka_transport.send(
        {},
        client_properties={"bootstrap.servers": "kafka:9092"},
        topic="payments",
        payload=b"body",
    )

    assert ack["status"] == "delivered"
    assert ack["topic"] == "payments"
    assert ack["topic_id"] == topic_entry.id
    assert captured["topic"] == "payments"


def test_fetch_topic_partitions_from_dictionary(kafka_transport: KafkaTransport) -> None:
    TopicsDictionary.get_or_create("alpha", 2)
    TopicsDictionary.get_or_create("beta", 5)

    all_partitions = kafka_transport.fetch_topic_partitions(None)
    assert all_partitions == {"alpha": 2, "beta": 5}

    subset_partitions = kafka_transport.fetch_topic_partitions(["beta", "gamma"])
    assert subset_partitions == {"beta": 5}
