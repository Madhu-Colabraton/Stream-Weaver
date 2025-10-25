import importlib.util
import sys
import types
from pathlib import Path
from typing import Any, Dict

import pytest

MODULE_NAME = "stream_weaver.apps.transports"
BASE_DIR = Path(__file__).resolve().parents[1]
MODULE_PATH = BASE_DIR / "stream_weaver" / "apps" / "transports.py"

if "stream_weaver" not in sys.modules:
    stream_weaver_pkg = types.ModuleType("stream_weaver")
    # type: ignore[attr-defined]
    stream_weaver_pkg.__path__ = [str(BASE_DIR / "stream_weaver")]
    sys.modules["stream_weaver"] = stream_weaver_pkg

if "stream_weaver.apps" not in sys.modules:
    apps_pkg = types.ModuleType("stream_weaver.apps")
    # type: ignore[attr-defined]
    apps_pkg.__path__ = [str(BASE_DIR / "stream_weaver" / "apps")]
    sys.modules["stream_weaver.apps"] = apps_pkg

if "stream_weaver.core" not in sys.modules:
    core_pkg = types.ModuleType("stream_weaver.core")
    # type: ignore[attr-defined]
    core_pkg.__path__ = [str(BASE_DIR / "stream_weaver" / "core")]
    sys.modules["stream_weaver.core"] = core_pkg

if "stream_weaver.core.sw_server_core" not in sys.modules:
    sw_module = types.ModuleType("stream_weaver.core.sw_server_core")

    class _StubTopicsDictionary:
        _topics_store: Dict[str, "_StubTopicsDictionary"] = {}
        _id_to_topic: Dict[int, "_StubTopicsDictionary"] = {}
        _id_counter: int = 1

        def __init__(self, identifier: int, topic_name: str, partitions_count: int) -> None:
            self.id = identifier
            self.topic_name = topic_name
            self.partitions_count = partitions_count

        @classmethod
        def get_or_create(
            cls, topic_name: str, partitions_count: int
        ) -> tuple["_StubTopicsDictionary", bool]:
            if topic_name in cls._topics_store:
                return cls._topics_store[topic_name], False
            instance = cls(cls._id_counter, topic_name, partitions_count)
            cls._topics_store[topic_name] = instance
            cls._id_to_topic[cls._id_counter] = instance
            cls._id_counter += 1
            return instance, True

        @classmethod
        def get_all(cls) -> list["_StubTopicsDictionary"]:
            return list(cls._topics_store.values())

        @classmethod
        def get_topic(cls, topic_id: int) -> "_StubTopicsDictionary":
            return cls._id_to_topic[topic_id]

        @classmethod
        def get_topic_id(cls, topic_name: str) -> int:
            return cls._topics_store[topic_name].id

        @classmethod
        def get_topic_partitions_count_by_name(cls, topic_name: str) -> int:
            return cls._topics_store[topic_name].partitions_count

    sw_module.TopicsDictionary = _StubTopicsDictionary
    sys.modules["stream_weaver.core.sw_server_core"] = sw_module

spec = importlib.util.spec_from_file_location(MODULE_NAME, MODULE_PATH)
if spec is None or spec.loader is None:  # pragma: no cover - defensive guard
    raise ImportError(
        f"Unable to load module spec for {MODULE_NAME} from {MODULE_PATH}"
    )

transports = importlib.util.module_from_spec(spec)
sys.modules[MODULE_NAME] = transports
spec.loader.exec_module(transports)
# type: ignore[attr-defined]
sys.modules["stream_weaver.apps"].transports = transports
# type: ignore[attr-defined]
sys.modules["stream_weaver"].apps = sys.modules["stream_weaver.apps"]

KafkaTransport = transports.KafkaTransport
TopicsDictionary = sys.modules["stream_weaver.core.sw_server_core"].TopicsDictionary


@pytest.fixture(autouse=True)
def reset_topics_dictionary() -> None:
    TopicsDictionary._topics_store.clear()
    TopicsDictionary._id_to_topic.clear()
    TopicsDictionary._id_counter = 1


@pytest.fixture
def kafka_transport() -> KafkaTransport:
    return KafkaTransport(env={}, producer_factory=lambda _: object())


def _patch_dispatch(transport: KafkaTransport) -> dict[str, Any]:
    captured: dict[str, Any] = {}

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
