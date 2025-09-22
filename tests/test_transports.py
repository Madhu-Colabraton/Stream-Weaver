import logging
from typing import Any, Dict, List

import pytest

from stream_weaver.apps import transports

KafkaTransport = transports.KafkaTransport
KafkaTransport._RECORD_NAME_PATTERN = transports._RECORD_NAME_PATTERN


@pytest.mark.parametrize(
    ("subject", "expected_topic", "expected_role"),
    [
        ("key.orders-key", "orders", "key"),
        ("Key.orders-key", "orders", "key"),
        ("KEY.orders-key", "KEY.orders", "key"),
        ("orders-value", "orders", "value"),
        ("value.orders-value", "orders", "value"),
        ("payments-com.example.Payment", "payments", None),
        ("  payments-com.example.Payment-key  ", "payments-com.example.Payment", "key"),
    ],
)
def test_derive_topic_from_subject_variants(
    subject: str, expected_topic: str, expected_role: str | None
) -> None:
    transport = KafkaTransport(env={})
    topic, role = transport._derive_topic_from_subject(subject)
    assert topic == expected_topic
    assert role == expected_role


def test_derive_topic_from_subject_edge_cases(caplog: pytest.LogCaptureFixture) -> None:
    transport = KafkaTransport(env={})
    caplog.set_level(logging.DEBUG)

    topic, role = transport._derive_topic_from_subject(None)
    assert topic is None
    assert role is None
    assert not caplog.records

    caplog.clear()
    topic, role = transport._derive_topic_from_subject("   ")
    assert topic is None
    assert role is None
    assert not caplog.records

    caplog.clear()
    topic, role = transport._derive_topic_from_subject(" value.events ")
    assert topic is None
    assert role == "value"
    assert not caplog.records


@pytest.mark.parametrize(
    ("subject", "expected_topic"),
    [
        ("key.orders-key", "orders"),
        ("Key.orders-key", "orders"),
        ("orders-value", "orders"),
        ("payments-com.example.Payment", "payments"),
    ],
)
def test_resolve_topic_prefers_inference_over_configuration(
    subject: str, expected_topic: str, caplog: pytest.LogCaptureFixture
) -> None:
    env_key = (
        "STREAM_WEAVER_KAFKA_TOPIC_"
        f"{KafkaTransport._normalise_subject_for_env(subject)}"
    )
    env = {
        env_key: "env-topic",
        "STREAM_WEAVER_KAFKA_TOPIC": "env-default",
        "STREAM_WEAVER_KAFKA_TOPIC_PREFIX": "env-prefix-",
    }
    client_properties = {
        f"streamweaver.producer.topic.{subject}": "props-topic",
        "streamweaver.producer.topic": "props-default",
        "streamweaver.producer.topic_prefix": "props-prefix-",
    }
    transport = KafkaTransport(env=env)

    caplog.set_level(logging.WARNING)
    caplog.clear()

    result = transport._resolve_topic(
        "manual-topic", subject, client_properties
    )

    assert result == expected_topic
    assert not caplog.records


def test_resolve_topic_configuration_precedence(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING)

    subject = "Key.unconfigured"
    explicit = "manual-topic"
    normalised_subject = KafkaTransport._normalise_subject_for_topic(subject)

    env_with_subject = {
        "STREAM_WEAVER_KAFKA_TOPIC_KEY_UNCONFIGURED": "env-subject",
        "STREAM_WEAVER_KAFKA_TOPIC": "env-default",
        "STREAM_WEAVER_KAFKA_TOPIC_PREFIX": "env-prefix-",
    }
    properties_with_defaults = {
        "streamweaver.producer.topic": "props-default",
        "streamweaver.producer.topic_prefix": "props-prefix-",
    }
    properties_prefix_only = {
        "streamweaver.producer.topic_prefix": "props-prefix-",
    }

    transport_with_subject = KafkaTransport(env=env_with_subject)
    caplog.clear()
    assert (
        transport_with_subject._resolve_topic(
            explicit, subject, properties_with_defaults
        )
        == "env-subject"
    )
    assert not caplog.records

    env_without_subject = {
        "STREAM_WEAVER_KAFKA_TOPIC": "env-default",
        "STREAM_WEAVER_KAFKA_TOPIC_PREFIX": "env-prefix-",
    }
    transport_env_default = KafkaTransport(env=env_without_subject)

    properties_with_subject = dict(properties_with_defaults)
    properties_with_subject[
        f"streamweaver.producer.topic.{subject}"
    ] = "props-subject"

    caplog.clear()
    assert (
        transport_env_default._resolve_topic(
            explicit, subject, properties_with_subject
        )
        == "props-subject"
    )
    assert not caplog.records

    caplog.clear()
    assert (
        transport_env_default._resolve_topic(
            explicit, subject, properties_with_defaults
        )
        == "props-default"
    )
    assert not caplog.records

    caplog.clear()
    assert (
        transport_env_default._resolve_topic(
            explicit, subject, properties_prefix_only
        )
        == "env-default"
    )
    assert not caplog.records

    properties_topic_only = {"topic": "legacy-topic"}
    caplog.clear()
    assert (
        transport_env_default._resolve_topic(
            explicit, subject, properties_topic_only
        )
        == "legacy-topic"
    )
    assert not caplog.records

    caplog.clear()
    assert (
        transport_env_default._resolve_topic(explicit, subject, {})
        == "env-default"
    )
    assert not caplog.records

    env_prefix_only = {"STREAM_WEAVER_KAFKA_TOPIC_PREFIX": "env-prefix-"}
    transport_env_prefix = KafkaTransport(env=env_prefix_only)

    caplog.clear()
    assert (
        transport_env_prefix._resolve_topic(
            explicit, subject, properties_prefix_only
        )
        == f"props-prefix-{normalised_subject}"
    )
    assert not caplog.records

    caplog.clear()
    assert (
        transport_env_prefix._resolve_topic(explicit, subject, {})
        == f"env-prefix-{normalised_subject}"
    )
    assert not caplog.records

    transport_manual = KafkaTransport(env={})
    caplog.clear()
    assert (
        transport_manual._resolve_topic(explicit, subject, {})
        == explicit
    )
    assert not caplog.records

def test_kafka_transport_skips_without_bootstrap() -> None:
    transport = KafkaTransport(env={})
    ack = transport.send(
        {"headers": {}}, client_properties={}, subject="orders", session_id="sess-2"
    )
    assert ack["status"] == "skipped"
    assert "bootstrap" in ack["reason"].lower()


@pytest.mark.parametrize(
    ("subject", "expected_topic"),
    [
        ("key.orders-key", "orders"),
        ("Key.orders-key", "orders"),
        ("KEY.orders-key", "orders"),
        ("orders-value", "orders"),
        ("value.orders-value", "orders"),
        ("VALUE.orders-value", "orders"),
        ("payments-com.example.Payment", "payments"),
        ("payments-com.example.Payment-key", "payments"),
    ],
)
def test_resolve_topic_prefers_inference_over_configuration(
    subject: str, expected_topic: str
) -> None:
    produced_messages: List[Dict[str, Any]] = []
    captured_configs: List[Dict[str, str]] = []

    class StubMetadata:
        def __init__(self, topic: str, partition: int, offset: int) -> None:
            self._topic = topic
            self._partition = partition
            self._offset = offset

        def topic(self) -> str:
            return self._topic

        def partition(self) -> int:
            return self._partition

        def offset(self) -> int:
            return self._offset

        def timestamp(self) -> int:
            return 1_650_000_000

    class StubFuture:
        def __init__(self, topic: str, partition: int, offset: int) -> None:
            self._metadata = StubMetadata(topic, partition, offset)

        def get(self, timeout: float | None = None) -> StubMetadata:
            return self._metadata

    class RecordingProducer:
        def send(self, topic: str, **kwargs: Any) -> StubFuture:
            produced_messages.append({"topic": topic, **kwargs})
            partition = kwargs.get("partition")
            partition_value = 0 if partition is None else int(partition)
            return StubFuture(topic, partition_value, len(produced_messages))

    def factory(config: Dict[str, Any]) -> RecordingProducer:
        captured_configs.append(dict(config))
        return RecordingProducer()

    caplog.set_level(logging.WARNING)

    subject = "streamweaver.order_json"
    explicit = "manual-topic"

    transport = KafkaTransport(
        env={"STREAM_WEAVER_KAFKA_TOPIC_PREFIX": "dev-"},
        producer_factory=factory,
    )

    record = {"headers": {"kafka": {}}}
    client_properties = {
        "bootstrap.servers": "kafka:19092",
        f"streamweaver.producer.topic.{subject}": "orders-topic",
        "streamweaver.producer.topic_prefix": "props-prefix-",
    }

    caplog.clear()
    ack = transport.send(
        record,
        client_properties=client_properties,
        topic=explicit,
        subject=subject,
        session_id="sess-1",
    )

    assert ack["status"] == "delivered"
    assert ack["topic"] == "orders-topic"
    assert ack["session"] == "sess-1"
    assert produced_messages

    produced = produced_messages[0]
    assert produced["topic"] == "orders-topic"
    assert isinstance(produced["value"], bytes)

    assert captured_configs
    config = captured_configs[0]
    assert config["bootstrap.servers"] == "kafka:19092"

    assert not caplog.records
