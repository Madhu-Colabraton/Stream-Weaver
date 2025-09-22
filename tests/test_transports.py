import logging

import pytest

from stream_weaver.apps.transports import KafkaTransport


class StubMessage:
    def __init__(self, topic, partition, offset=7, timestamp=1_650_000_000):
        self._topic = topic
        self._partition = partition
        self._offset = offset
        self._timestamp = timestamp

    def topic(self):
        return self._topic

    def partition(self):
        return self._partition

    def offset(self):
        return self._offset

    def timestamp(self):
        return (0, self._timestamp)

from stream_weaver.apps.transports import KafkaTransport


@pytest.mark.parametrize(
    ("subject", "expected_topic", "expected_role"),
    [
        ("key.orders-key", "orders", "key"),
        ("Key.orders-key", "orders", "key"),
        ("KEY.orders-key", "orders", "key"),
        ("orders-value", "orders", "value"),
        ("value.orders-value", "orders", "value"),
        ("payments-com.example.Payment", "payments", None),
        ("  payments-com.example.Payment-key  ", "payments", "key"),
    ],
)
def test_derive_topic_from_subject_variants(subject, expected_topic, expected_role):
    transport = KafkaTransport(env={})
    topic, role = transport._derive_topic_from_subject(subject)
    assert topic == expected_topic
    assert role == expected_role


def test_derive_topic_from_subject_edge_cases(caplog):
    transport = KafkaTransport(env={})
    caplog.set_level(logging.DEBUG)

    topic, role = transport._derive_topic_from_subject(None)
    assert topic is None
    assert role is None
    assert any("not a string" in record.message for record in caplog.records)

    caplog.clear()

    topic, role = transport._derive_topic_from_subject("   ")
    assert topic is None
    assert role is None
    assert any(
        "empty after stripping" in record.message for record in caplog.records
    )

    caplog.clear()

    topic, role = transport._derive_topic_from_subject(" value.events ")
    assert topic is None
    assert role == "value"
    assert any("Topic inference failed" in record.message for record in caplog.records)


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
    subject, expected_topic, caplog
):
    env_key = (
        f"STREAM_WEAVER_KAFKA_TOPIC_"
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

    result = transport._resolve_topic(
        "manual-topic", subject, client_properties
    )

    assert result == expected_topic
    assert any("ignored in favour of inferred topic" in r.message for r in caplog.records)


def test_resolve_topic_configuration_precedence(caplog):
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

    caplog.set_level(logging.WARNING)

    transport_with_subject = KafkaTransport(env=env_with_subject)
    caplog.clear()
    assert (
        transport_with_subject._resolve_topic(
            explicit, subject, properties_with_defaults
        )
        == "env-subject"
    )
    assert any(
        "environment topic" in record.message for record in caplog.records
    )

    assert ack["status"] == "delivered"

    assert captured_configs
    config = captured_configs[0]
    assert config["bootstrap.servers"] == "kafka:9092"
    assert config["sasl.mechanism"] == "PLAIN"
    assert config["sasl.mechanisms"] == "PLAIN"


def test_kafka_transport_skips_without_bootstrap():
    transport = KafkaTransport(env={})
    ack = transport.send(
        {"headers": {}}, client_properties={}, subject="orders", session_id="sess-2"
    )
    assert ack["status"] == "skipped"
    assert "bootstrap" in ack["reason"].lower()


def test_kafka_transport_resolves_subject_specific_topic():
    produced = []

    caplog.clear()
    assert (
        transport_env_default._resolve_topic(
            explicit, subject, properties_with_defaults
        )
        == "props-default"
    )
    assert any(
        "producer default topic" in record.message for record in caplog.records
    )

    transport = KafkaTransport(
        env={"STREAM_WEAVER_KAFKA_TOPIC_PREFIX": "dev-"},
        producer_factory=factory,
    )
    record = {"headers": {"kafka": {}}}
    client_properties = {
        "bootstrap.servers": "kafka:19092",
        "streamweaver.producer.topic.stream-weaver.order-json": "orders-topic",
    }

    caplog.clear()
    assert (
        transport_env_default._resolve_topic(
            explicit, subject, properties_prefix_only
        )
        == "env-default"
    )
    assert any(
        "environment default topic" in record.message for record in caplog.records
    )

    env_prefix_only = {"STREAM_WEAVER_KAFKA_TOPIC_PREFIX": "env-prefix-"}
    transport_env_prefix = KafkaTransport(env=env_prefix_only)

    caplog.clear()
    assert (
        transport_env_prefix._resolve_topic(
            explicit, subject, properties_prefix_only
        )
        == f"props-prefix-{normalised_subject}"
    )
    assert any(
        "prefix-derived topic" in record.message for record in caplog.records
    )

    properties_none = {}
    caplog.clear()
    assert (
        transport_env_prefix._resolve_topic(
            explicit, subject, properties_none
        )
        == f"env-prefix-{normalised_subject}"
    )
    assert any(
        "prefix-derived topic" in record.message for record in caplog.records
    )

    assert kwargs["bootstrap_servers"] == "kafka:9092"
    assert kwargs["security_protocol"] == "SASL_SSL"
    assert kwargs["sasl_mechanism"] == "PLAIN"


@pytest.mark.parametrize(
    ("subject", "expected_topic", "expected_role"),
    [
        ("key.orders-key", "orders", "key"),
        ("Key.orders-key", "orders", "key"),
        ("KEY.orders-key", "orders", "key"),
        ("value.orders-value", "orders", "value"),
        ("VALUE.orders-value", "orders", "value"),
        ("orders-value", "orders", "value"),
        ("payments-com.example.Payment", "payments", None),
        ("payments-com.example.Payment-key", "payments", "key"),
    ],
)
def test_derive_topic_from_subject_variants(
    subject: str, expected_topic: str, expected_role: str | None
) -> None:
    transport = KafkaTransport(env={})
    topic, role = transport._derive_topic_from_subject(subject)
    assert topic == expected_topic
    assert role == expected_role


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
    env_key = (
        f"STREAM_WEAVER_KAFKA_TOPIC_"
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

    result = transport._resolve_topic(
        "manual-topic", subject, client_properties
    )

    assert result == expected_topic


def test_resolve_topic_configuration_precedence() -> None:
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

    transport_with_subject = KafkaTransport(env=env_with_subject)
    assert (
        transport_with_subject._resolve_topic(
            explicit, subject, properties_with_defaults
        )
        == "env-subject"
    )

    env_without_subject = {
        "STREAM_WEAVER_KAFKA_TOPIC": "env-default",
        "STREAM_WEAVER_KAFKA_TOPIC_PREFIX": "env-prefix-",
    }
    transport_env_default = KafkaTransport(env=env_without_subject)
    assert (
        transport_env_default._resolve_topic(
            explicit, subject, properties_with_defaults
        )
        == "props-default"
    )

    properties_prefix_only = {
        "streamweaver.producer.topic_prefix": "props-prefix-",
    }
    assert (
        transport_env_default._resolve_topic(
            explicit, subject, properties_prefix_only
        )
        == "env-default"
    )

    env_prefix_only = {"STREAM_WEAVER_KAFKA_TOPIC_PREFIX": "env-prefix-"}
    transport_env_prefix = KafkaTransport(env=env_prefix_only)
    assert (
        transport_env_prefix._resolve_topic(
            explicit, subject, properties_prefix_only
        )
        == f"props-prefix-{normalised_subject}"
    )

    properties_none: dict[str, str] = {}
    assert (
        transport_env_prefix._resolve_topic(
            explicit, subject, properties_none
        )
        == f"env-prefix-{normalised_subject}"
    )

    transport_manual = KafkaTransport(env={})
    assert (
        transport_manual._resolve_topic(explicit, subject, properties_none)
        == explicit
    )
