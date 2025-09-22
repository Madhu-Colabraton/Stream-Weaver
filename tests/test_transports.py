import logging

import pytest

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

    transport_env_default = KafkaTransport(
        env={
            "STREAM_WEAVER_KAFKA_TOPIC": "env-default",
            "STREAM_WEAVER_KAFKA_TOPIC_PREFIX": "env-prefix-",
        }
    )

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

    properties_prefix_only = {
        "streamweaver.producer.topic_prefix": "props-prefix-",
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

    transport_manual = KafkaTransport(env={})
    assert (
        transport_manual._resolve_topic(explicit, subject, properties_none)
        == explicit
    )
