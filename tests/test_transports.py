import pytest

from stream_weaver.apps.transports import KafkaTransport


@pytest.mark.parametrize(
    ("subject", "expected_topic", "expected_role"),
    [
        ("key.orders-key", "orders", "key"),
        ("Key.orders-key", "orders", "key"),
        ("orders-value", "orders", "value"),
        ("payments-com.example.Payment", "payments", None),
    ],
)
def test_derive_topic_from_subject_variants(subject, expected_topic, expected_role):
    transport = KafkaTransport(env={})
    topic, role = transport._derive_topic_from_subject(subject)
    assert topic == expected_topic
    assert role == expected_role


@pytest.mark.parametrize(
    ("subject", "expected_topic"),
    [
        ("key.orders-key", "orders"),
        ("Key.orders-key", "orders"),
        ("orders-value", "orders"),
        ("payments-com.example.Payment", "payments"),
    ],
)
def test_resolve_topic_prefers_inference_over_configuration(subject, expected_topic):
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


def test_resolve_topic_configuration_precedence():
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

    properties_none = {}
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
