import json
from typing import Any, Mapping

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


class StubProducer:
    def __init__(self, config, sink):
        self.config = dict(config)
        self._sink = sink

    def produce(self, **kwargs):
        callback = kwargs.pop("on_delivery", None) or kwargs.pop("callback", None)
        self._sink.append(dict(kwargs))
        if callback:
            message = StubMessage(kwargs.get("topic"), kwargs.get("partition"))
            callback(None, message)

    def poll(self, *_args, **_kwargs):
        return 0

    def flush(self, *_args, **_kwargs):
        return 0


def test_kafka_transport_uses_properties_for_configuration():
    produced = []
    captured_configs = []

    def factory(config):
        captured_configs.append(dict(config))
        return StubProducer(config, produced)

    transport = KafkaTransport(env={}, producer_factory=factory)

    record = {
        "kind": "json",
        "instance": {"order_id": 1},
        "headers": {"kafka": {"trace-id": "abc-123"}},
        "transport": {
            "session": "sess-1",
            "subject": "stream-weaver.order-json",
            "topic": "orders",
            "partition": 1,
            "key": "order-1",
        },
    }

    ack = transport.send(
        record,
        client_properties={
            "bootstrap.servers": "kafka:9092",
            "sasl.username": "svc",
            "sasl.password": "secret",
            "security.protocol": "SASL_SSL",
            "sasl.mechanism": "PLAIN",
            "streamweaver.producer.topic": "orders",
        },
        partition=1,
        key="order-1",
        subject="stream-weaver.order-json",
        session_id="sess-1",
    )

    assert ack["status"] == "delivered"
    assert ack["topic"] == "orders"
    assert ack["partition"] == 1
    assert ack["session"] == "sess-1"

    assert captured_configs[0]["bootstrap.servers"] == "kafka:9092"
    assert captured_configs[0]["sasl.username"] == "svc"
    assert captured_configs[0]["sasl.password"] == "secret"

    assert produced[0]["topic"] == "orders"
    assert produced[0]["partition"] == 1
    assert produced[0]["key"] == b"order-1"

    headers = produced[0]["headers"]
    assert ("trace-id", b"abc-123") in headers

    payload = json.loads(produced[0]["value"].decode("utf-8"))
    assert payload["transport"]["session"] == "sess-1"


def test_kafka_transport_includes_kerberos_configuration():
    produced = []
    captured_configs = []

    def factory(config):
        captured_configs.append(dict(config))
        return StubProducer(config, produced)

    transport = KafkaTransport(env={}, producer_factory=factory)

    kerberos_properties = {
        "bootstrap.servers": "kafka:19092",
        "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanism": "GSSAPI",
        "sasl.kerberos.keytab": "/etc/security/keytabs/app.keytab",
        "sasl.kerberos.principal": "svc/app@EXAMPLE.COM",
        "sasl.kerberos.service.name": "kafka",
        "sasl.kerberos.kinit.cmd": "/usr/bin/kinit -R",
        "sasl.kerberos.min.time.before.relogin": "60000",
        "streamweaver.producer.topic": "kerberos-orders",
    }

    ack = transport.send(
        {"headers": {}},
        client_properties=kerberos_properties,
        subject="stream-weaver.order-json",
        session_id="sess-kerberos",
    )

    assert ack["status"] == "delivered"
    assert ack["topic"] == "kerberos-orders"
    assert captured_configs

    config = captured_configs[0]
    for key in [
        "sasl.kerberos.keytab",
        "sasl.kerberos.principal",
        "sasl.kerberos.service.name",
        "sasl.kerberos.kinit.cmd",
        "sasl.kerberos.min.time.before.relogin",
    ]:
        assert config[key] == kerberos_properties[key]


def test_kafka_transport_excludes_kerberos_env_for_plain_mechanism():
    produced = []
    captured_configs = []

    def factory(config):
        captured_configs.append(dict(config))
        return StubProducer(config, produced)

    env = {
        "STREAM_WEAVER_KAFKA_BOOTSTRAP_SERVERS": "kafka:9092",
        "STREAM_WEAVER_KAFKA_SASL_KERBEROS_KEYTAB": "/etc/security/keytabs/app.keytab",
        "STREAM_WEAVER_KAFKA_SASL_KERBEROS_KINIT_CMD": "/usr/bin/kinit -R",
    }

    transport = KafkaTransport(env=env, producer_factory=factory)

    ack = transport.send(
        {"headers": {}},
        client_properties={
            "security.protocol": "SASL_SSL",
            "sasl.mechanism": "PLAIN",
            "sasl.username": "svc",
            "sasl.password": "secret",
            "streamweaver.producer.topic": "plain-orders",
        },
        subject="stream-weaver.order-json",
        session_id="sess-plain",
    )

    assert ack["status"] == "delivered"

    assert captured_configs
    config = captured_configs[0]
    assert config["bootstrap.servers"] == "kafka:9092"
    assert config["sasl.mechanism"] == "PLAIN"
    assert "sasl.kerberos.keytab" not in config
    assert "sasl.kerberos.kinit.cmd" not in config


def test_kafka_transport_supports_sasl_mechanisms_alias() -> None:
    produced: list[dict[str, Any]] = []
    captured_configs: list[dict[str, str]] = []

    def factory(config: Mapping[str, str]) -> StubProducer:
        captured_configs.append(dict(config))
        return StubProducer(config, produced)

    env = {
        "STREAM_WEAVER_KAFKA_BOOTSTRAP_SERVERS": "kafka:9092",
        "STREAM_WEAVER_KAFKA_SASL_MECHANISM": "GSSAPI",
    }

    transport = KafkaTransport(env=env, producer_factory=factory)

    ack = transport.send(
        {"headers": {}},
        client_properties={
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "PLAIN",
            "sasl.username": "svc",
            "sasl.password": "secret",
            "streamweaver.producer.topic": "alias-orders",
        },
        subject="stream-weaver.order-json",
        session_id="sess-alias",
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

    def factory(config):
        return StubProducer(config, produced)

    transport = KafkaTransport(
        env={"STREAM_WEAVER_KAFKA_TOPIC_PREFIX": "dev-"},
        producer_factory=factory,
    )
    record = {"headers": {"kafka": {}}}
    client_properties = {
        "bootstrap.servers": "kafka:19092",
        "streamweaver.producer.topic.stream-weaver.order-json": "orders-topic",
    }

    ack = transport.send(
        record,
        client_properties=client_properties,
        subject="stream-weaver.order-json",
        session_id="sess-3",
    )

    assert ack["topic"] == "orders-topic"
    assert produced[0]["topic"] == "orders-topic"


def test_translate_for_kafka_python_handles_sasl_mechanisms_alias() -> None:
    kwargs = KafkaTransport._translate_for_kafka_python(
        {
            "bootstrap.servers": "kafka:9092",
            "sasl.mechanisms": "PLAIN",
            "security.protocol": "SASL_SSL",
        }
    )

    assert kwargs["bootstrap_servers"] == "kafka:9092"
    assert kwargs["security_protocol"] == "SASL_SSL"
    assert kwargs["sasl_mechanism"] == "PLAIN"


@pytest.mark.parametrize(
    ("subject", "expected_topic", "expected_role"),
    [
        ("key.orders-key", "orders", "key"),
        ("Key.orders-key", "orders", "key"),
        ("orders-value", "orders", "value"),
        ("payments-com.example.Payment", "payments", None),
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
        ("orders-value", "orders"),
        ("payments-com.example.Payment", "payments"),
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
