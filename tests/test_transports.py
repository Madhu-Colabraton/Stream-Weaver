import json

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


def test_kafka_transport_skips_without_bootstrap():
    transport = KafkaTransport(env={})
    ack = transport.send({"headers": {}}, client_properties={}, subject="orders", session_id="sess-2")
    assert ack["status"] == "skipped"
    assert "bootstrap" in ack["reason"].lower()


def test_kafka_transport_resolves_subject_specific_topic():
    produced = []

    def factory(config):
        return StubProducer(config, produced)

    transport = KafkaTransport(env={"STREAM_WEAVER_KAFKA_TOPIC_PREFIX": "dev-"}, producer_factory=factory)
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
