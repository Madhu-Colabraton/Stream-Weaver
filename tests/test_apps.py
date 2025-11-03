import json
import logging
import pathlib
import struct
from io import BytesIO
from typing import Any, Dict

import pytest

from fastavro import parse_schema, schemaless_writer

from stream_weaver import create_app
from stream_weaver.apps.kafka_consumer import (
    SUBSCRIPTIONS,
    SubscriptionState,
    _build_consumer_config,
    _decode_avro_consumer_value,
    _find_next_message,
)
from stream_weaver.core.sw_server_core import (
    SchemasDictionary,
    SubjectsDictionary,
    SubjectsSchemasMap,
    TopicsDictionary,
)


class SchemaCatalogBuilder:
    def __init__(self, tmp_path: pathlib.Path) -> None:
        self.tmp_path = tmp_path

    @staticmethod
    def reset_state() -> None:
        TopicsDictionary._topics_store.clear()
        TopicsDictionary._id_to_topic.clear()
        TopicsDictionary._id_counter = 1
        SubjectsDictionary._subjects_store.clear()
        SubjectsDictionary._id_to_subject.clear()
        SubjectsDictionary._id_counter = 1
        SchemasDictionary._id_to_schema.clear()
        SchemasDictionary._schema_id_to_schema.clear()
        SchemasDictionary._id_counter = 1
        SubjectsSchemasMap._subject_to_schemas.clear()
        SubjectsSchemasMap._schema_to_subjects.clear()

    def reset(self) -> None:
        self.reset_state()

    def add_topic(self, topic_name: str, partitions: int = 1) -> None:
        topic_entry, _ = TopicsDictionary.get_or_create(topic_name, partitions)
        return topic_entry

    def add_subject_schema(
        self,
        subject_name: str,
        schema_text: str,
        *,
        schema_id: int,
        version: int,
        schema_name: str,
        schema_type: str = "AVRO",
    ):
        subject_entry, _ = SubjectsDictionary.get_or_create(subject_name)
        cache_file = self.tmp_path / f"{schema_id}.{schema_type}.sch_cache"
        cache_file.write_text(schema_text, encoding="utf-8")
        schema_entry, _ = SchemasDictionary.get_or_create(
            schema_id,
            version,
            schema_name,
            schema_type,
            str(cache_file),
        )
        SubjectsSchemasMap.add_mapping(subject_entry.id, schema_entry.schema_id)
        return subject_entry, schema_entry

SAMPLE_AVRO_SCHEMA = json.dumps(
    {
        "type": "record",
        "name": "Customer",
        "fields": [
            {"name": "customer_id", "type": "string"},
            {"name": "email", "type": "string"},
        ],
    }
)


def _build_avro_wire_payload(schema_id: int, record: Dict[str, Any]) -> bytes:
    schema_dict = json.loads(SAMPLE_AVRO_SCHEMA)
    parsed_schema = parse_schema(schema_dict)
    buffer = BytesIO()
    schemaless_writer(buffer, parsed_schema, record)
    return b"\x00" + struct.pack(">I", schema_id) + buffer.getvalue()


@pytest.fixture
def client():
    app = create_app()
    app.config.update(TESTING=True)
    with app.test_client() as client:
        yield client


@pytest.fixture
def schema_catalog(tmp_path):
    builder = SchemaCatalogBuilder(tmp_path)
    builder.reset()
    yield builder
    builder.reset()


@pytest.fixture(autouse=True)
def clear_subscriptions():
    SUBSCRIPTIONS.clear()
    yield
    SUBSCRIPTIONS.clear()


@pytest.fixture(autouse=True)
def stub_kafka_env(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("STREAM_WEAVER_KAFKA_BOOTSTRAP_SERVERS", "stub:9092")
    from stream_weaver.core import sw_server_core

    original_properties = dict(sw_server_core._KAFKA_CLIENT_PROPERTIES)
    sw_server_core._KAFKA_CLIENT_PROPERTIES = {"bootstrap.servers": "stub:9092"}
    yield
    monkeypatch.delenv("STREAM_WEAVER_KAFKA_BOOTSTRAP_SERVERS", raising=False)
    sw_server_core._KAFKA_CLIENT_PROPERTIES = original_properties


def _prepare_catalog(builder: SchemaCatalogBuilder) -> Dict[str, Any]:
    topic = "customers"
    subject = "customers-value"
    schema_id = 1
    topic_entry = builder.add_topic(topic, partitions=3)
    subject_entry, schema_entry = builder.add_subject_schema(
        subject,
        SAMPLE_AVRO_SCHEMA,
        schema_id=schema_id,
        version=1,
        schema_name="Customer",
        schema_type="AVRO",
    )
    return {
        "topic": topic,
        "topic_id": topic_entry.id,
        "subject": subject,
        "schema_id": schema_entry.schema_id,
        "subject_id": subject_entry.id,
    }


def test_topics_api_returns_minimal_payload(client, schema_catalog):
    schema_catalog.add_topic("orders", partitions=3)
    schema_catalog.add_topic("accounts", partitions=2)

    response = client.get("/kafka-producer/api/topics")

    assert response.status_code == 200
    payload = response.get_json()

    assert set(payload.keys()) == {"topics", "generated_at"}
    topics = payload["topics"]
    assert isinstance(topics, list)
    assert [entry["topic_name"] for entry in topics] == ["accounts", "orders"]
    partitions = {entry["topic_name"]: entry["partitions_count"] for entry in topics}
    assert partitions == {"accounts": 2, "orders": 3}
    ids = [entry["topic_id"] for entry in topics]
    assert all(isinstance(item, int) and item > 0 for item in ids)
    assert len(set(ids)) == len(ids)
    assert isinstance(payload["generated_at"], str) and payload["generated_at"]


def test_build_consumer_config_defaults(schema_catalog):
    identifiers = _prepare_catalog(schema_catalog)

    config = _build_consumer_config(
        "sub-123",
        offset_mode="latest",
        consumer_properties=None,
    )

    assert config["group.id"] == "stream-weaver-shared"
    assert config["enable.auto.commit"] is False
    assert config["enable.auto.offset.store"] is False
    assert config["auto.offset.reset"] == "latest"


def test_build_consumer_config_applies_override(schema_catalog):
    _prepare_catalog(schema_catalog)

    override = {"bootstrap.servers": "override:9092", "group.id": "custom"}
    config = _build_consumer_config(
        "sub-456",
        offset_mode="beginning",
        consumer_properties=override,
    )

    assert config["bootstrap.servers"] == "override:9092"
    assert config["group.id"] == "custom"
    assert config["auto.offset.reset"] == "earliest"


def test_api_subscribe_uses_catalogue(client, schema_catalog):
    identifiers = _prepare_catalog(schema_catalog)

    response = client.post(
        "/kafka-consumer/api/subscribe",
        json={
            "subscription": "test-sub",
            "topic": identifiers["topic"],
            "topic_id": identifiers["topic_id"],
            "schema_id": identifiers["schema_id"],
        },
    )

    assert response.status_code == 200
    payload = response.get_json()
    assert payload["status"] == "subscribed"
    assert payload["subscription"] == "test-sub"
    assert payload["schema"]["metadata"]["schema_id"] == identifiers["schema_id"]
    assert payload["schema"]["metadata"]["topic_id"] == identifiers["topic_id"]
    assert payload["schema_id"] == identifiers["schema_id"]
    assert payload["topic_id"] == identifiers["topic_id"]
    assert payload["topic"] == identifiers["topic"]
    metadata = payload["schema"].get("metadata", {})
    assert not any(key.lower().startswith("subject") for key in metadata)
    for forbidden in ("subject", "subject_id", "subject_name", "subjects"):
        assert forbidden not in payload


def test_api_schema_returns_loaded_schema(client, schema_catalog):
    identifiers = _prepare_catalog(schema_catalog)

    response = client.post(
        "/kafka-consumer/api/schema",
        json={
            "schema_id": identifiers["schema_id"],
            "topic": identifiers["topic"],
            "group_id": "stream-weaver-shared",
            "subscription": "sub-123",
        },
    )

    assert response.status_code == 200
    payload = response.get_json()

    assert payload["metadata"]["schema_id"] == identifiers["schema_id"]
    assert payload["metadata"]["topic"] == identifiers["topic"]
    assert payload["metadata"]["group_id"] == "stream-weaver-shared"
    assert payload["metadata"]["subscription"] == "sub-123"

    assert payload["kind"].lower() == "avro"
    assert isinstance(payload["fields"], list) and payload["fields"]
    assert isinstance(payload["flattened_schema"], dict) and payload["flattened_schema"]
    assert isinstance(payload["ast"], dict) and payload["ast"]


def test_api_subscribe_requires_topic_id(client, schema_catalog):
    identifiers = _prepare_catalog(schema_catalog)

    response = client.post(
        "/kafka-consumer/api/subscribe",
        json={
            "subscription": "missing-subject-id",
            "topic": identifiers["topic"],
            "schema_id": identifiers["schema_id"],
        },
    )

    assert response.status_code == 400
    payload = response.get_json()
    assert "topic_id" in payload.get("error", "")


def test_api_next_returns_empty_when_no_messages(client, schema_catalog):
    identifiers = _prepare_catalog(schema_catalog)

    client.post(
        "/kafka-consumer/api/subscribe",
        json={
            "subscription": "sub-789",
            "topic": identifiers["topic"],
            "topic_id": identifiers["topic_id"],
            "schema_id": identifiers["schema_id"],
        },
    )

    response = client.post(
        "/kafka-consumer/api/next",
        json={"subscription": "sub-789"},
    )

    assert response.status_code == 200
    payload = response.get_json()
    assert payload["status"] == "empty"
    assert payload["subscription"] == "sub-789"
    assert payload["topic_id"] == identifiers["topic_id"]


def test_api_consume_loads_cached_schema(client, schema_catalog):
    identifiers = _prepare_catalog(schema_catalog)

    response = client.post(
        "/kafka-consumer/api/consume",
        json={
            "schema_id": identifiers["schema_id"],
            "topic_id": identifiers["topic_id"],
            "instance": {"customer_id": "abc", "email": "test@example.com"},
        },
    )

    assert response.status_code == 200
    payload = response.get_json()
    assert payload["kind"] == "avro"
    assert payload["fields"]


def test_decode_avro_consumer_value_accepts_memoryview():
    schema_dict = json.loads(SAMPLE_AVRO_SCHEMA)
    parsed_schema = parse_schema(schema_dict)
    buffer = BytesIO()
    schemaless_writer(
        buffer,
        parsed_schema,
        {"customer_id": "abc", "email": "test@example.com"},
    )
    payload_bytes = buffer.getvalue()

    subscription = SubscriptionState(
        subscription_id="sub-memoryview",
        topic="customers",
        kind="avro",
        flattened_schema=schema_dict,
        schema_id=None,
    )

    result = _decode_avro_consumer_value(subscription, memoryview(payload_bytes))

    assert result is not None
    assert result["schema_id"] is None
    assert result["bytes"] == payload_bytes
    assert result["instance"] == {
        "customer_id": "abc",
        "email": "test@example.com",
    }


def test_decode_avro_consumer_value_reports_missing_schema_debug(caplog):
    schema_id = 9999
    payload_bytes = _build_avro_wire_payload(
        schema_id,
        {"customer_id": "abc", "email": "debug@example.com"},
    )

    subscription = SubscriptionState(
        subscription_id="sub-debug",
        topic="customers",
        kind="avro",
        flattened_schema=None,
    )

    caplog.set_level(logging.DEBUG, logger="stream_weaver.apps.kafka_consumer")

    result = _decode_avro_consumer_value(subscription, payload_bytes)

    assert result is not None
    assert result["schema_id"] == schema_id
    assert result["bytes"] == payload_bytes
    assert "error" in result and "schema" in result["error"].lower()
    assert result.get("debug", {}).get("stage") == "schema"
    assert "Kafka consumer did not resolve an Avro schema" in caplog.text


def test_api_next_includes_avro_decoder_debug(client):
    schema_id = 4242
    payload_bytes = _build_avro_wire_payload(
        schema_id,
        {"customer_id": "xyz", "email": "api@example.com"},
    )

    class DummyMessage:
        def __init__(self, value: bytes) -> None:
            self._value = value

        def error(self):
            return None

        def topic(self):
            return "customers"

        def partition(self):
            return 0

        def offset(self):
            return 1

        def value(self):
            return self._value

        def headers(self):
            return []

        def key(self):
            return None

        def timestamp(self):
            return (0, 0)

    class DummyConsumer:
        def __init__(self, message: DummyMessage) -> None:
            self._message = message
            self._delivered = False

        def poll(self, timeout=None):
            if self._delivered:
                return None
            self._delivered = True
            return self._message

        def close(self):
            return None

    subscription = SubscriptionState(
        subscription_id="sub-debug",
        topic="customers",
        schema_id=schema_id,
        kind="avro",
        flattened_schema=None,
        metadata={
            "group_id": "debug-group",
        },
        auto_commit=True,
    )

    subscription.consumer = DummyConsumer(DummyMessage(payload_bytes))
    message_entry = _find_next_message(subscription, poll_timeout=0.0)
    assert message_entry is not None

    subscription.consumer = None
    subscription.message_queue.clear()
    subscription.message_queue.append(message_entry)
    subscription.message_notified = True

    SUBSCRIPTIONS.set("sub-debug", subscription)

    response = client.post(
        "/kafka-consumer/api/next",
        json={"subscription": "sub-debug"},
    )

    assert response.status_code == 200
    body = response.get_json()
    assert body["status"] == "ok"
    payload = body["payload"]
    assert payload["avro_error"].startswith("Kafka consumer did not resolve")
    debug_info = payload.get("debug", {})
    assert debug_info.get("avro_decode_error") == payload["avro_error"]
    decoder_debug = debug_info.get("avro_decoder", {})
    assert decoder_debug.get("stage") == "schema"
    assert decoder_debug.get("schema_id") == schema_id
    metadata = body.get("metadata", {})
    assert metadata.get("group_id") == "debug-group"
    assert not any(key.lower().startswith("subject") for key in metadata)
    schema_metadata = body.get("schema", {}).get("metadata", {})
    assert not any(key.lower().startswith("subject") for key in schema_metadata)


def test_api_consume_requires_schema_id(client, schema_catalog):
    identifiers = _prepare_catalog(schema_catalog)

    response = client.post(
        "/kafka-consumer/api/consume",
        json={
            "instance": {},
        },
    )

    assert response.status_code == 400
    payload = response.get_json()
    assert "schema_id" in payload.get("error", "")


def test_producer_send_omits_subject_identifiers(monkeypatch, client, schema_catalog):
    identifiers = _prepare_catalog(schema_catalog)

    captured: Dict[str, Any] = {}

    class DummyDelivery:
        def __init__(self, transport: Dict[str, Any] | None = None, *, kind: str = "") -> None:
            self.metadata = {
                "status": "queued",
                "transport": transport or {},
                "kind": kind,
            }

    def fake_prepare_instance(*_args, **_kwargs):  # pragma: no cover - defensive
        pytest.fail("prepare_instance should not be invoked for minimal send payloads")

    def fake_deliver(
        kind,
        schema,
        instance,
        *,
        dummy_envelope=None,
        app_properties=None,
        transport_options=None,
        payload=None,
        payload_mimetype=None,
    ):
        captured["delivered"] = {
            "kind": kind,
            "schema": schema,
            "instance": instance,
            "dummy_envelope": dummy_envelope,
            "app_properties": app_properties,
            "transport_options": dict(transport_options or {}),
            "payload": payload,
            "payload_mimetype": payload_mimetype,
        }
        transport_options = captured["delivered"]["transport_options"]
        transport_payload = {
            "session": transport_options.get("session_id"),
            "topic": transport_options.get("topic"),
            "topic_id": transport_options.get("topic_id"),
            "partition": transport_options.get("partition"),
            "key": transport_options.get("key"),
        }
        transport_payload = {
            key: value
            for key, value in transport_payload.items()
            if value not in (None, "")
        }
        return DummyDelivery(transport_payload, kind="json")

    monkeypatch.setattr(
        "stream_weaver.apps.kafka_producer.workflow.prepare_instance",
        fake_prepare_instance,
    )
    monkeypatch.setattr(
        "stream_weaver.apps.kafka_producer.workflow.deliver",
        fake_deliver,
    )

    payload = {
        "topic": identifiers["topic"],
        "topic_id": identifiers["topic_id"],
        "schema_id": identifiers["schema_id"],
        "instance": {"order_id": "abc-1"},
        "partition": "",
        "key": "",
    }

    response = client.post("/kafka-producer/api/send", json=payload)

    assert response.status_code == 200
    response_payload = response.get_json()
    assert response_payload["status"] == "queued"
    delivered = captured["delivered"]
    assert delivered["kind"] is None
    assert delivered["schema"] is None
    assert delivered["payload"] is None
    assert delivered["instance"] == {"order_id": "abc-1"}
    transport_options = delivered["transport_options"]
    assert transport_options.get("topic") == identifiers["topic"]
    assert transport_options.get("topic_id") == identifiers["topic_id"]
    assert transport_options.get("partition") == 0
    assert transport_options.get("key") is None
    assert transport_options.get("schema_id") == identifiers["schema_id"]
    assert response_payload["transport"] == {
        "topic": identifiers["topic"],
        "topic_id": identifiers["topic_id"],
        "partition": 0,
    }
    assert response_payload["validated_instance"] == {"order_id": "abc-1"}
