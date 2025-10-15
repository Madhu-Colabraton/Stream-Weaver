import base64
import importlib
import json
import pathlib
import sys

import pytest
from flask.testing import FlaskClient
from typing import Any, Dict

from stream_weaver import create_app
from stream_weaver.apps.kafka_consumer import SUBSCRIPTIONS
from stream_weaver.apps.registry import (
    SESSION_STORE,
    InMemorySchemaRegistrySession,
)
from stream_weaver.apps.transports import TRANSPORT
from stream_weaver.apps.workflows import _encode_avro_with_schema_id

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


HTTP_OK = 200

kafka_consumer_module = importlib.import_module("stream_weaver.apps.kafka_consumer")


CUSTOMER_AVRO_SCHEMA = {
    "type": "record",
    "name": "Customer",
    "namespace": "stream_weaver.sample",
    "fields": [
        {"name": "customer_id", "type": "string"},
        {"name": "email", "type": "string"},
        {"name": "is_premium", "type": ["null", "boolean"], "default": None},
    ],
}


SAMPLE_REGISTRY_SCHEMAS = {
    "stream-weaver.customer-value": [json.dumps(CUSTOMER_AVRO_SCHEMA)],
}


def build_schema_metadata(subject: str, session_id: str, version: int | None = None) -> Dict[str, Any]:
    schemas = SAMPLE_REGISTRY_SCHEMAS.get(subject) or []
    if not schemas:
        raise ValueError(f"Unknown subject for schema metadata: {subject}")
    if version is None:
        version_number = len(schemas)
    else:
        version_number = version
    if version_number < 1 or version_number > len(schemas):
        raise ValueError(f"Version {version_number} is unavailable for subject {subject}")
    schema_text = schemas[version_number - 1]
    return {
        "subject": subject,
        "session": session_id,
        "version": version_number,
        "id": version_number,
        "schema": schema_text,
        "available": True,
    }


@pytest.fixture
def client():
    app = create_app()
    app.config.update(TESTING=True)
    with app.test_client() as client:
        yield client


@pytest.fixture(autouse=True)
def clear_registry_sessions():
    SESSION_STORE.clear()
    yield
    SESSION_STORE.clear()


@pytest.fixture(autouse=True)
def clear_transport():
    TRANSPORT.drain()
    yield
    TRANSPORT.drain()


@pytest.fixture(autouse=True)
def clear_consumer_subscriptions():
    SUBSCRIPTIONS.clear()
    yield
    SUBSCRIPTIONS.clear()


@pytest.fixture
def registry_session_id():
    session = InMemorySchemaRegistrySession(SAMPLE_REGISTRY_SCHEMAS)
    return SESSION_STORE.create(session, session_id="offset-test-session")


def _resolve_topic(client: FlaskClient, session_id: str, subject: str) -> str:
    return "stream-weaver.customer"


def _seed_transport_message(
    session_id: str,
    subject: str,
    topic: str,
    *,
    offset: int,
    instance,
):
    result = TRANSPORT.send(
        {
            "transport": {
                "session": session_id,
                "subject": subject,
                "topic": topic,
                "partition": 0,
            },
            "instance": instance,
        }
    )
    TRANSPORT.messages[-1]["id"] = offset
    return result


def _seed_committed_offset(monkeypatch: pytest.MonkeyPatch, topic: str) -> None:
    original_create = kafka_consumer_module._create_consumer_instance

    def _wrapped(config):
        consumer = original_create(config)
        if isinstance(consumer, kafka_consumer_module._InMemoryKafkaConsumer):
            consumer._positions[(topic, 0)] = 5
        return consumer

    monkeypatch.setattr(kafka_consumer_module, "_create_consumer_instance", _wrapped)


def test_find_next_message_decodes_confluent_avro_payload() -> None:
    instance = {
        "customer_id": "c-900",
        "email": "decoded@example.com",
        "is_premium": True,
    }
    schema_id = 37
    payload_bytes = _encode_avro_with_schema_id(
        CUSTOMER_AVRO_SCHEMA, instance, schema_id
    )

    class FakeMessage:
        def __init__(self, value: bytes) -> None:
            self._value = value

        @staticmethod
        def error() -> None:
            return None

        @staticmethod
        def topic() -> str:
            return "stream-weaver.customer"

        @staticmethod
        def partition() -> int:
            return 0

        @staticmethod
        def offset() -> int:
            return 12

        def value(self) -> bytes:
            return self._value

        @staticmethod
        def headers():
            return []

        @staticmethod
        def key() -> None:
            return None

        @staticmethod
        def timestamp() -> tuple[int, int]:
            return (0, 1_697_000_000_000)

    class FakeConsumer:
        def __init__(self, message: FakeMessage) -> None:
            self._message = message
            self._delivered = False

        def poll(self, timeout: float | None = None):
            if self._delivered:
                return None
            self._delivered = True
            return self._message

    subscription = kafka_consumer_module.SubscriptionState(
        session_id="test-session",
        topic="stream-weaver.customer",
        subject="stream-weaver.customer-value",
        partition=0,
        kind="avro",
        flattened_schema=CUSTOMER_AVRO_SCHEMA,
        consumer=FakeConsumer(FakeMessage(payload_bytes)),
    )

    message_entry = kafka_consumer_module._find_next_message(subscription, 0.1)
    assert message_entry is not None
    payload = message_entry["payload"]
    assert payload["instance"] == instance
    expected_base64 = base64.b64encode(payload_bytes).decode("ascii")
    assert payload["value_base64"] == expected_base64
    if isinstance(payload["value"], str):
        assert json.loads(payload["value"]) == instance
    else:
        assert payload["value"] == instance
    assert message_entry["metadata"]["schema_id"] == schema_id


def test_decode_avro_prefers_registry_schema_id() -> None:
    writer_schema = {
        "type": "record",
        "name": "LegacyCustomer",
        "fields": [
            {"name": "Name", "type": "string"},
            {"name": "Address", "type": "string"},
        ],
    }
    reader_schema = {
        "type": "record",
        "name": "LegacyCustomer",
        "fields": [
            {"name": "Name", "type": "string"},
            {
                "name": "Address",
                "type": ["null", "string"],
                "default": None,
            },
            {
                "name": "Pincode",
                "type": ["null", "int"],
                "default": None,
            },
        ],
    }
    instance = {"Name": "Test Name", "Address": "Test Address"}
    schema_id = 912
    payload_bytes = _encode_avro_with_schema_id(
        writer_schema, instance, schema_id
    )

    session = InMemorySchemaRegistrySession({"legacy": [json.dumps(reader_schema)]})
    session.register_schema_id(schema_id, writer_schema)
    session_id = SESSION_STORE.create(session, session_id="avro-schema-id")

    subscription = kafka_consumer_module.SubscriptionState(
        session_id=session_id,
        topic="legacy-topic",
        subject="legacy-value",
        partition=0,
        kind="avro",
        flattened_schema=reader_schema,
        consumer=None,
    )

    details = kafka_consumer_module._decode_avro_consumer_value(
        subscription, payload_bytes
    )
    assert details is not None
    assert details["schema_id"] == schema_id
    assert details["bytes"] == payload_bytes
    assert details["instance"]["Name"] == instance["Name"]
    assert details["instance"]["Address"] == instance["Address"]
    assert details["instance"]["Pincode"] is None


def test_subscribe_beginning_replays_from_start(
    client: FlaskClient, registry_session_id: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    subject = "stream-weaver.customer-value"
    topic = _resolve_topic(client, registry_session_id, subject)
    _seed_committed_offset(monkeypatch, topic)

    initial_instance = {
        "customer_id": "c-500",
        "email": "first@example.com",
        "is_premium": True,
    }
    _seed_transport_message(
        registry_session_id,
        subject,
        topic,
        offset=0,
        instance=initial_instance,
    )

    subscribe_response = client.post(
        "/kafka-consumer/api/subscribe",
        json={
            "session": registry_session_id,
            "topic": topic,
            "subject": subject,
            "partition": 0,
            "offset_mode": "beginning",
            "version": 1,
            "schema_metadata": build_schema_metadata(subject, registry_session_id, version=1),
        },
    )
    assert subscribe_response.status_code == HTTP_OK

    next_response = client.post(
        "/kafka-consumer/api/next",
        json={"session": registry_session_id},
    )
    assert next_response.status_code == HTTP_OK
    payload = next_response.get_json()
    assert payload["status"] == "ok"
    assert payload["metadata"]["offset"] == 0
    assert payload["validated_instance"] == initial_instance


def test_subscribe_latest_skips_to_end(
    client: FlaskClient, registry_session_id: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    subject = "stream-weaver.customer-value"
    topic = _resolve_topic(client, registry_session_id, subject)
    _seed_committed_offset(monkeypatch, topic)

    first_instance = {
        "customer_id": "c-600",
        "email": "historic@example.com",
        "is_premium": False,
    }
    _seed_transport_message(
        registry_session_id,
        subject,
        topic,
        offset=0,
        instance=first_instance,
    )

    subscribe_response = client.post(
        "/kafka-consumer/api/subscribe",
        json={
            "session": registry_session_id,
            "topic": topic,
            "subject": subject,
            "partition": 0,
            "offset_mode": "latest",
            "version": 1,
            "schema_metadata": build_schema_metadata(subject, registry_session_id, version=1),
        },
    )
    assert subscribe_response.status_code == HTTP_OK

    empty_response = client.post(
        "/kafka-consumer/api/next",
        json={"session": registry_session_id},
    )
    assert empty_response.status_code == HTTP_OK
    assert empty_response.get_json()["status"] == "empty"

    latest_instance = {
        "customer_id": "c-601",
        "email": "latest@example.com",
        "is_premium": True,
    }
    _seed_transport_message(
        registry_session_id,
        subject,
        topic,
        offset=1,
        instance=latest_instance,
    )

    next_response = client.post(
        "/kafka-consumer/api/next",
        json={"session": registry_session_id},
    )
    assert next_response.status_code == HTTP_OK
    payload = next_response.get_json()
    assert payload["status"] == "ok"
    assert payload["metadata"]["offset"] == 1
    assert payload["validated_instance"] == latest_instance


def test_next_skips_empty_messages_before_delivering_payload(
    client: FlaskClient, registry_session_id: str
) -> None:
    subject = "stream-weaver.customer-value"
    session_id = registry_session_id
    topic = _resolve_topic(client, session_id, subject)

    _seed_transport_message(
        session_id,
        subject,
        topic,
        offset=0,
        instance=None,
    )

    expected_instance = {
        "customer_id": "c-777",
        "email": "queued@example.com",
        "is_premium": False,
    }
    _seed_transport_message(
        session_id,
        subject,
        topic,
        offset=1,
        instance=expected_instance,
    )

    subscribe_response = client.post(
        "/kafka-consumer/api/subscribe",
        json={
            "session": session_id,
            "topic": topic,
            "subject": subject,
            "partition": 0,
            "offset_mode": "beginning",
            "version": 1,
            "schema_metadata": build_schema_metadata(subject, session_id, version=1),
        },
    )
    assert subscribe_response.status_code == HTTP_OK

    next_response = client.post(
        "/kafka-consumer/api/next",
        json={"session": session_id},
    )

    assert next_response.status_code == HTTP_OK
    payload = next_response.get_json()
    assert payload["status"] == "ok"
    assert payload["metadata"]["offset"] == 1
    assert payload["validated_instance"] == expected_instance
