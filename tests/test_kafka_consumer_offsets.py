import importlib
import json
import pathlib
import sys

import pytest
from flask.testing import FlaskClient

from stream_weaver import create_app
from stream_weaver.apps.kafka_consumer import SUBSCRIPTIONS
from stream_weaver.apps.registry import (
    SESSION_STORE,
    InMemorySchemaRegistrySession,
)
from stream_weaver.apps.transports import TRANSPORT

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
    response = client.get(
        f"/kafka-consumer/api/topics?session={session_id}&subject={subject}"
    )
    payload = response.get_json()
    return payload["subject_topics"][subject]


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
            "subject": subject,
            "topic": topic,
            "partition": 0,
            "offset_mode": "beginning",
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
            "subject": subject,
            "topic": topic,
            "partition": 0,
            "offset_mode": "latest",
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
            "subject": subject,
            "topic": topic,
            "partition": 0,
            "offset_mode": "beginning",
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
