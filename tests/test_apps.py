import json
import pathlib
import sys
from io import BytesIO

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from stream_weaver import create_app
from stream_weaver.apps.registry import InMemorySchemaRegistrySession, SESSION_STORE
from stream_weaver.apps.transports import TRANSPORT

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

ORDER_JSON_SCHEMA = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "title": "Order",
    "type": "object",
    "properties": {
        "order_id": {"type": "string"},
        "amount": {"type": "number", "minimum": 0},
        "currency": {"type": "string", "enum": ["USD", "EUR", "GBP"]},
    },
    "required": ["order_id", "amount", "currency"],
}

SAMPLE_REGISTRY_SCHEMAS = {
    "stream-weaver.customer-value": [json.dumps(CUSTOMER_AVRO_SCHEMA)],
    "stream-weaver.order-json": [json.dumps(ORDER_JSON_SCHEMA)],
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


@pytest.fixture
def registry_session_id():
    session = InMemorySchemaRegistrySession(SAMPLE_REGISTRY_SCHEMAS)
    return SESSION_STORE.create(session, session_id="test-session")


def test_homepage_lists_all_apps(client):
    response = client.get("/")
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    assert "Stream-Weaver Schema-Studio" in html
    assert 'href="/schema-studio' in html
    assert "/kafka-registry-schema-viewer/" in html
    assert "/kafka-producer/" in html
    assert "/kafka-consumer/" in html


def test_schema_studio_page_served_from_new_route(client):
    response = client.get("/schema-studio/")
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    assert "Load Schema" in html
    assert "Regenerate" in html


def test_schema_studio_load_and_export(client):
    schema = json.dumps(
        {
            "title": "Customer Profile",
            "type": "object",
            "properties": {
                "name": {"type": "string"},
                "age": {"type": "integer", "minimum": 0},
            },
            "required": ["name"],
        }
    )

    data = {
        "file": (BytesIO(schema.encode("utf-8")), "schema.json"),
    }

    load_response = client.post("/api/load", data=data, content_type="multipart/form-data")
    assert load_response.status_code == 200
    payload = load_response.get_json()
    assert payload["kind"] == "json"
    assert payload["metadata"]["name"] == "Customer Profile"

    export_response = client.post(
        "/api/export",
        json={
            "kind": payload["kind"],
            "flattened_schema": payload["flattened_schema"],
            "instance": {"name": "Ada", "age": "33"},
        },
    )
    assert export_response.status_code == 200
    assert export_response.mimetype == "application/json"


def test_schema_studio_load_uses_filename_when_title_missing(client):
    schema = json.dumps(
        {
            "type": "object",
            "properties": {
                "id": {"type": "string"},
            },
        }
    )

    data = {
        "file": (BytesIO(schema.encode("utf-8")), "fallback.avsc"),
    }

    load_response = client.post("/api/load", data=data, content_type="multipart/form-data")
    assert load_response.status_code == 200
    payload = load_response.get_json()
    assert payload["metadata"]["name"] == "fallback.avsc"


def test_registry_session_upload(client, monkeypatch):
    class DummySession:
        def __init__(self, settings, *, client_properties=None):
            self.settings = settings
            self.base_url = settings.url
            self.client_properties = dict(client_properties or {})

        def list_subjects(self):
            return ["stream-weaver.customer-value", "stream-weaver.order-json"]

    import importlib

    registry_module = importlib.import_module("stream_weaver.apps.kafka_registry_schema_viewer")
    monkeypatch.setattr(registry_module, "SchemaRegistrySession", DummySession)

    properties = (
        "schema.registry.url=https://example.com\n"
        "basic.auth.user.info=key:secret\n"
    )

    response = client.post(
        "/kafka-registry-schema-viewer/api/session",
        json={"properties": properties},
    )

    assert response.status_code == 201
    payload = response.get_json()
    assert payload["session"]["url"] == "https://example.com"
    assert payload["session"]["credentials_source"] == "USER_INFO"
    assert payload["subjects"] == [
        "stream-weaver.customer-value",
        "stream-weaver.order-json",
    ]


def test_registry_viewer_load(client, registry_session_id):
    subject = "stream-weaver.customer-value"

    response = client.post(
        "/kafka-registry-schema-viewer/api/load",
        json={"subject": subject, "session": registry_session_id},
    )
    assert response.status_code == 200
    payload = response.get_json()
    assert payload["kind"] == "avro"
    assert payload["metadata"]["subject"] == subject
    assert payload["metadata"]["session"] == registry_session_id


def test_kafka_producer_topics_endpoint_returns_subject_topics(client):
    properties = {
        "streamweaver.producer.topic.stream-weaver.customer-value": "customers-topic",
        "streamweaver.producer.topic": "default-topic",
    }
    session = InMemorySchemaRegistrySession(
        SAMPLE_REGISTRY_SCHEMAS,
        client_properties=properties,
    )
    session_id = SESSION_STORE.create(session, session_id="topics-session")

    response = client.get(
        f"/kafka-producer/api/topics?session={session_id}"
    )
    assert response.status_code == 200
    payload = response.get_json()
    assert payload["session"] == session_id
    assert payload["topics"] == ["customers-topic", "default-topic"]
    assert payload["subject_topics"]["stream-weaver.customer-value"] == "customers-topic"
    assert payload["subject_topics"]["stream-weaver.order-json"] == "default-topic"
    assert payload["topic_partitions"] == {}


def test_kafka_consumer_topics_endpoint_returns_subject_topics(client):
    properties = {
        "streamweaver.producer.topic.stream-weaver.customer-value": "customers-topic",
        "streamweaver.producer.topic": "default-topic",
    }
    session = InMemorySchemaRegistrySession(
        SAMPLE_REGISTRY_SCHEMAS,
        client_properties=properties,
    )
    session_id = SESSION_STORE.create(session, session_id="consumer-topics-session")

    response = client.get(
        f"/kafka-consumer/api/topics?session={session_id}"
    )
    assert response.status_code == 200
    payload = response.get_json()
    assert payload["session"] == session_id
    assert payload["topics"] == ["customers-topic", "default-topic"]
    assert payload["subject_topics"]["stream-weaver.customer-value"] == "customers-topic"
    assert payload["subject_topics"]["stream-weaver.order-json"] == "default-topic"
    assert payload["topic_partitions"] == {}


def test_producer_send_validates_and_enqueues(client, registry_session_id):
    subject = "stream-weaver.customer-value"
    response = client.post(
        "/kafka-producer/api/send",
        json={
            "subject": subject,
            "session": registry_session_id,
            "instance": {
                "customer_id": "c-1",
                "email": "ada@example.com",
                "is_premium": "true",
            },
        },
    )
    assert response.status_code == 200
    payload = response.get_json()
    assert payload["status"] == "queued"
    ack = payload["ack"]
    assert ack["stored"] == 1
    kafka_ack = ack.get("kafka")
    if kafka_ack is not None:
        assert isinstance(kafka_ack, dict)
        assert kafka_ack.get("status") in {"skipped", "delivered", "error", "timeout"}
    transport_meta = payload.get("transport")
    assert transport_meta["session"] == registry_session_id
    assert transport_meta["subject"] == subject


def test_consumer_validates_and_reuses_delivery(client, registry_session_id):
    subject = "stream-weaver.customer-value"
    response = client.post(
        "/kafka-consumer/api/consume",
        json={
            "subject": subject,
            "session": registry_session_id,
            "instance": {
                "customer_id": "c-99",
                "email": "grace@example.com",
                "is_premium": None,
            },
        },
    )
    assert response.status_code == 200
    payload = response.get_json()
    assert payload["kind"] == "avro"
    transport_ack = payload["transport_ack"]
    assert transport_ack["stored"] >= 1
    kafka_ack = transport_ack.get("kafka")
    if kafka_ack is not None:
        assert kafka_ack.get("status") in {"skipped", "delivered", "error", "timeout"}
