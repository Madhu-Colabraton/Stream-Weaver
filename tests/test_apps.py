import base64
import importlib
import importlib.machinery
import json
import pathlib
import sys
import types
from datetime import date, datetime, time, timezone
from decimal import Decimal
from io import BytesIO
from typing import Any

import pytest
from fastavro import reader as avro_reader
from fastavro import writer as avro_writer
from fastavro.schema import parse_schema

# Provide stub modules for optional confluent_kafka dependency during tests.
if "confluent_kafka" not in sys.modules:
    sys.modules["confluent_kafka"] = types.ModuleType("confluent_kafka")
schema_registry_stub = types.ModuleType("confluent_kafka.schema_registry")
schema_registry_stub.SchemaRegistryClient = type("SchemaRegistryClient", (), {})
schema_registry_stub.__spec__ = importlib.machinery.ModuleSpec(
    "confluent_kafka.schema_registry", loader=None
)
sys.modules["confluent_kafka.schema_registry"] = schema_registry_stub
error_stub = types.ModuleType("confluent_kafka.schema_registry.error")
error_stub.SchemaRegistryError = RuntimeError
error_stub.__spec__ = importlib.machinery.ModuleSpec(
    "confluent_kafka.schema_registry.error", loader=None
)
sys.modules["confluent_kafka.schema_registry.error"] = error_stub

from stream_weaver import create_app
from stream_weaver.apps.kafka_consumer import (
    _SCHEMA_REGISTRY_CONNECTION_ERROR,
    SUBSCRIPTIONS,
    _build_consumer_config,
)
from stream_weaver.apps.registry import (
    SESSION_STORE,
    InMemorySchemaRegistrySession,
    RegistryIdentifier,
    SchemaRegistryConnectionError,
)
from stream_weaver.apps.schema_studio import _json_safe_populated
from stream_weaver.apps.topic_mapping import TopicMappingBundle, reset_topic_mapping_state
from stream_weaver.apps.transports import TRANSPORT
from stream_weaver.apps.utils import APP_PROPERTIES_SCHEMA
from stream_weaver.apps.workflows import ProducerWorkflow
from stream_weaver.core import DeliveryResult, FetchError, SchemaSource

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


kafka_consumer_module = importlib.import_module("stream_weaver.apps.kafka_consumer")
kafka_producer_module = importlib.import_module("stream_weaver.apps.kafka_producer")
topic_mapping_module = importlib.import_module("stream_weaver.apps.topic_mapping")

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
    reset_topic_mapping_state()
    yield
    SESSION_STORE.clear()
    reset_topic_mapping_state()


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
    return SESSION_STORE.create(session, session_id="test-session")


def test_topic_mapping_resolves_registry_identifier_canonically():
    identifier = RegistryIdentifier(
        url="https://schemas.example.com", username="user"
    )
    session = types.SimpleNamespace(registry_identifier=identifier)

    resolved = topic_mapping_module._resolve_registry_identifier(session)

    assert resolved == "https://schemas.example.com|user"


def test_topic_mapping_resolves_structured_identifier_from_namespace():
    identifier = types.SimpleNamespace(
        url="https://schemas.example.com", username="carol"
    )
    session = types.SimpleNamespace(registry_identifier=identifier)

    resolved = topic_mapping_module._resolve_registry_identifier(session)

    assert resolved == "https://schemas.example.com|carol"


def test_topic_mapping_combines_session_url_and_username_for_identifier():
    session = types.SimpleNamespace(
        base_url="https://schemas.example.com", username="dave"
    )

    resolved = topic_mapping_module._resolve_registry_identifier(session)

    assert resolved == "https://schemas.example.com|dave"


def test_topic_mapping_uses_structured_identifier_for_cache_keys(monkeypatch):
    session = InMemorySchemaRegistrySession(SAMPLE_REGISTRY_SCHEMAS)
    session.base_url = "https://schemas.example.com"
    session.registry_identifier = RegistryIdentifier(
        url="https://schemas.example.com", username="alice"
    )

    class StubTransport:
        def __init__(self) -> None:
            self._env = {}

        def fetch_topic_partitions(
            self, topics, *, client_properties=None
        ) -> dict[str, int]:
            return {topic: 1 for topic in topics}

    captured_names: list[str | None] = []

    class DummyThread:
        def __init__(self, *args, **kwargs):
            self._target = kwargs.get("target")
            self.name = kwargs.get("name")
            if self.name is None and len(args) > 1:
                self.name = args[1]
            captured_names.append(self.name)
            self.daemon = kwargs.get("daemon", False)

        def start(self) -> None:
            return None

        def is_alive(self) -> bool:
            return False

    monkeypatch.setattr(topic_mapping_module.threading, "Thread", DummyThread)

    transport = StubTransport()
    bundle = topic_mapping_module.build_topic_subject_mapping(
        session,
        transport=transport,
    )

    expected_identifier = "https://schemas.example.com|alice"
    assert bundle.registry_id == expected_identifier
    assert list(topic_mapping_module._REGISTRY_STATE) == [expected_identifier]

    state = topic_mapping_module._REGISTRY_STATE[expected_identifier]
    topic_mapping_module._start_worker(expected_identifier, state)

    expected_worker_name = f"topic-mapping:{expected_identifier}"
    assert any(name == expected_worker_name for name in captured_names)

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

    load_response = client.post(
        "/api/load", data=data, content_type="multipart/form-data"
    )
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


def test_schema_studio_field_map_schema_export(client):
    schema = json.dumps(
        {
            "order_id": {"type": "string"},
            "amount": {"type": "number"},
        }
    )

    data = {
        "file": (BytesIO(schema.encode("utf-8")), "schema.json"),
    }

    load_response = client.post(
        "/api/load", data=data, content_type="multipart/form-data"
    )
    assert load_response.status_code == 200
    payload = load_response.get_json()
    assert payload["dummy_envelope"]["active"] is True
    assert payload["dummy_envelope"]["field_names"] == ["order_id", "amount"]
    assert payload.get("original_schema") == json.loads(schema)

    export_response = client.post(
        "/api/export",
        json={
            "kind": payload["kind"],
            "flattened_schema": payload["flattened_schema"],
            "dummy_envelope": payload["dummy_envelope"],
            "instance": {"order_id": "abc-123", "amount": "42.5"},
        },
    )
    assert export_response.status_code == 200
    assert export_response.mimetype == "application/json"
    exported = json.loads(export_response.data.decode("utf-8"))
    assert exported == {"order_id": "abc-123", "amount": 42.5}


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

    load_response = client.post(
        "/api/load", data=data, content_type="multipart/form-data"
    )
    assert load_response.status_code == 200
    payload = load_response.get_json()
    assert payload["metadata"]["name"] == "fallback.avsc"


def test_schema_studio_infers_schema_from_instance_payload(client):
    records = json.dumps(
        [
            {"name": "Ada", "age": 33, "details": {"city": "Paris"}},
            {"name": "Bob", "age": 40},
        ]
    )

    data = {
        "file": (BytesIO(records.encode("utf-8")), "customers.json"),
    }

    response = client.post("/api/load", data=data, content_type="multipart/form-data")
    assert response.status_code == 200
    payload = response.get_json()

    assert payload["kind"] == "json"
    properties = payload["flattened_schema"]["properties"]
    assert properties["name"]["type"] == "string"
    assert properties["age"]["type"] == "integer"
    assert payload["populated"]["name"] == "Ada"
    assert payload["populated"]["details"]["city"] == "Paris"


def test_schema_studio_surfaces_avro_container_preview(client):
    schema = {
        "type": "record",
        "name": "OrderEvent",
        "fields": [
            {"name": "order_id", "type": "string"},
            {"name": "amount", "type": "double"},
        ],
    }
    record = {"order_id": "xyz-1", "amount": 101.5}
    buffer = BytesIO()
    avro_writer(buffer, schema, [record])

    data = {"file": (BytesIO(buffer.getvalue()), "orders.avro")}

    response = client.post("/api/load", data=data, content_type="multipart/form-data")
    assert response.status_code == 200
    payload = response.get_json()

    assert payload["kind"] == "avro"
    assert payload["metadata"]["name"] == "orders.avro"
    assert payload["flattened_schema"]["type"] == "record"
    assert payload["flattened_schema"]["name"] == "OrderEvent"
    assert payload["populated"] == record


def test_schema_studio_loads_avro_container_from_url(client, monkeypatch):
    schema = {
        "type": "record",
        "name": "OrderEvent",
        "fields": [
            {"name": "order_id", "type": "string"},
            {"name": "amount", "type": "double"},
        ],
    }
    record = {"order_id": "xyz-1", "amount": 101.5}
    buffer = BytesIO()
    avro_writer(buffer, schema, [record])

    from stream_weaver.core import workflow as workflow_module

    monkeypatch.setattr(
        workflow_module,
        "fetch_bytes_limit",
        lambda url, max_bytes, timeout=30: buffer.getvalue(),
    )

    def fail_fetch_text(*_args, **_kwargs):  # pragma: no cover - should not be called
        raise AssertionError("fetch_text_limit should not be invoked for Avro URLs")

    monkeypatch.setattr(workflow_module, "fetch_text_limit", fail_fetch_text)

    response = client.post("/api/load", json={"url": "https://example.com/orders.avro"})

    assert response.status_code == 200
    payload = response.get_json()

    assert payload["kind"] == "avro"
    assert payload["flattened_schema"]["name"] == "OrderEvent"
    assert payload["populated"] == record


def test_schema_studio_returns_detection_for_proto_upload(client):
    proto = """
        syntax = "proto3";
        package demo.sample;
        message Person {
            string id = 1;
        }
    """

    data = {"file": (BytesIO(proto.encode("utf-8")), "person.proto")}

    response = client.post("/api/load", data=data, content_type="multipart/form-data")
    assert response.status_code == 200
    payload = response.get_json()

    detection = payload["detected"]
    assert detection["standard"] == "protobuf"
    assert detection["content_type"] == "schema"
    assert detection["supported"] is False
    assert detection["metadata"]["message_count"] == 1
    assert "hint" in detection
    assert payload["metadata"]["name"] == "person.proto"
    assert "text" in payload and "syntax" in payload["text"]


def test_schema_studio_returns_detection_for_thrift_upload(client):
    thrift = """
        namespace py demo.thrift
        struct Order {
            1: string id
        }
    """

    data = {"file": (BytesIO(thrift.encode("utf-8")), "order.thrift")}

    response = client.post("/api/load", data=data, content_type="multipart/form-data")
    assert response.status_code == 200
    payload = response.get_json()

    detection = payload["detected"]
    assert detection["standard"] == "thrift"
    assert detection["supported"] is False
    assert detection["metadata"]["struct_count"] == 1
    assert "hint" in detection
    assert payload["metadata"]["name"] == "order.thrift"


def test_schema_studio_returns_detection_for_schema_payload_bundle(client):
    payload_body = {
        "schema": {
            "type": "struct",
            "name": "Value",
            "fields": [
                {"field": "id", "type": "string"},
            ],
        },
        "payload": {"id": "xyz-1"},
        "topic": "orders",
    }

    data = {"file": (BytesIO(json.dumps(payload_body).encode("utf-8")), "value.json")}

    response = client.post("/api/load", data=data, content_type="multipart/form-data")
    assert response.status_code == 200
    payload = response.get_json()

    detection = payload["detected"]
    assert detection["standard"] == "kafka_connect"
    assert detection["content_type"] == "schema+data"
    assert detection["supported"] is False
    assert detection["metadata"]["schema_type"] == "struct"
    assert payload["schema"]["name"] == "Value"
    assert payload["payload"]["id"] == "xyz-1"


def test_schema_studio_serializes_avro_bytes_record(client):
    schema = {
        "type": "record",
        "name": "BinaryPayload",
        "fields": [
            {"name": "identifier", "type": "string"},
            {"name": "payload", "type": "bytes"},
            {"name": "values", "type": {"type": "array", "items": "bytes"}},
        ],
    }
    record = {
        "identifier": "event-1",
        "payload": b"\x00\x01\xff",
        "values": [b"\x02", b"\x03"],
    }
    buffer = BytesIO()
    avro_writer(buffer, schema, [record])

    data = {"file": (BytesIO(buffer.getvalue()), "binary.avro")}

    response = client.post("/api/load", data=data, content_type="multipart/form-data")
    assert response.status_code == 200
    payload = response.get_json()

    assert payload["kind"] == "avro"
    assert payload["metadata"]["name"] == "binary.avro"
    assert payload["flattened_schema"]["name"] == "BinaryPayload"
    assert payload["populated"]["identifier"] == record["identifier"]
    expected_payload = f"base64:{base64.b64encode(record['payload']).decode('ascii')}"
    expected_values = [
        f"base64:{base64.b64encode(item).decode('ascii')}" for item in record["values"]
    ]
    assert payload["populated"]["payload"] == expected_payload
    assert payload["populated"]["values"] == expected_values


def test_schema_studio_serializes_avro_decimal_record(client):
    schema = {
        "type": "record",
        "name": "Invoice",
        "fields": [
            {
                "name": "amount",
                "type": {
                    "type": "bytes",
                    "logicalType": "decimal",
                    "precision": 9,
                    "scale": 2,
                },
            }
        ],
    }
    record = {"amount": Decimal("123.45")}
    buffer = BytesIO()
    avro_writer(buffer, schema, [record])

    data = {"file": (BytesIO(buffer.getvalue()), "invoice.avro")}

    response = client.post("/api/load", data=data, content_type="multipart/form-data")
    assert response.status_code == 200
    payload = response.get_json()

    expected_amount = base64.b64encode(b"09").decode("ascii")
    assert payload["populated"]["amount"] == f"base64:{expected_amount}"


def test_schema_studio_serializes_avro_time_record(client):
    schema = {
        "type": "record",
        "name": "TemporalEvent",
        "fields": [
            {
                "name": "starts_at",
                "type": {"type": "int", "logicalType": "time-millis"},
            }
        ],
    }
    record = {"starts_at": time(14, 3, 45, 120000)}
    buffer = BytesIO()
    avro_writer(buffer, schema, [record])

    data = {"file": (BytesIO(buffer.getvalue()), "temporal.avro")}

    response = client.post("/api/load", data=data, content_type="multipart/form-data")
    assert response.status_code == 200

    payload = response.get_json()
    assert payload["kind"] == "avro"
    expected_millis = (
        record["starts_at"].hour * 3600
        + record["starts_at"].minute * 60
        + record["starts_at"].second
    ) * 1_000 + record["starts_at"].microsecond // 1_000
    assert payload["populated"]["starts_at"] == expected_millis


def test_json_safe_populated_handles_memoryview_and_bytearray():
    raw = bytearray(b"\x10\x20")
    view = memoryview(b"\xff")
    nested = {"chunks": [memoryview(b"\x00\x01")], "raw": raw, "view": view}

    result = _json_safe_populated(nested)

    expected_raw = f"base64:{base64.b64encode(bytes(raw)).decode('ascii')}"
    expected_view = f"base64:{base64.b64encode(view.tobytes()).decode('ascii')}"
    nested_bytes = b"\x00\x01"
    expected_nested = f"base64:{base64.b64encode(nested_bytes).decode('ascii')}"

    assert result["raw"] == expected_raw
    assert result["view"] == expected_view
    assert result["chunks"] == [expected_nested]


def test_json_safe_populated_serializes_temporal_values():
    temporal_record = {
        "date": date(2021, 7, 26),
        "time": time(14, 3, 45, 120000),
        "datetime": datetime(2021, 7, 26, 14, 3, 45, 120000),
        "nested": [
            {"when": datetime(2020, 1, 2, 3, 4, 5)},
            time(9, 30, 15),
        ],
    }

    result = _json_safe_populated(temporal_record)

    assert result["date"] == temporal_record["date"].isoformat()
    assert result["time"] == temporal_record["time"].isoformat()
    assert result["datetime"] == temporal_record["datetime"].isoformat()
    assert (
        result["nested"][0]["when"] == temporal_record["nested"][0]["when"].isoformat()
    )
    assert result["nested"][1] == temporal_record["nested"][1].isoformat()


def test_registry_session_upload(client, monkeypatch):
    class DummySession:
        def __init__(self, settings, *, client_properties=None):
            self.settings = settings
            self.base_url = settings.url
            self.client_properties = dict(client_properties or {})

        def close(self):
            self.closed = True

        @staticmethod
        def list_subjects():
            return ["stream-weaver.customer-value", "stream-weaver.order-json"]

    import importlib

    registry_module = importlib.import_module(
        "stream_weaver.apps.kafka_registry_schema_viewer"
    )
    monkeypatch.setattr(registry_module, "SchemaRegistrySession", DummySession)

    sample_bundle = TopicMappingBundle(
        registry_id="https://example.com|key",
        topics=["customers-topic"],
        mapped_topics=["customers-topic"],
        generic_topics=[],
        subject_topics={"stream-weaver.customer-value": "customers-topic"},
        subject_strategies={"stream-weaver.customer-value": "value"},
        topic_subjects={
            "customers-topic": [
                {
                    "subject": "stream-weaver.customer-value",
                    "type": "value",
                    "topic": "customers-topic",
                    "strategy": "value",
                    "qualifier": "topic-found",
                    "candidates": [("customers-topic", "value")],
                }
            ]
        },
        topic_partitions={"customers-topic": 3},
        value_subjects=["stream-weaver.customer-value"],
        key_subjects=[],
        generic_subjects=[],
        dropped_subjects=[],
        subject_candidates={
            "stream-weaver.customer-value": [("customers-topic", "value")]
        },
        schema_scaffold={"stream-weaver.customer-value": {"type": "record"}},
    )

    def fake_build_topic_subject_mapping(_session):
        return sample_bundle

    monkeypatch.setattr(
        registry_module, "build_topic_subject_mapping", fake_build_topic_subject_mapping
    )

    properties = (
        "schema.registry.url=https://example.com\nbasic.auth.user.info=key:secret\n"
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
    bundle = payload["topic_bundle"]
    assert bundle["topics"] == ["customers-topic"]
    assert bundle["subject_topics"] == {
        "stream-weaver.customer-value": "customers-topic"
    }
    assert bundle["topic_partitions"] == {"customers-topic": 3}
    assert bundle["registry_identifier"] == "https://example.com|key"
    assert "generated_at" in bundle
    topic_subjects = bundle["topic_subjects"]["customers-topic"]
    assert topic_subjects[0]["subject"] == "stream-weaver.customer-value"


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


def test_kafka_producer_topics_endpoint_returns_subject_topics(client, monkeypatch):
    properties = {
        "streamweaver.producer.topic.stream-weaver.customer-value": "customers-topic",
        "streamweaver.producer.topic": "default-topic",
    }
    session = InMemorySchemaRegistrySession(
        SAMPLE_REGISTRY_SCHEMAS,
        client_properties=properties,
    )
    session_id = SESSION_STORE.create(session, session_id="topics-session")

    calls: list[list[str]] = []

    def fake_fetch_partitions(self, topics, *, client_properties=None):
        calls.append(list(topics))
        available = {
            "stream-weaver.customer": 4,
            "stream-weaver.order": 2,
        }
        return {topic: available[topic] for topic in topics if topic in available}

    import types

    monkeypatch.setattr(
        topic_mapping_module.KAFKA_TRANSPORT,
        "fetch_topic_partitions",
        types.MethodType(
            fake_fetch_partitions, topic_mapping_module.KAFKA_TRANSPORT
        ),
    )

    response = client.get(f"/kafka-producer/api/topics?session={session_id}")
    assert response.status_code == 200
    payload = response.get_json()
    assert calls, "expected fetch_topic_partitions to be invoked"
    assert payload["session"] == session_id
    assert payload["topics"] == [
        "stream-weaver.customer",
        "stream-weaver.order",
        "customers-topic",
        "default-topic",
    ]
    assert (
        payload["subject_topics"]["stream-weaver.customer-value"]
        == "stream-weaver.customer"
    )
    assert (
        payload["subject_topics"]["stream-weaver.order-json"] == "stream-weaver.order"
    )
    assert payload["topic_partitions"] == {
        "stream-weaver.customer": 4,
        "stream-weaver.order": 2,
    }
    candidates = payload["subject_topic_candidates"]
    first_candidate = candidates["stream-weaver.customer-value"][0]
    assert first_candidate["topic"] == "stream-weaver.customer"
    assert first_candidate["strategy"] == "TSM:TNS"
    assert payload["subject_strategies"]["stream-weaver.customer-value"] == "TSM:TNS"
    topic_subjects = payload["topic_subjects"]
    customer_records = topic_subjects["stream-weaver.customer"]
    assert any(
        record.get("subject") == "stream-weaver.customer-value"
        for record in customer_records
    )
    topic_strategies = payload["topic_strategies"]
    assert (
        topic_strategies["stream-weaver.customer"]["stream-weaver.customer-value"]
        == "TSM:TNS"
    )
    candidate_topics = [
        entry["topic"]
        for entry in candidates["stream-weaver.customer-value"]
    ]
    assert "customers-topic" in candidate_topics
    configured_entry = next(
        entry
        for entry in candidates["stream-weaver.customer-value"]
        if entry["topic"] == "customers-topic"
    )
    assert configured_entry["strategy"] == "TSM:configured:subject"
    assert payload.get("key_subjects") == []
    assert payload.get("generic_topics") == ["customers-topic", "default-topic"]
    assert payload.get("dropped_subjects") == {}
    assert payload.get("registry_identifier") == "inmemory://schema-registry"


def test_kafka_producer_topics_excludes_missing_partition_topics(client, monkeypatch):
    session = InMemorySchemaRegistrySession(SAMPLE_REGISTRY_SCHEMAS)
    session_id = SESSION_STORE.create(session, session_id="topics-missing-partitions")

    def fake_fetch_partitions(self, topics, *, client_properties=None):
        return {"stream-weaver.customer": 3}

    import types

    monkeypatch.setattr(
        topic_mapping_module.KAFKA_TRANSPORT,
        "fetch_topic_partitions",
        types.MethodType(
            fake_fetch_partitions, topic_mapping_module.KAFKA_TRANSPORT
        ),
    )

    response = client.get(f"/kafka-producer/api/topics?session={session_id}")
    assert response.status_code == 200
    payload = response.get_json()

    assert payload["topics"] == ["stream-weaver.customer"]
    assert payload["topic_partitions"] == {"stream-weaver.customer": 3}
    assert payload["subject_topics"] == {
        "stream-weaver.customer-value": "stream-weaver.customer"
    }
    assert payload["subject_topic_candidates"] == {
        "stream-weaver.customer-value": [
            {"topic": "stream-weaver.customer", "strategy": "TSM:TNS"}
        ]
    }
    assert payload["dropped_subjects"] == {
        "stream-weaver.order-json": "dropped"
    }


def test_kafka_producer_topics_handles_kafka_python_syntax_error(client, monkeypatch):
    session = InMemorySchemaRegistrySession(
        SAMPLE_REGISTRY_SCHEMAS,
        client_properties={"bootstrap.servers": "localhost:9092"},
    )
    session_id = SESSION_STORE.create(session, session_id="topics-syntax-error")

    from stream_weaver.apps import transports as transports_module

    def boom(_self, _config):
        raise SyntaxError("bad syntax")

    monkeypatch.setattr(transports_module.KafkaTransport, "_get_producer", boom)

    subject = "stream-weaver.customer-value"
    response = client.get(
        f"/kafka-producer/api/topics?session={session_id}"
    )

    assert response.status_code == 200
    payload = response.get_json()
    assert payload["topics"] == ["stream-weaver.customer", "stream-weaver.order"]
    assert payload["topic_partitions"] == {}
    assert payload["subject_topics"][subject] == "stream-weaver.customer"
    assert payload["dropped_subjects"] == {}
    customer_records = payload["topic_subjects"]["stream-weaver.customer"]
    assert any(record.get("subject") == subject for record in customer_records)
    assert transports_module.KAFKA_TRANSPORT._load_error in {
        None,
        transports_module._KAFKA_PYTHON_UNAVAILABLE_MESSAGE,
    }


def test_kafka_producer_topics_handles_client_property_errors(client):
    session = InMemorySchemaRegistrySession(
        SAMPLE_REGISTRY_SCHEMAS,
        client_properties={"bootstrap.servers": "localhost:9092"},
    )
    session.client_properties = "bootstrap.servers=localhost:9092"
    session_id = SESSION_STORE.create(session, session_id="topics-client-properties")

    from stream_weaver.apps import transports as transports_module

    original_error = transports_module.KAFKA_TRANSPORT._load_error
    transports_module.KAFKA_TRANSPORT._load_error = None

    subject = "stream-weaver.customer-value"
    response = client.get(
        f"/kafka-producer/api/topics?session={session_id}"
    )

    assert response.status_code == 200
    payload = response.get_json()
    assert payload["topics"] == ["stream-weaver.customer", "stream-weaver.order"]
    assert payload["topic_partitions"] == {}
    assert payload["subject_topics"][subject] == "stream-weaver.customer"
    try:
        message = transports_module.KAFKA_TRANSPORT._load_error
        if message is not None:
            assert message.startswith("Invalid Kafka client configuration")
    finally:
        transports_module.KAFKA_TRANSPORT._load_error = original_error


def test_kafka_producer_app_properties_json_upload(client):
    body = json.dumps({"alpha": 1, "nested": {"flag": True}})
    response = client.post(
        "/kafka-producer/api/app-properties",
        data={"file": (BytesIO(body.encode("utf-8")), "props.json")},
        content_type="multipart/form-data",
    )
    assert response.status_code == 200
    payload = response.get_json()
    assert payload["source"]["format"] == "json"
    assert payload["json"] == {"alpha": 1, "nested": {"flag": True}}
    avro_info = payload["avro"]
    assert "binary" in avro_info
    decoded = base64.b64decode(avro_info["binary"])
    record_reader = avro_reader(BytesIO(decoded))
    record = next(record_reader)
    assert record["entries"]["alpha"] == "1"
    assert json.loads(record["entries"]["nested"]) == {"flag": True}


def test_kafka_producer_app_properties_avro_upload(client):
    buffer = BytesIO()
    avro_writer(
        buffer,
        APP_PROPERTIES_SCHEMA,
        [{"entries": {"alpha": "text", "nested": '{"flag": true}'}}],
    )
    buffer.seek(0)

    response = client.post(
        "/kafka-producer/api/app-properties",
        data={"file": (buffer, "props.avro")},
        content_type="multipart/form-data",
    )

    assert response.status_code == 200
    payload = response.get_json()
    assert payload["source"]["format"] == "avro"
    assert payload["json"] == {"alpha": "text", "nested": {"flag": True}}
    avro_binary = base64.b64decode(payload["avro"]["binary"])
    reader = avro_reader(BytesIO(avro_binary))
    stored_record = next(reader)
    assert stored_record["entries"]["alpha"] == "text"
    assert json.loads(stored_record["entries"]["nested"]) == {"flag": True}


def test_kafka_producer_send_serialises_ack_bytes(
    client, monkeypatch, registry_session_id
):
    def fake_deliver(*_args, **_kwargs):
        metadata = {
            "ack": {
                "kafka": {
                    "opaque": b"\xe2\x9c\x93",
                    "sequence": [b"\x00", memoryview(b"mv")],
                }
            },
            "transport": {"topic": "demo.topic", "key": b"binary-key"},
        }
        payload = json.dumps(
            {"status": "queued", "ack": {"kafka": {"note": "from payload"}}}
        ).encode("utf-8")
        return DeliveryResult(
            payload=payload,
            mimetype="application/json",
            filename=None,
            inline=True,
            metadata=metadata,
        )

    monkeypatch.setattr(kafka_producer_module.workflow, "deliver", fake_deliver)

    response = client.post(
        "/kafka-producer/api/send",
        json={
            "subject": "demo.subject-value",
            "session": registry_session_id,
            "kind": "json",
            "flattened_schema": {"type": "object", "properties": {}},
            "instance": {},
        },
    )

    assert response.status_code == 200
    payload = response.get_json()
    assert payload["status"] == "queued"
    assert payload["ack"] == {"kafka": {"opaque": "✓", "sequence": ["\u0000", "mv"]}}
    assert payload["transport"] == {"topic": "demo.topic", "key": "binary-key"}


def test_kafka_producer_send_returns_decimal_base64(
    client, monkeypatch, registry_session_id
):
    decimal_schema = {
        "type": "record",
        "name": "Invoice",
        "fields": [
            {
                "name": "amount",
                "type": {
                    "type": "bytes",
                    "logicalType": "decimal",
                    "precision": 9,
                    "scale": 2,
                },
            }
        ],
    }

    captured: dict[str, Any] = {}

    def fake_deliver(kind, schema, instance, **kwargs):
        captured["instance"] = instance
        return DeliveryResult(
            payload=json.dumps({"status": "queued", "ack": {}}).encode("utf-8"),
            mimetype="application/json",
            filename=None,
            inline=True,
            metadata={"status": "queued"},
        )

    monkeypatch.setattr(kafka_producer_module.workflow, "deliver", fake_deliver)

    response = client.post(
        "/kafka-producer/api/send",
        json={
            "subject": "stream-weaver.decimal-value",
            "session": registry_session_id,
            "kind": "avro",
            "flattened_schema": decimal_schema,
            "instance": {"amount": "123.45"},
        },
    )

    assert response.status_code == 200
    payload = response.get_json()
    assert payload["validated_instance"] == {
        "amount": base64.b64encode(b"09").decode("ascii")
    }
    assert captured["instance"]["amount"] == b"09"


def test_kafka_producer_send_normalises_app_properties(
    client, monkeypatch, registry_session_id
):
    captured: dict[str, Any] = {}

    def fake_deliver(*_args, **kwargs):
        captured["app_properties"] = kwargs.get("app_properties")
        return DeliveryResult(
            payload=json.dumps({"status": "queued", "ack": {}}).encode("utf-8"),
            mimetype="application/json",
            filename=None,
            inline=True,
            metadata={},
        )

    monkeypatch.setattr(kafka_producer_module.workflow, "deliver", fake_deliver)

    binary = base64.b64encode(b"payload").decode("ascii")
    response = client.post(
        "/kafka-producer/api/send",
        json={
            "subject": "demo.subject-value",
            "session": registry_session_id,
            "kind": "avro",
            "flattened_schema": {"type": "record", "name": "Demo", "fields": []},
            "instance": {},
            "app_properties": {
                "format": "avro",
                "entries": {"alpha": "1"},
                "binary": binary,
                "json": {"alpha": "1"},
            },
        },
    )

    assert response.status_code == 200
    normalised = captured.get("app_properties")
    assert isinstance(normalised, dict)
    assert normalised.get("format") == "avro"
    assert normalised.get("avro", {}).get("binary") == binary
    assert normalised.get("avro", {}).get("entries") == {"alpha": "1"}


def test_kafka_consumer_topics_endpoint_returns_subject_topics(client, monkeypatch):
    properties = {
        "streamweaver.producer.topic.stream-weaver.customer-value": "customers-topic",
        "streamweaver.producer.topic": "default-topic",
    }
    session = InMemorySchemaRegistrySession(
        SAMPLE_REGISTRY_SCHEMAS,
        client_properties=properties,
    )
    session_id = SESSION_STORE.create(session, session_id="consumer-topics-session")

    from stream_weaver.apps import transports as transports_module

    def fake_fetch_partitions(self, topics, *, client_properties=None):
        available = {
            "stream-weaver.customer": 4,
            "stream-weaver.order": 2,
        }
        return {topic: available[topic] for topic in topics if topic in available}

    import types

    monkeypatch.setattr(
        topic_mapping_module.KAFKA_TRANSPORT,
        "fetch_topic_partitions",
        types.MethodType(fake_fetch_partitions, topic_mapping_module.KAFKA_TRANSPORT),
    )

    response = client.get(f"/kafka-consumer/api/topics?session={session_id}")
    assert response.status_code == 200
    payload = response.get_json()
    assert payload["session"] == session_id
    assert payload["topics"] == [
        "stream-weaver.customer",
        "stream-weaver.order",
        "customers-topic",
        "default-topic",
    ]
    assert (
        payload["subject_topics"]["stream-weaver.customer-value"]
        == "stream-weaver.customer"
    )
    assert (
        payload["subject_topics"]["stream-weaver.order-json"] == "stream-weaver.order"
    )
    assert payload["topic_partitions"] == {
        "stream-weaver.customer": 4,
        "stream-weaver.order": 2,
    }


def test_kafka_consumer_topics_handles_schema_registry_connection_error(
    client, monkeypatch
):
    session = InMemorySchemaRegistrySession(SAMPLE_REGISTRY_SCHEMAS)
    session_id = SESSION_STORE.create(session, session_id="consumer-topics-error")

    def fake_build_topic_subject_mapping(*args, **kwargs):
        raise SchemaRegistryConnectionError("Failed to reach Schema Registry: boom")

    monkeypatch.setattr(
        kafka_consumer_module,
        "build_topic_subject_mapping",
        fake_build_topic_subject_mapping,
    )

    response = client.get(f"/kafka-consumer/api/topics?session={session_id}")
    assert response.status_code == 502
    payload = response.get_json()
    assert payload["error"] == _SCHEMA_REGISTRY_CONNECTION_ERROR


def test_kafka_consumer_config_uses_group_id_from_client_properties():
    properties = {"bootstrap.servers": "localhost:9092", "group.id": "explicit-group"}
    session = InMemorySchemaRegistrySession(
        SAMPLE_REGISTRY_SCHEMAS, client_properties=properties
    )

    config = _build_consumer_config(session, "session-123", offset_mode="latest")

    assert config["group.id"] == "explicit-group"


def test_kafka_consumer_config_accepts_group_id_alias_from_client_properties():
    properties = {"bootstrap.servers": "localhost:9092", "group_id": "alias-group"}
    session = InMemorySchemaRegistrySession(
        SAMPLE_REGISTRY_SCHEMAS, client_properties=properties
    )

    config = _build_consumer_config(session, "session-456", offset_mode="latest")

    assert config["group.id"] == "alias-group"


def test_kafka_consumer_config_preserves_session_tuning_properties():
    properties = {
        "bootstrap.servers": "localhost:9092",
        "session.timeout.ms": 45000,
        "heartbeat.interval.ms": "15000",
        "max.poll.interval.ms": 600000,
        "max.poll.records": 250,
    }
    session = InMemorySchemaRegistrySession(
        SAMPLE_REGISTRY_SCHEMAS, client_properties=properties
    )

    config = _build_consumer_config(session, "session-789", offset_mode="resume")

    assert config["session.timeout.ms"] == "45000"
    assert config["heartbeat.interval.ms"] == "15000"
    assert config["max.poll.interval.ms"] == "600000"
    assert config["max.poll.records"] == "250"
    assert config["enable.auto.commit"] is False
    assert config["enable.auto.offset.store"] is False


def test_kafka_consumer_subscribe_returns_schema_metadata(client, registry_session_id):
    subject = "stream-weaver.customer-value"

    topics_response = client.get(
        f"/kafka-consumer/api/topics?session={registry_session_id}"
    )
    assert topics_response.status_code == 200
    topics_payload = topics_response.get_json()
    topic = topics_payload["subject_topics"][subject]

    response = client.post(
        "/kafka-consumer/api/subscribe",
        json={
            "session": registry_session_id,
            "topic": topic,
        },
    )

    assert response.status_code == 200
    payload = response.get_json()
    assert payload["status"] == "subscribed"
    assert payload["topic"] == topic
    expected_group_id = f"stream-weaver-{registry_session_id}"
    assert payload["group_id"] == expected_group_id
    schema_payload = payload["schema"]
    assert schema_payload["kind"] == "avro"
    assert schema_payload["metadata"]["subject"] == subject
    assert schema_payload["metadata"]["session"] == registry_session_id
    assert schema_payload["metadata"]["group_id"] == expected_group_id


def test_kafka_consumer_subscribe_handles_schema_registry_connection_error(
    client, registry_session_id, monkeypatch
):
    subject = "stream-weaver.customer-value"
    topics_response = client.get(
        f"/kafka-consumer/api/topics?session={registry_session_id}"
    )
    assert topics_response.status_code == 200
    topics_payload = topics_response.get_json()
    topic = topics_payload["subject_topics"][subject]

    connection_error = SchemaRegistryConnectionError(
        "Failed to reach Schema Registry: boom"
    )

    def fake_load(source):
        raise FetchError(
            "Failed to reach Schema Registry while loading schema"
        ) from connection_error

    monkeypatch.setattr(kafka_consumer_module.workflow, "load", fake_load)

    response = client.post(
        "/kafka-consumer/api/subscribe",
        json={"session": registry_session_id, "topic": topic},
    )

    assert response.status_code == 502
    payload = response.get_json()
    assert payload["error"] == _SCHEMA_REGISTRY_CONNECTION_ERROR


def test_kafka_consumer_subscribe_respects_request_group_id(
    client, registry_session_id
):
    subject = "stream-weaver.customer-value"
    topics_response = client.get(
        f"/kafka-consumer/api/topics?session={registry_session_id}"
    )
    assert topics_response.status_code == 200
    topics_payload = topics_response.get_json()
    topic = topics_payload["subject_topics"][subject]

    custom_group = "custom-consumer-group"
    response = client.post(
        "/kafka-consumer/api/subscribe",
        json={
            "session": registry_session_id,
            "topic": topic,
            "group_id": custom_group,
        },
    )

    assert response.status_code == 200
    payload = response.get_json()
    assert payload["status"] == "subscribed"
    assert payload["topic"] == topic
    assert payload["group_id"] == custom_group
    schema_payload = payload["schema"]
    assert schema_payload["metadata"]["group_id"] == custom_group


def test_kafka_consumer_next_consumes_transport_message(client, registry_session_id):
    subject = "stream-weaver.customer-value"
    topics_response = client.get(
        f"/kafka-consumer/api/topics?session={registry_session_id}"
    )
    topic = topics_response.get_json()["subject_topics"][subject]

    subscribe_response = client.post(
        "/kafka-consumer/api/subscribe",
        json={"session": registry_session_id, "topic": topic},
    )
    assert subscribe_response.status_code == 200

    message_instance = {
        "customer_id": "c-200",
        "email": "example@example.com",
        "is_premium": True,
    }
    TRANSPORT.send(
        {
            "transport": {
                "session": registry_session_id,
                "subject": subject,
                "topic": topic,
                "partition": 0,
            },
            "headers": {"kafka": {"source": "test"}},
            "instance": message_instance,
        }
    )

    next_response = client.post(
        "/kafka-consumer/api/next",
        json={"session": registry_session_id},
    )
    assert next_response.status_code == 200
    next_payload = next_response.get_json()
    assert next_payload["status"] == "ok"
    assert next_payload["topic"] == topic
    assert next_payload["validated_instance"] == message_instance
    assert next_payload["metadata"]["topic"] == topic

    empty_response = client.post(
        "/kafka-consumer/api/next",
        json={"session": registry_session_id},
    )
    assert empty_response.status_code == 200
    assert empty_response.get_json()["status"] == "empty"


def test_kafka_consumer_next_sanitizes_temporal_and_bytes_payload(
    client, registry_session_id
):
    subject = "stream-weaver.customer-value"
    topics_response = client.get(
        f"/kafka-consumer/api/topics?session={registry_session_id}"
    )
    topic = topics_response.get_json()["subject_topics"][subject]

    subscribe_response = client.post(
        "/kafka-consumer/api/subscribe",
        json={"session": registry_session_id, "topic": topic},
    )
    assert subscribe_response.status_code == 200

    avro_schema = {
        "type": "record",
        "name": "TemporalRecord",
        "fields": [
            {"name": "id", "type": "string"},
            {"name": "binary_blob", "type": "bytes"},
            {"name": "event_date", "type": {"type": "int", "logicalType": "date"}},
            {
                "name": "event_time",
                "type": {"type": "int", "logicalType": "time-millis"},
            },
            {
                "name": "event_timestamp",
                "type": {"type": "long", "logicalType": "timestamp-micros"},
            },
        ],
    }

    temporal_record = {
        "id": "event-1",
        "binary_blob": b"\x00\x01\x02\x03",
        "event_date": date(2024, 6, 1),
        "event_time": time(7, 8, 9, 654000),
        "event_timestamp": datetime(2024, 6, 1, 7, 8, 9, 987654, tzinfo=timezone.utc),
    }

    buffer = BytesIO()
    avro_writer(buffer, parse_schema(avro_schema), [temporal_record])
    buffer.seek(0)
    decoded_record = next(avro_reader(BytesIO(buffer.getvalue())))

    header_bytes = b"\x00\xff"
    header_base64 = base64.b64encode(header_bytes).decode("ascii")
    expected_blob_base64 = base64.b64encode(b"\x00\x01\x02\x03").decode("ascii")
    transport_timestamp = datetime(2024, 6, 1, 7, 8, 9, 987654, tzinfo=timezone.utc)

    subscription = SUBSCRIPTIONS.get(registry_session_id)
    assert subscription is not None
    kafka_consumer_module._ensure_subscription_queue(subscription)
    message_entry = {
        "id": 1,
        "offset": 1,
        "has_value": True,
        "payload": {
            "headers": {"kafka": {"binary_header": header_bytes}},
            "instance": decoded_record,
            "transport": {
                "session": registry_session_id,
                "subject": subject,
                "topic": topic,
                "partition": 0,
                "timestamp": transport_timestamp,
            },
        },
        "metadata": {
            "transport": {"arrival": transport_timestamp},
            "ingest_time": transport_timestamp,
        },
    }

    with subscription.queue_lock:
        subscription.message_queue.append(message_entry)
        subscription.message_notified = True

    next_response = client.post(
        "/kafka-consumer/api/next",
        json={"session": registry_session_id},
    )
    assert next_response.status_code == 200
    payload = next_response.get_json()

    payload_instance = payload["payload"]["instance"]
    assert payload_instance["binary_blob"] == expected_blob_base64
    assert payload_instance["event_date"] == "2024-06-01"
    assert payload_instance["event_time"] == "07:08:09.654000"
    assert payload_instance["event_timestamp"] == "2024-06-01T07:08:09.987654+00:00"

    headers = payload["headers"]
    assert headers["kafka"]["binary_header"] == header_base64

    transport_info = payload["transport"]
    assert transport_info["timestamp"] == "2024-06-01T07:08:09.987654+00:00"

    metadata = payload["metadata"]
    assert metadata["timestamp"] == "2024-06-01T07:08:09.987654+00:00"
    assert metadata["arrival"] == "2024-06-01T07:08:09.987654+00:00"
    assert metadata["ingest_time"] == "2024-06-01T07:08:09.987654+00:00"

    validated_instance = payload["validated_instance"]
    assert validated_instance["binary_blob"] == expected_blob_base64
    assert validated_instance["event_time"] == "07:08:09.654000"


def test_kafka_consumer_next_uses_server_buffer(client, registry_session_id):
    subject = "stream-weaver.customer-value"
    topics_response = client.get(
        f"/kafka-consumer/api/topics?session={registry_session_id}"
    )
    topic = topics_response.get_json()["subject_topics"][subject]

    subscribe_response = client.post(
        "/kafka-consumer/api/subscribe",
        json={"session": registry_session_id, "topic": topic},
    )
    assert subscribe_response.status_code == 200

    first_instance = {
        "customer_id": "c-201",
        "email": "first@example.com",
        "is_premium": True,
    }
    second_instance = {
        "customer_id": "c-202",
        "email": "second@example.com",
        "is_premium": False,
    }

    TRANSPORT.send(
        {
            "transport": {
                "session": registry_session_id,
                "subject": subject,
                "topic": topic,
                "partition": 0,
            },
            "instance": first_instance,
        }
    )
    TRANSPORT.send(
        {
            "transport": {
                "session": registry_session_id,
                "subject": subject,
                "topic": topic,
                "partition": 0,
            },
            "instance": second_instance,
        }
    )

    first_response = client.post(
        "/kafka-consumer/api/next",
        json={"session": registry_session_id},
    )
    assert first_response.status_code == 200
    first_payload = first_response.get_json()
    assert first_payload["status"] == "ok"
    assert first_payload["validated_instance"] == first_instance

    second_response = client.post(
        "/kafka-consumer/api/next",
        json={"session": registry_session_id},
    )
    assert second_response.status_code == 200
    second_payload = second_response.get_json()
    assert second_payload["status"] == "ok"
    assert second_payload["validated_instance"] == second_instance


def test_kafka_consumer_next_splits_multi_record_payload(client, registry_session_id):
    subject = "stream-weaver.customer-value"
    topics_response = client.get(
        f"/kafka-consumer/api/topics?session={registry_session_id}"
    )
    topic = topics_response.get_json()["subject_topics"][subject]

    subscribe_response = client.post(
        "/kafka-consumer/api/subscribe",
        json={"session": registry_session_id, "topic": topic},
    )
    assert subscribe_response.status_code == 200

    first_record = {"instance": {"customer_id": "c-301", "email": "first@batch"}}
    second_record = {"instance": {"customer_id": "c-302", "email": "second@batch"}}

    TRANSPORT.send(
        {
            "transport": {
                "session": registry_session_id,
                "subject": subject,
                "topic": topic,
                "partition": 0,
            },
            "schema": {"type": "record", "name": "BatchCustomer"},
            "records": [first_record, second_record],
        }
    )

    first_response = client.post(
        "/kafka-consumer/api/next",
        json={"session": registry_session_id},
    )
    assert first_response.status_code == 200
    first_payload = first_response.get_json()
    assert first_payload["status"] == "ok"
    assert first_payload["payload"]["records"][0] == first_record
    assert first_payload["validated_instance"] == first_record["instance"]

    subscription = SUBSCRIPTIONS.get(registry_session_id)
    assert subscription is not None
    assert subscription.last_message_id == 0

    second_response = client.post(
        "/kafka-consumer/api/next",
        json={"session": registry_session_id},
    )
    assert second_response.status_code == 200
    second_payload = second_response.get_json()
    assert second_payload["status"] == "ok"
    assert second_payload["payload"]["records"][0] == second_record
    assert second_payload["validated_instance"] == second_record["instance"]

    assert subscription.last_message_id == 1
    assert subscription.resume_offsets.get(0) == 2

    empty_response = client.post(
        "/kafka-consumer/api/next",
        json={"session": registry_session_id},
    )
    assert empty_response.status_code == 200
    empty_payload = empty_response.get_json()
    assert empty_payload["status"] == "empty"
    assert empty_payload["msgNotifiedToJS"] is False


def test_kafka_consumer_next_splits_schema_data_batch(client, registry_session_id):
    subject = "stream-weaver.customer-value"
    topics_response = client.get(
        f"/kafka-consumer/api/topics?session={registry_session_id}"
    )
    topic = topics_response.get_json()["subject_topics"][subject]

    subscribe_response = client.post(
        "/kafka-consumer/api/subscribe",
        json={"session": registry_session_id, "topic": topic},
    )
    assert subscribe_response.status_code == 200

    batch_schema = {"type": "record", "name": "BatchCustomer"}
    message_headers = {"kafka": {"x-batch": "b-123"}}
    message_metadata = {"source": "schema+data"}
    data_metadata = {"batch": "b-123"}

    first_record = {"instance": {"customer_id": "c-501", "email": "first@schema"}}
    second_record = {"instance": {"customer_id": "c-502", "email": "second@schema"}}

    TRANSPORT.send(
        {
            "transport": {
                "session": registry_session_id,
                "subject": subject,
                "topic": topic,
                "partition": 0,
            },
            "schema": batch_schema,
            "headers": message_headers,
            "metadata": message_metadata,
            "data": {
                "records": [first_record, second_record],
                "metadata": data_metadata,
            },
        }
    )

    first_response = client.post(
        "/kafka-consumer/api/next",
        json={"session": registry_session_id},
    )
    assert first_response.status_code == 200
    first_payload = first_response.get_json()
    assert first_payload["status"] == "ok"
    assert first_payload["payload"]["schema"] == batch_schema
    assert first_payload["payload"]["headers"] == message_headers
    assert first_payload["payload"]["metadata"] == message_metadata
    assert first_payload["payload"]["data"]["records"][0] == first_record
    assert first_payload["payload"]["data"]["metadata"] == data_metadata
    assert first_payload["validated_instance"] == first_record["instance"]

    subscription = SUBSCRIPTIONS.get(registry_session_id)
    assert subscription is not None
    assert subscription.last_message_id == 0

    second_response = client.post(
        "/kafka-consumer/api/next",
        json={"session": registry_session_id},
    )
    assert second_response.status_code == 200
    second_payload = second_response.get_json()
    assert second_payload["status"] == "ok"
    assert second_payload["payload"]["schema"] == batch_schema
    assert second_payload["payload"]["headers"] == message_headers
    assert second_payload["payload"]["metadata"] == message_metadata
    assert second_payload["payload"]["data"]["records"][0] == second_record
    assert second_payload["payload"]["data"]["metadata"] == data_metadata
    assert second_payload["validated_instance"] == second_record["instance"]

    assert subscription.last_message_id == 1

    empty_response = client.post(
        "/kafka-consumer/api/next",
        json={"session": registry_session_id},
    )
    assert empty_response.status_code == 200
    empty_payload = empty_response.get_json()
    assert empty_payload["status"] == "empty"


def test_kafka_consumer_skips_empty_messages_but_advances_progress(
    client, registry_session_id
):
    subject = "stream-weaver.customer-value"
    topics_response = client.get(
        f"/kafka-consumer/api/topics?session={registry_session_id}"
    )
    topic = topics_response.get_json()["subject_topics"][subject]

    subscribe_response = client.post(
        "/kafka-consumer/api/subscribe",
        json={"session": registry_session_id, "topic": topic},
    )
    assert subscribe_response.status_code == 200

    # Tombstone-style payload with only transport metadata should not be delivered
    TRANSPORT.send(
        {
            "transport": {
                "session": registry_session_id,
                "subject": subject,
                "topic": topic,
                "partition": 0,
            }
        }
    )

    empty_response = client.post(
        "/kafka-consumer/api/next",
        json={"session": registry_session_id},
    )
    assert empty_response.status_code == 200
    empty_payload = empty_response.get_json()
    assert empty_payload["status"] == "empty"
    assert empty_payload["msgNotifiedToJS"] is False

    subscription = SUBSCRIPTIONS.get(registry_session_id)
    assert subscription is not None
    assert subscription.last_message_id == 1
    assert subscription.resume_offsets.get(0) == 2
    assert len(subscription.message_queue) == 0

    message_instance = {
        "customer_id": "c-203",
        "email": "third@example.com",
        "is_premium": False,
    }

    TRANSPORT.send(
        {
            "transport": {
                "session": registry_session_id,
                "subject": subject,
                "topic": topic,
                "partition": 0,
            },
            "instance": message_instance,
        }
    )

    message_response = client.post(
        "/kafka-consumer/api/next",
        json={"session": registry_session_id},
    )
    assert message_response.status_code == 200
    message_payload = message_response.get_json()
    assert message_payload["status"] == "ok"
    assert message_payload["validated_instance"] == message_instance
    assert message_payload["message_id"] == 2


def test_kafka_consumer_unsubscribe_clears_subscription(client, registry_session_id):
    subject = "stream-weaver.customer-value"
    topics_response = client.get(
        f"/kafka-consumer/api/topics?session={registry_session_id}"
    )
    topic = topics_response.get_json()["subject_topics"][subject]

    subscribe_response = client.post(
        "/kafka-consumer/api/subscribe",
        json={"session": registry_session_id, "topic": topic},
    )
    assert subscribe_response.status_code == 200

    unsubscribe_response = client.post(
        "/kafka-consumer/api/unsubscribe",
        json={"session": registry_session_id},
    )
    assert unsubscribe_response.status_code == 200
    assert unsubscribe_response.get_json()["status"] == "unsubscribed"

    missing_response = client.post(
        "/kafka-consumer/api/next",
        json={"session": registry_session_id},
    )
    assert missing_response.status_code == 404
    missing_payload = missing_response.get_json()
    assert "error" in missing_payload


def test_producer_send_uses_prevalidated_instance(client, registry_session_id):
    subject = "stream-weaver.customer-value"
    workflow = ProducerWorkflow(session_store=SESSION_STORE)
    load_result = workflow.load(
        SchemaSource(metadata={"subject": subject, "session": registry_session_id})
    )
    instance = {
        "customer_id": "c-1",
        "email": "ada@example.com",
        "is_premium": True,
    }
    response = client.post(
        "/kafka-producer/api/send",
        json={
            "subject": subject,
            "session": registry_session_id,
            "kind": load_result.kind,
            "flattened_schema": load_result.flattened_schema,
            "schema_metadata": load_result.metadata,
            "instance": instance,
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
    assert payload["validated_instance"] == instance


def test_producer_send_forwards_avro_payload_bytes(client, registry_session_id):
    subject = "stream-weaver.customer-value"
    instance = {
        "customer_id": "c-42",
        "email": "carol@example.com",
    }

    response = client.post(
        "/kafka-producer/api/send",
        json={
            "subject": subject,
            "session": registry_session_id,
            "kind": "avro",
            "flattened_schema": CUSTOMER_AVRO_SCHEMA,
            "instance": instance,
        },
    )

    assert response.status_code == 200
    payload = response.get_json()
    validated = payload["validated_instance"]
    assert validated["customer_id"] == instance["customer_id"]
    assert validated["email"] == instance["email"]
    assert validated["is_premium"] is None

    assert TRANSPORT.messages, "expected in-memory transport to record the message"
    stored_record = TRANSPORT.messages[-1]["payload"]
    assert stored_record["mimetype"] == "application/avro"
    avro_payload = stored_record["payload"]
    assert isinstance(avro_payload, (bytes, bytearray))

    buffer = BytesIO(bytes(avro_payload))
    records = list(avro_reader(buffer))
    assert records == [validated]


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


def test_kafka_consumer_consume_sanitizes_bytes_fields(client):
    subject = "stream-weaver.binary-value"
    binary_schema = {
        "type": "record",
        "name": "BinaryMessage",
        "fields": [
            {"name": "id", "type": "string"},
            {"name": "payload", "type": "bytes"},
        ],
    }
    session = InMemorySchemaRegistrySession({subject: [json.dumps(binary_schema)]})
    session_id = SESSION_STORE.create(session, session_id="binary-session")

    payload_bytes = b"\x01\x02\x03"
    payload_base64 = base64.b64encode(payload_bytes).decode("ascii")

    response = client.post(
        "/kafka-consumer/api/consume",
        json={
            "subject": subject,
            "session": session_id,
            "instance": {"id": "bin-1", "payload": payload_base64},
        },
    )
    assert response.status_code == 200
    data = response.get_json()
    assert data["kind"] == "avro"
    validated = data["validated_instance"]
    assert validated["payload"] == payload_base64
    assert isinstance(validated["payload"], str)


def test_kafka_consumer_consume_sanitizes_decimal_bytes(client):
    subject = "stream-weaver.decimal-value"
    decimal_schema = {
        "type": "record",
        "name": "Invoice",
        "fields": [
            {
                "name": "amount",
                "type": {
                    "type": "bytes",
                    "logicalType": "decimal",
                    "precision": 9,
                    "scale": 2,
                },
            }
        ],
    }
    session = InMemorySchemaRegistrySession({subject: [json.dumps(decimal_schema)]})
    session_id = SESSION_STORE.create(session, session_id="decimal-session")

    response = client.post(
        "/kafka-consumer/api/consume",
        json={
            "subject": subject,
            "session": session_id,
            "instance": {"amount": "123.45"},
        },
    )
    assert response.status_code == 200
    data = response.get_json()
    validated = data["validated_instance"]
    assert validated["amount"] == base64.b64encode(b"09").decode("ascii")
    assert isinstance(validated["amount"], str)
