import base64
import importlib
import importlib.machinery
import json
import pathlib
import collections
import sys
import types
from datetime import date, datetime, time, timezone
from decimal import Decimal
from io import BytesIO
from typing import Any, Dict, Sequence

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
    RegistrySettings,
    SchemaRegistryClientSession,
    SchemaRegistryConnectionError,
    SchemaRegistryError,
    SchemaRegistryNotFound,
    SchemaRegistrySessionStore,
)
from stream_weaver.apps.schema_studio import _json_safe_populated
from stream_weaver.apps.topic_mapping import reset_topic_mapping_state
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
kafka_registry_module = importlib.import_module(
    "stream_weaver.apps.kafka_registry_schema_viewer"
)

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


def test_inmemory_schema_session_reuses_cached_schemas(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    session = InMemorySchemaRegistrySession({"alpha": ['{"type": "string"}']})

    call_count = {"calls": 0}
    original_resolve = session._resolve_schema

    def tracking(subject, version):
        call_count["calls"] += 1
        return original_resolve(subject, version)

    session._resolve_schema = tracking  # type: ignore[assignment]

    first = session.get_schema("alpha")
    schema_dir = tmp_path / "tmpSchemas"
    assert schema_dir.is_dir()
    assert call_count["calls"] == 1

    second = session.get_schema("alpha")
    assert call_count["calls"] == 1
    assert second == first

    payload = session.get_schema_by_id(1)
    session._schemas_by_id.clear()
    cached = session.get_schema_by_id(1)
    assert cached == payload


def test_client_session_reuses_cache_across_sessions(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)

    call_counts = collections.Counter()

    class FakeRegistered:
        def __init__(self, subject: str = "alpha", version: int = 1, schema_id: int = 42):
            self.subject = subject
            self.version = version
            self.schema_id = schema_id
            self.schema = types.SimpleNamespace(
                schema_str=json.dumps({"type": "record", "name": "Alpha", "fields": []}),
                schema_type="AVRO",
                references=[],
            )

    class FakeClient:
        def __init__(self, config):
            self.config = config

        def get_subjects(self):
            call_counts["get_subjects"] += 1
            return ["alpha"]

        def get_versions(self, subject):
            call_counts["get_versions"] += 1
            return [1]

        def get_latest_version(self, subject):
            call_counts["get_latest_version"] += 1
            return FakeRegistered(subject=subject)

        def get_version(self, subject, version):
            call_counts["get_version"] += 1
            return FakeRegistered(subject=subject, version=version)

        def get_schema(self, schema_id):
            call_counts["get_schema"] += 1
            return types.SimpleNamespace(
                schema_str=json.dumps({"type": "string"}),
                schema_type="AVRO",
                references=[],
            )

        def close(self):
            call_counts["close"] += 1

    monkeypatch.setattr(
        "stream_weaver.apps.registry._SCHEMA_REGISTRY_CLIENT_CLS", FakeClient
    )

    settings = RegistrySettings(
        url="https://schemas.example.com",
        auth=("user", "pass"),
        credentials_source="USER_INFO",
        client_id="cache-test",
    )

    store = SchemaRegistrySessionStore()
    session1 = SchemaRegistryClientSession(settings, session_store=store)

    subjects = session1.list_subjects()
    assert subjects == ["alpha"]
    payload = session1.get_schema("alpha")
    assert payload["schema"]
    session1.close()

    subjects_calls = call_counts["get_subjects"]
    latest_calls = call_counts["get_latest_version"]

    session2 = SchemaRegistryClientSession(settings, session_store=store)
    assert session2.list_subjects() == subjects
    assert call_counts["get_subjects"] == subjects_calls

    cached_payload = session2.get_schema("alpha")
    assert cached_payload == payload
    assert call_counts["get_latest_version"] == latest_calls

    cached_by_id = session2.get_schema_by_id(payload["id"])
    assert cached_by_id["schema"] == payload["schema"]
    assert call_counts["get_schema"] == 0

    session2.close()
    store.shutdown()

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


def test_topic_mapping_uses_structured_identifier_for_cache_keys():
    session = InMemorySchemaRegistrySession(SAMPLE_REGISTRY_SCHEMAS)
    session.base_url = "https://schemas.example.com"
    session.registry_identifier = RegistryIdentifier(
        url="https://schemas.example.com", username="alice"
    )

    class StubTransport:
        def __init__(self) -> None:
            self._env = {}

        def fetch_topic_partitions(
            self, topics=None, *, client_properties=None
        ) -> dict[str, int]:
            if topics is None:
                return {}
            return {topic: 1 for topic in topics}

    transport = StubTransport()
    bundle = topic_mapping_module.build_topic_subject_mapping(
        session,
        transport=transport,
    )

    expected_identifier = "https://schemas.example.com|alice"
    assert bundle.registry_id == expected_identifier
    assert list(topic_mapping_module._REGISTRY_STATE) == [expected_identifier]

    state = topic_mapping_module._REGISTRY_STATE[expected_identifier]
    latest_cache_keys = {key for key in state.schema_cache}
    assert ("stream-weaver.customer-value", "latest") in latest_cache_keys
    assert ("stream-weaver.order-json", "latest") in latest_cache_keys

    assert bundle.topics == ["stream-weaver.customer", "stream-weaver.order"]
    assert bundle.mapped_topics == bundle.topics
    assert bundle.topic_partitions == {
        "stream-weaver.customer": 1,
        "stream-weaver.order": 1,
    }

    assert bundle.value_subjects == ["stream-weaver.customer-value"]
    assert bundle.generic_subjects == ["stream-weaver.order-json"]
    assert bundle.key_subjects == []

    assert state.value_subjects == {"stream-weaver.customer-value"}
    assert state.key_subjects == set()
    assert state.generic_subjects == {"stream-weaver.order-json"}
    assert set(state.topic_subjects) == {
        "stream-weaver.customer",
        "stream-weaver.order",
    }

    assert bundle.topic_subjects["stream-weaver.customer"][0]["subject"] == (
        "stream-weaver.customer-value"
    )
    assert bundle.topic_subjects["stream-weaver.order"][0]["subject"] == (
        "stream-weaver.order-json"
    )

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
    import importlib

    class FakeSchemaRegistryClientSession:
        def __init__(
            self,
            settings,
            *,
            client_properties=None,
            session_store=None,
        ):
            self.settings = settings
            self.base_url = RegistryIdentifier.from_settings(settings).url
            self.client_id = settings.client_id
            self.client_properties = dict(client_properties or {})
            self.registry_identifier = RegistryIdentifier.from_settings(settings)
            self.kafka_resume_offsets: dict[str, dict[int, int]] = {}
            self._session_store = session_store
            self._closed = False

            self._schemas: dict[str, list[str]] = {
                subject: list(versions)
                for subject, versions in SAMPLE_REGISTRY_SCHEMAS.items()
            }
            self._schema_ids: dict[str, list[int]] = {}
            self._schemas_by_id: dict[int, dict[str, Any]] = {}
            next_id = 1
            for subject, versions in self._schemas.items():
                ids: list[int] = []
                for index, schema_text in enumerate(versions, start=1):
                    schema_id = next_id
                    next_id += 1
                    ids.append(schema_id)
                    self._schemas_by_id[schema_id] = {
                        "id": schema_id,
                        "schema": schema_text,
                    }
                self._schema_ids[subject] = ids

            def _client_get_subjects() -> list[str]:
                return sorted(self._schemas.keys())

            def _client_get_versions(subject: str) -> list[int]:
                return list(range(1, len(self._schemas.get(subject, [])) + 1))

            def _client_get_version(subject: str, version: int | str):
                version_number, schema_text, schema_id = self._resolve_schema(
                    subject, version
                )
                return types.SimpleNamespace(
                    subject=subject,
                    version=version_number,
                    schema_id=schema_id,
                    schema=types.SimpleNamespace(
                        schema_str=schema_text, schema_type=None, references=[]
                    ),
                )

            def _client_get_latest_version(subject: str):
                return _client_get_version(subject, "latest")

            def _client_get_schema(schema_id: int):
                payload = self.get_schema_by_id(schema_id)
                return types.SimpleNamespace(
                    schema_str=payload["schema"],
                    schema_type=None,
                    references=[],
                )

            self.registry_client = types.SimpleNamespace(
                get_subjects=_client_get_subjects,
                get_versions=_client_get_versions,
                get_version=_client_get_version,
                get_latest_version=_client_get_latest_version,
                get_schema=_client_get_schema,
            )

        def _resolve_schema(
            self, subject: str, version: int | str | None
        ) -> tuple[int, str, int]:
            try:
                schemas = self._schemas[subject]
                schema_ids = self._schema_ids[subject]
            except KeyError as exc:
                raise SchemaRegistryNotFound(
                    f"Subject '{subject}' was not found in the Schema Registry."
                ) from exc

            if version in (None, "latest"):
                version_number = len(schemas)
            else:
                try:
                    version_number = int(version)
                except (TypeError, ValueError) as exc:
                    raise SchemaRegistryError(
                        f"Invalid schema version '{version}' for subject '{subject}'."
                    ) from exc

            if version_number < 1 or version_number > len(schemas):
                raise SchemaRegistryNotFound(
                    f"Subject '{subject}' does not have version {version_number}."
                )

            schema_text = schemas[version_number - 1]
            schema_id = schema_ids[version_number - 1]
            return version_number, schema_text, schema_id

        def close(self):
            self._closed = True

        def list_subjects(self):
            return sorted(self._schemas.keys())

        def list_versions(self, subject: str):
            return list(range(1, len(self._schemas.get(subject, [])) + 1))

        def get_schema(self, subject: str, version: int | str | None = None):
            version_number, schema_text, schema_id = self._resolve_schema(
                subject, version
            )
            return {
                "subject": subject,
                "version": version_number,
                "id": schema_id,
                "schema": schema_text,
            }

        def get_schema_text(
            self, subject: str, version: int | str | None = None
        ) -> tuple[str, dict[str, Any]]:
            payload = self.get_schema(subject, version=version)
            return payload["schema"], payload

        def get_schema_by_id(self, schema_id: int) -> dict[str, Any]:
            try:
                resolved = int(schema_id)
            except (TypeError, ValueError) as exc:
                raise SchemaRegistryError(f"Invalid schema id '{schema_id}'.") from exc

            try:
                payload = self._schemas_by_id[resolved]
            except KeyError as exc:
                raise SchemaRegistryNotFound(
                    f"Schema id '{schema_id}' was not found in the Schema Registry."
                ) from exc

            return dict(payload)

    registry_impl = importlib.import_module("stream_weaver.apps.registry")

    monkeypatch.setattr(
        registry_impl, "SchemaRegistryClientSession", FakeSchemaRegistryClientSession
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
    assert "topic_bundle" not in payload

    response_bundle = client.post(
        "/kafka-producer/api/topic-bundle",
        json={"session": payload["session"]["id"]},
    )

    assert response_bundle.status_code == 200
    bundle_payload = response_bundle.get_json()
    bundle = bundle_payload["topic_bundle"]
    assert bundle is not None
    assert bundle["generic_subjects"] == ["stream-weaver.order-json"]


def test_topics_endpoint_returns_catalogue(client, monkeypatch):
    properties = "bootstrap.servers=broker:9092\nsecurity.protocol=PLAINTEXT\n"

    captured: Dict[str, Any] = {}

    class StubTransport:
        def __init__(self) -> None:
            captured["created"] = True

        def fetch_topic_partitions(
            self, topics=None, *, client_properties=None
        ) -> Dict[str, int]:
            captured["client_properties"] = dict(client_properties or {})
            return {"orders": 3, "payments": 1}

    monkeypatch.setattr(
        kafka_producer_module,
        "KafkaTransport",
        lambda: StubTransport(),
    )

    response = client.post(
        "/kafka-producer/api/topics",
        json={"properties": properties},
    )

    assert response.status_code == 200
    payload = response.get_json()
    assert payload["topics"] == ["orders", "payments"]
    assert payload["topic_partitions"] == {"orders": 3, "payments": 1}
    assert "generated_at" in payload
    assert captured.get("created")
    assert captured["client_properties"]["bootstrap.servers"] == "broker:9092"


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


def test_registry_viewer_lists_all_schema_versions(client):
    subject = "com.example.multi-value"
    schema_versions = {
        subject: [
            json.dumps({"type": "record", "name": "VersionOne", "fields": []}),
            json.dumps({"type": "record", "name": "VersionTwo", "fields": []}),
            json.dumps({"type": "record", "name": "VersionThree", "fields": []}),
        ]
    }

    class PartialSession(InMemorySchemaRegistrySession):
        def list_versions(self, subject: str) -> Sequence[int]:  # type: ignore[override]
            versions = list(super().list_versions(subject))
            # Return duplicates and out-of-order values to ensure normalization.
            return [versions[-1], *versions, versions[-1]]

    session = PartialSession(schema_versions)
    session_id = SESSION_STORE.create(session, session_id="test-multi")

    response = client.get(
        f"/kafka-registry-schema-viewer/api/subjects/{subject}/versions",
        query_string={"session": session_id},
    )

    assert response.status_code == 200
    payload = response.get_json()
    assert payload["versions"] == [3, 1, 2, 3, 3]
    assert [detail["version"] for detail in payload["version_details"]] == [3, 1, 2, 3, 3]


def test_registry_viewer_fetches_schema_by_id(client, registry_session_id):
    subject = "stream-weaver.customer-value"
    schema_text = SAMPLE_REGISTRY_SCHEMAS[subject][0]
    session = SESSION_STORE.get(registry_session_id)
    session.register_schema_id(101, schema_text)

    response = client.get(
        "/kafka-registry-schema-viewer/api/schemas/101",
        query_string={"session": registry_session_id},
    )

    assert response.status_code == 200
    payload = response.get_json()
    assert payload["session"] == registry_session_id
    assert payload["id"] == 101
    assert payload["schema"] == schema_text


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


def test_kafka_consumer_config_prefers_override_client_properties():
    session_properties = {
        "bootstrap.servers": "session:9092",
        "group.id": "session-group",
    }
    session = InMemorySchemaRegistrySession(
        SAMPLE_REGISTRY_SCHEMAS, client_properties=session_properties
    )

    override = {
        "bootstrap.servers": "override:9092",
        "group.id": "override-group",
    }

    config = _build_consumer_config(
        session,
        "session-override",
        offset_mode="latest",
        client_properties_override=override,
    )

    assert config["bootstrap.servers"] == "override:9092"
    assert config["group.id"] == "override-group"


def test_kafka_consumer_subscribe_returns_schema_metadata(client, registry_session_id):
    subject = "stream-weaver.customer-value"
    topic = "stream-weaver.customer"

    response = client.post(
        "/kafka-consumer/api/subscribe",
        json={
            "session": registry_session_id,
            "topic": topic,
            "subject": subject,
            "version": 1,
            "schema_metadata": build_schema_metadata(subject, registry_session_id, version=1),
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
    assert (
        schema_payload["metadata"]["schema"]
        == SAMPLE_REGISTRY_SCHEMAS[subject][0]
    )


def test_kafka_consumer_subscribe_requires_subject(client, registry_session_id):
    response = client.post(
        "/kafka-consumer/api/subscribe",
        json={"session": registry_session_id, "topic": "stream-weaver.customer"},
    )

    assert response.status_code == 400
    payload = response.get_json()
    assert "Provide a Schema Registry subject" in payload["error"]


def test_kafka_consumer_subscribe_handles_schema_registry_connection_error(
    client, registry_session_id, monkeypatch
):
    subject = "stream-weaver.customer-value"
    topic = "stream-weaver.customer"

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
        json={
            "session": registry_session_id,
            "topic": topic,
            "subject": subject,
            "version": 1,
            "schema_metadata": build_schema_metadata(subject, registry_session_id, version=1),
        },
    )

    assert response.status_code == 502
    payload = response.get_json()
    assert payload["error"] == _SCHEMA_REGISTRY_CONNECTION_ERROR


def test_kafka_consumer_subscribe_respects_request_group_id(
    client, registry_session_id
):
    subject = "stream-weaver.customer-value"
    topic = "stream-weaver.customer"

    custom_group = "custom-consumer-group"
    response = client.post(
        "/kafka-consumer/api/subscribe",
        json={
            "session": registry_session_id,
            "topic": topic,
            "subject": subject,
            "version": 1,
            "schema_metadata": build_schema_metadata(subject, registry_session_id, version=1),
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
    assert schema_payload["metadata"]["schema"] == SAMPLE_REGISTRY_SCHEMAS[subject][0]


def test_kafka_consumer_subscribe_rejects_invalid_client_properties(
    client, registry_session_id
):
    subject = "stream-weaver.customer-value"
    topic = "stream-weaver.customer"

    response = client.post(
        "/kafka-consumer/api/subscribe",
        json={
            "session": registry_session_id,
            "topic": topic,
            "subject": subject,
            "version": 1,
            "schema_metadata": build_schema_metadata(
                subject, registry_session_id, version=1
            ),
            "client_properties": "invalid-line",
        },
    )

    assert response.status_code == 400
    payload = response.get_json()
    assert "Invalid properties line" in payload["error"]


def test_kafka_consumer_subscribe_uses_client_properties_override(
    client, registry_session_id, monkeypatch
):
    subject = "stream-weaver.customer-value"
    topic = "stream-weaver.customer"

    captured: Dict[str, Any] = {}

    def fake_fetch_topic_partitions(topics=None, *, client_properties=None):
        captured["client_properties"] = dict(client_properties or {})
        return {topic: 2}

    monkeypatch.setattr(
        kafka_consumer_module.KAFKA_TRANSPORT,
        "fetch_topic_partitions",
        fake_fetch_topic_partitions,
    )

    def fake_create_consumer_instance(config):
        captured["consumer_config"] = dict(config)

        class DummyConsumer:
            def close(self):  # pragma: no cover - test stub
                pass

        return DummyConsumer()

    monkeypatch.setattr(
        kafka_consumer_module, "_create_consumer_instance", fake_create_consumer_instance
    )
    monkeypatch.setattr(
        kafka_consumer_module, "_initialise_consumer_assignment", lambda *_, **__: {}
    )

    override = {
        "bootstrap.servers": "override:9092",
        "group.id": "override-group",
    }

    response = client.post(
        "/kafka-consumer/api/subscribe",
        json={
            "session": registry_session_id,
            "topic": topic,
            "subject": subject,
            "version": 1,
            "schema_metadata": build_schema_metadata(
                subject, registry_session_id, version=1
            ),
            "client_properties": override,
        },
    )

    try:
        assert response.status_code == 200
        assert captured["client_properties"]["bootstrap.servers"] == "override:9092"
        assert captured["consumer_config"]["group.id"] == "override-group"
    finally:
        SUBSCRIPTIONS.remove(registry_session_id)


def test_kafka_consumer_next_consumes_transport_message(client, registry_session_id):
    subject = "stream-weaver.customer-value"
    topic = "stream-weaver.customer"

    subscribe_response = client.post(
        "/kafka-consumer/api/subscribe",
        json={
            "session": registry_session_id,
            "topic": topic,
            "subject": subject,
            "version": 1,
            "schema_metadata": build_schema_metadata(subject, registry_session_id, version=1),
        },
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
    topic = "stream-weaver.customer"

    subscribe_response = client.post(
        "/kafka-consumer/api/subscribe",
        json={
            "session": registry_session_id,
            "topic": topic,
            "subject": subject,
            "version": 1,
            "schema_metadata": build_schema_metadata(subject, registry_session_id, version=1),
        },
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
    topic = "stream-weaver.customer"

    subscribe_response = client.post(
        "/kafka-consumer/api/subscribe",
        json={
            "session": registry_session_id,
            "topic": topic,
            "subject": subject,
            "version": 1,
            "schema_metadata": build_schema_metadata(subject, registry_session_id, version=1),
        },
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
    topic = "stream-weaver.customer"

    subscribe_response = client.post(
        "/kafka-consumer/api/subscribe",
        json={
            "session": registry_session_id,
            "topic": topic,
            "subject": subject,
            "version": 1,
            "schema_metadata": build_schema_metadata(subject, registry_session_id, version=1),
        },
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
    topic = "stream-weaver.customer"

    subscribe_response = client.post(
        "/kafka-consumer/api/subscribe",
        json={
            "session": registry_session_id,
            "topic": topic,
            "subject": subject,
            "version": 1,
            "schema_metadata": build_schema_metadata(subject, registry_session_id, version=1),
        },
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
    topic = "stream-weaver.customer"

    subscribe_response = client.post(
        "/kafka-consumer/api/subscribe",
        json={
            "session": registry_session_id,
            "topic": topic,
            "subject": subject,
            "version": 1,
            "schema_metadata": build_schema_metadata(subject, registry_session_id, version=1),
        },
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
    topic = "stream-weaver.customer"

    subscribe_response = client.post(
        "/kafka-consumer/api/subscribe",
        json={
            "session": registry_session_id,
            "topic": topic,
            "subject": subject,
            "version": 1,
            "schema_metadata": build_schema_metadata(subject, registry_session_id, version=1),
        },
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
