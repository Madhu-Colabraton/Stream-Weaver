import base64
import importlib.machinery
import io
import json
import pathlib
import struct
import sys
import types
import zipfile
from typing import Any

import pytest
import requests
from fastavro import parse_schema, reader as avro_reader, schemaless_reader
from fastavro import writer as avro_writer

if "confluent_kafka" not in sys.modules:
    confluent_stub = types.ModuleType("confluent_kafka")
    confluent_stub.__spec__ = importlib.machinery.ModuleSpec(
        "confluent_kafka", loader=None, is_package=True
    )

    class DummyProducer:
        def __init__(self, *_args, **_kwargs) -> None:
            pass

    confluent_stub.Producer = DummyProducer  # type: ignore[attr-defined]
    sys.modules["confluent_kafka"] = confluent_stub

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from stream_weaver.apps.workflows import ProducerWorkflow
from stream_weaver.core import (
    FetchError,
    FieldValidationError,
    SchemaSource,
    SchemaWorkflow,
)

def test_producer_workflow_invokes_startup_producer() -> None:
    class StubKafkaTransport:
        def __init__(self) -> None:
            self.calls = 0

        def ensure_startup_producer(self) -> None:
            self.calls += 1

    transport = StubKafkaTransport()
    workflow = ProducerWorkflow(kafka_transport=transport)
    assert isinstance(workflow, ProducerWorkflow)
    assert transport.calls == 1


def test_producer_workflow_bubbles_startup_errors() -> None:
    class FailingTransport:
        def ensure_startup_producer(self) -> None:
            raise RuntimeError("boom")

    with pytest.raises(RuntimeError) as excinfo:
        ProducerWorkflow(kafka_transport=FailingTransport())

    assert "boom" in str(excinfo.value)


def test_workflow_load_and_export_json():
    schema = {
        "type": "object",
        "properties": {
            "order_id": {"type": "string"},
            "amount": {"type": "number", "minimum": 0},
        },
        "required": ["order_id", "amount"],
    }

    workflow = SchemaWorkflow()
    load_result = workflow.load(SchemaSource(inline=json.dumps(schema)))

    assert load_result.kind == "json"
    assert "fields" in load_result.as_dict()

    export_result = workflow.export(
        load_result.kind,
        load_result.flattened_schema,
        {"order_id": "abc-123", "amount": "42.5"},
    )

    assert export_result.validated_instance["amount"] == 42.5
    assert export_result.delivery.mimetype == "application/json"


def test_workflow_export_json_multiple_instances():
    schema = {
        "type": "object",
        "properties": {
            "order_id": {"type": "string"},
            "amount": {"type": "number", "minimum": 0},
        },
        "required": ["order_id", "amount"],
    }

    workflow = SchemaWorkflow()
    load_result = workflow.load(SchemaSource(inline=json.dumps(schema)))

    records = [
        {"order_id": "abc-123", "amount": "42.5"},
        {"order_id": "def-456", "amount": "99"},
        {"order_id": "ghi-789", "amount": "7.5"},
    ]

    export_result = workflow.export(
        load_result.kind,
        load_result.flattened_schema,
        records[0],
        instances=records,
    )

    assert export_result.delivery.mimetype == "application/json"
    assert len(export_result.validated_instances) == 3
    assert export_result.validated_instance == export_result.validated_instances[0]

    payload = json.loads(export_result.delivery.payload.decode("utf-8"))
    assert payload["schema"] == load_result.flattened_schema
    assert payload["records"] == export_result.validated_instances


def test_workflow_load_field_only_json_schema():
    schema = {
        "properties": {
            "order_id": {"type": "string"},
            "amount": {"type": "number"},
        },
        "required": ["order_id", "amount"],
    }

    workflow = SchemaWorkflow()
    load_result = workflow.load(SchemaSource(inline=json.dumps(schema)))

    # Internal flattened schema gains a synthetic object type while the response
    # preserves the original field-only shape.
    assert load_result.flattened_schema.get("type") == "object"
    response_payload = load_result.as_dict()
    assert response_payload["flattened_schema"] == schema
    assert response_payload["dummy_envelope"]["active"] is True
    assert response_payload["dummy_envelope"].get("protocol") == "json"
    assert response_payload["dummy_envelope"].get("wrapper") == "object"
    assert response_payload["dummy_envelope"].get("field_names") == [
        "order_id",
        "amount",
    ]
    assert response_payload["dummy_envelope"].get("original_schema") == schema
    assert response_payload.get("original_schema") == schema

    field_names = {field["name"] for field in load_result.fields}
    assert field_names == {"order_id", "amount"}

    export_result = workflow.export(
        load_result.kind,
        response_payload["flattened_schema"],
        {"order_id": "abc-123", "amount": "42.5"},
        dummy_envelope=response_payload["dummy_envelope"],
    )

    assert export_result.validated_instance == {
        "order_id": "abc-123",
        "amount": 42.5,
    }
    assert response_payload["flattened_schema"] == schema


def test_workflow_load_field_map_json_schema():
    schema = {
        "order_id": {"type": "string"},
        "amount": {"type": "number"},
    }

    workflow = SchemaWorkflow()
    load_result = workflow.load(SchemaSource(inline=json.dumps(schema)))

    assert load_result.flattened_schema.get("type") == "object"
    assert "properties" in load_result.flattened_schema
    response_payload = load_result.as_dict()
    assert response_payload["flattened_schema"] == schema
    dummy_info = response_payload["dummy_envelope"]
    assert dummy_info["active"] is True
    assert dummy_info.get("protocol") == "json"
    assert dummy_info.get("wrapper") == "object"
    assert dummy_info.get("field_names") == ["order_id", "amount"]
    assert dummy_info.get("original_schema") == schema
    assert response_payload.get("original_schema") == schema

    export_result = workflow.export(
        load_result.kind,
        response_payload["flattened_schema"],
        {"order_id": "abc-123", "amount": "42.5"},
        dummy_envelope=dummy_info,
    )

    assert export_result.validated_instance == {
        "order_id": "abc-123",
        "amount": 42.5,
    }


def test_workflow_preserves_json_const_fields():
    schema = {
        "type": "object",
        "properties": {
            "status": {"type": "string", "const": "locked"},
            "count": {"type": "integer"},
        },
    }

    workflow = SchemaWorkflow()
    load_result = workflow.load(SchemaSource(inline=json.dumps(schema)))

    fields = {field["name"]: field for field in load_result.fields}
    status_field = fields["status"]

    assert "const" in status_field
    assert status_field["const"] == "locked"


def test_workflow_load_json_with_comments():
    raw_schema = """
    {
      // Describe the order payload
      "type": "object",
      "properties": {
        "order_id": {
          "type": "string" /* primary identifier */
        },
        "amount": {
          /* Ensure we support multi-line
             block comments as well */
          "type": "number"
        }
      },
      "required": [
        "order_id",
        // require the amount too
        "amount"
      ]
    }
    """

    workflow = SchemaWorkflow()
    result = workflow.load(SchemaSource(inline=raw_schema))

    assert result.kind == "json"
    properties = result.flattened_schema["properties"]
    assert properties["order_id"]["type"] == "string"
    assert properties["amount"]["type"] == "number"


@pytest.mark.parametrize("literal", [True, False])
def test_workflow_load_json_boolean_schema(literal):
    workflow = SchemaWorkflow()
    result = workflow.load(SchemaSource(inline=json.dumps(literal)))

    assert result.kind == "json"
    assert result.flattened_schema is literal
    assert result.fields == []
    assert isinstance(result.ast, dict)
    assert result.ast.get("kind") == "value"
    assert result.ast.get("value") is literal


def test_workflow_load_json_with_local_ref():
    schema = {
        "$defs": {
            "int32": {
                "type": "integer",
                "minimum": -2_147_483_648,
                "maximum": 2_147_483_647,
            }
        },
        "type": "object",
        "properties": {
            "order_id": {"type": "string"},
            "quantity": {
                "$ref": "#/$defs/int32",
                "title": "Quantity",
            },
        },
        "required": ["order_id", "quantity"],
    }

    workflow = SchemaWorkflow()
    result = workflow.load(SchemaSource(inline=json.dumps(schema)))

    quantity = result.flattened_schema["properties"]["quantity"]
    assert quantity["type"] == "integer"
    assert quantity["title"] == "Quantity"
    assert quantity["minimum"] == -2_147_483_648
    assert quantity["maximum"] == 2_147_483_647


def test_workflow_load_avro_with_comments():
    raw_schema = """
    {
      /* Comment before schema definition */
      "type": "record", // record definition
      "name": "OrderEvent",
      "fields": [
        {
          "name": "order_id", /* identifier field */
          "type": "string"
        },
        {
          // numeric amount of the order
          "name": "amount",
          "type": "double"
        }
      ]
    }
    """

    workflow = SchemaWorkflow()
    result = workflow.load(SchemaSource(inline=raw_schema))

    assert result.kind == "avro"
    fields = result.flattened_schema["fields"]
    assert any(field["name"] == "order_id" for field in fields)
    assert any(field["name"] == "amount" for field in fields)


def test_workflow_export_avro_multiple_instances():
    schema = {
        "type": "record",
        "name": "OrderEvent",
        "fields": [
            {"name": "order_id", "type": "string"},
            {"name": "amount", "type": "double"},
        ],
    }

    workflow = SchemaWorkflow()
    load_result = workflow.load(SchemaSource(inline=json.dumps(schema)))

    records = [
        {"order_id": "abc-123", "amount": "42.5"},
        {"order_id": "def-456", "amount": "7.75"},
    ]

    export_result = workflow.export(
        load_result.kind,
        load_result.flattened_schema,
        records[0],
        instances=records,
    )

    assert export_result.delivery.mimetype == "application/avro"
    assert len(export_result.validated_instances) == 2

    buffer = io.BytesIO(export_result.delivery.payload)
    written_records = list(avro_reader(buffer))

    assert written_records == export_result.validated_instances


def test_workflow_load_field_only_avro_schema():
    schema = {
        "fields": [
            {"name": "order_id", "type": "string"},
            {"name": "amount", "type": "double"},
        ]
    }

    workflow = SchemaWorkflow()
    load_result = workflow.load(SchemaSource(inline=json.dumps(schema)))

    assert load_result.flattened_schema.get("type") == "record"
    response_payload = load_result.as_dict()
    assert response_payload["flattened_schema"] == schema
    dummy_info = response_payload["dummy_envelope"]
    assert dummy_info["active"] is True
    assert dummy_info.get("protocol") == "avro"
    assert dummy_info.get("wrapper") == "record"
    assert dummy_info.get("field_names") == ["order_id", "amount"]
    assert dummy_info.get("original_schema") == schema
    assert response_payload.get("original_schema") == schema

    field_names = {field["name"] for field in load_result.fields}
    assert field_names == {"order_id", "amount"}

    export_result = workflow.export(
        load_result.kind,
        response_payload["flattened_schema"],
        {"order_id": "abc-123", "amount": 42.5},
        dummy_envelope=dummy_info,
    )

    assert export_result.validated_instance == {
        "order_id": "abc-123",
        "amount": 42.5,
    }


def test_workflow_resolves_fully_qualified_avro_named_type():
    schema = {
        "type": "record",
        "name": "OrderEvent",
        "namespace": "com.example",
        "fields": [
            {
                "name": "billing_address",
                "type": {
                    "type": "record",
                    "name": "Address",
                    "fields": [
                        {"name": "line1", "type": "string"},
                        {"name": "city", "type": "string"},
                    ],
                },
            },
            {
                "name": "shipping_address",
                "type": "com.example.Address",
            },
        ],
    }

    workflow = SchemaWorkflow()
    result = workflow.load(SchemaSource(inline=json.dumps(schema)))

    assert result.kind == "avro"
    fields = result.flattened_schema["fields"]
    shipping = next(
        field for field in fields if field.get("name") == "shipping_address"
    )
    shipping_type = shipping.get("type")

    assert isinstance(shipping_type, dict)
    assert shipping_type.get("type") == "record"
    inner_names = {
        inner.get("name")
        for inner in shipping_type.get("fields", [])
        if isinstance(inner, dict)
    }
    assert {"line1", "city"} <= inner_names


def test_schema_workflow_default_limit_is_5mb():
    workflow = SchemaWorkflow()
    assert workflow.max_bytes == 5 * 1024 * 1024


def test_fetch_schema_raises_when_file_bytes_exceed_limit():
    workflow = SchemaWorkflow()
    workflow.max_bytes = 16

    with pytest.raises(FetchError) as excinfo:
        workflow.fetch_schema(SchemaSource(file_bytes=b"{" * (workflow.max_bytes + 1)))

    assert "16B limit" in str(excinfo.value)


def test_fetch_schema_detects_avro_container():
    workflow = SchemaWorkflow()

    schema = {
        "type": "record",
        "name": "OrderEvent",
        "fields": [
            {"name": "order_id", "type": "string"},
            {"name": "amount", "type": "double"},
        ],
    }
    record = {"order_id": "abc-1", "amount": 42.5}
    buffer = io.BytesIO()
    avro_writer(buffer, schema, [record])

    result = workflow.fetch_schema(SchemaSource(file_bytes=buffer.getvalue()))

    assert result.text is None
    assert result.avro_container is not None
    assert result.avro_container.schema["name"] == "OrderEvent"
    assert result.avro_container.first_record == record
    assert result.messaging_detection is not None
    assert result.messaging_detection.standard == "avro"
    assert result.messaging_detection.supported is True


def test_fetch_schema_detects_proto_schema():
    workflow = SchemaWorkflow()

    proto_text = """
        syntax = "proto3";
        package demo.events;
        message Event {
            string id = 1;
        }
    """

    result = workflow.fetch_schema(
        SchemaSource(
            file_bytes=proto_text.encode("utf-8"), metadata={"name": "event.proto"}
        )
    )

    assert result.avro_container is None
    assert result.text is not None
    detection = result.messaging_detection
    assert detection is not None
    assert detection.standard == "protobuf"
    assert detection.content_type == "schema"
    assert detection.supported is False
    assert detection.metadata["message_count"] == 1


def test_fetch_schema_detects_json_schema_file():
    workflow = SchemaWorkflow()

    document = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": "MainObject",
        "type": "object",
        "properties": {
            "id": {"type": "string"},
            "details": {
                "type": "object",
                "properties": {
                    "description": {"type": "string"}
                },
            },
        },
        "required": ["id", "details"],
    }

    result = workflow.fetch_schema(
        SchemaSource(
            file_bytes=json.dumps(document).encode("utf-8"),
            metadata={"name": "main.schema.json"},
        )
    )

    assert result.avro_container is None
    assert result.text is not None
    detection = result.messaging_detection
    assert detection is not None
    assert detection.standard == "json_schema"
    assert detection.content_type == "schema"
    assert detection.supported is True
    assert detection.metadata.get("title") == "MainObject"


def test_fetch_schema_detects_schema_payload_bundle():
    workflow = SchemaWorkflow()

    payload = {
        "schema": {
            "type": "struct",
            "name": "Value",
            "fields": [{"field": "id", "type": "string"}],
        },
        "payload": {"id": "123"},
        "topic": "orders",
    }

    body = json.dumps(payload)

    result = workflow.fetch_schema(
        SchemaSource(file_bytes=body.encode("utf-8"), metadata={"name": "connect.json"})
    )

    detection = result.messaging_detection
    assert detection is not None
    assert detection.standard == "kafka_connect"
    assert detection.content_type == "schema+data"
    assert detection.metadata["schema"]["name"] == "Value"
    assert detection.supported is False


def test_fetch_schema_detects_avro_container_from_url(monkeypatch):
    workflow = SchemaWorkflow()

    schema = {
        "type": "record",
        "name": "OrderEvent",
        "fields": [
            {"name": "order_id", "type": "string"},
            {"name": "amount", "type": "double"},
        ],
    }
    record = {"order_id": "abc-1", "amount": 42.5}
    buffer = io.BytesIO()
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

    result = workflow.fetch_schema(
        SchemaSource(url="https://example.com/path/orders.avro?download=1#fragment")
    )

    assert result.text is None
    assert result.avro_container is not None
    assert result.avro_container.schema["name"] == "OrderEvent"
    assert result.avro_container.first_record == record


def test_workflow_load_remote_raises_fetch_error_on_http_error(monkeypatch) -> None:
    workflow = SchemaWorkflow()

    class FakeResponse:
        status_code = 401
        reason = "Unauthorized"
        text = ""

        def raise_for_status(self) -> None:
            raise requests.HTTPError("401 Client Error: Unauthorized", response=self)

    def fake_get(url: str, timeout: int, allow_redirects: bool) -> FakeResponse:
        assert url == "https://example.com/schema.json"
        return FakeResponse()

    from server import utils as server_utils

    monkeypatch.setattr(server_utils.requests, "get", fake_get)

    with pytest.raises(FetchError) as excinfo:
        workflow.load(SchemaSource(url="https://example.com/schema.json"))

    assert "HTTP 401" in str(excinfo.value)


def test_format_size_limit_representation():
    from server.utils import format_size_limit

    assert format_size_limit(5 * 1024 * 1024) == "5MB"
    assert format_size_limit(2048) == "2KB"
    assert format_size_limit(123) == "123B"


def test_export_returns_debug_zip_when_deliver_crashes():
    class BrokenWorkflow(SchemaWorkflow):
        def deliver(self, kind, schema, instance):  # type: ignore[override]
            raise RuntimeError("kaboom")

    schema = {
        "type": "object",
        "properties": {
            "order_id": {"type": "string"},
            "amount": {"type": "number"},
        },
        "required": ["order_id", "amount"],
    }

    workflow = BrokenWorkflow()
    load_result = workflow.load(SchemaSource(inline=json.dumps(schema)))
    export_result = workflow.export(
        load_result.kind,
        load_result.flattened_schema,
        {"order_id": "abc-123", "amount": "42.5"},
    )

    assert export_result.delivery.mimetype == "application/zip"
    assert export_result.delivery.filename == "export_debug.zip"
    header = export_result.delivery.headers.get("X-Validation-Error", "")
    assert header.startswith("RuntimeError: kaboom")

    with zipfile.ZipFile(io.BytesIO(export_result.delivery.payload)) as archive:
        names = sorted(archive.namelist())
        assert names == ["error.txt", "instance.json", "schema.avsc"]
        error_text = archive.read("error.txt").decode("utf-8")
        assert "RuntimeError: kaboom" in error_text
        assert "Traceback" in error_text
        instance = json.loads(archive.read("instance.json").decode("utf-8"))
        assert instance["amount"] == 42.5


def test_export_returns_debug_zip_when_prepare_crashes():
    class BrokenWorkflow(SchemaWorkflow):
        # type: ignore[override]
        def prepare_instance(self, kind, schema, instance):
            raise RuntimeError("prepare fail")

    schema = {
        "type": "object",
        "properties": {
            "order_id": {"type": "string"},
        },
    }

    workflow = BrokenWorkflow()
    load_result = workflow.load(SchemaSource(inline=json.dumps(schema)))
    export_result = workflow.export(
        load_result.kind,
        load_result.flattened_schema,
        {"order_id": "abc-123"},
    )

    assert export_result.validated_instance == {"order_id": "abc-123"}
    assert export_result.delivery.mimetype == "application/zip"
    header = export_result.delivery.headers.get("X-Validation-Error", "")
    assert header.startswith("RuntimeError: prepare fail")

    with zipfile.ZipFile(io.BytesIO(export_result.delivery.payload)) as archive:
        error_text = archive.read("error.txt").decode("utf-8")
        assert "RuntimeError: prepare fail" in error_text


def test_prepare_instance_wraps_value_error(monkeypatch):
    workflow = SchemaWorkflow()

    def raiser(kind, schema, instance):
        raise ValueError("bad payload")

    monkeypatch.setattr(
        "stream_weaver.core.workflow.validate_and_render_export", raiser
    )

    schema = {
        "type": "object",
        "properties": {"order_id": {"type": "string"}},
    }

    with pytest.raises(FieldValidationError) as excinfo:
        workflow.prepare_instance("json", schema, {"order_id": "abc-123"})

    assert str(excinfo.value) == "bad payload"


def test_prepare_instance_wraps_coercion_value_error():
    workflow = SchemaWorkflow()

    schema = {
        "type": "record",
        "name": "SampleRecord",
        "namespace": "com.mycorp.mynamespace",
        "fields": [
            {"name": "my_field1", "type": "int"},
        ],
    }

    with pytest.raises(FieldValidationError) as excinfo:
        workflow.prepare_instance("avro", schema, {"my_field1": 3_123_123_123})

    assert "outside the valid range for Avro 'int'" in str(excinfo.value)


def test_export_returns_debug_zip_when_validation_bugs(monkeypatch):
    workflow = SchemaWorkflow()

    def raiser(kind, schema, instance):
        raise RuntimeError("unexpected failure")

    monkeypatch.setattr(
        "stream_weaver.core.workflow.validate_and_render_export", raiser
    )

    schema = {
        "type": "object",
        "properties": {"order_id": {"type": "string"}},
    }

    export_result = workflow.export("json", schema, {"order_id": "abc-123"})

    assert export_result.delivery.mimetype == "application/zip"
    header = export_result.delivery.headers.get("X-Validation-Error", "")
    assert header.startswith("RuntimeError: unexpected failure")

    with zipfile.ZipFile(io.BytesIO(export_result.delivery.payload)) as archive:
        error_text = archive.read("error.txt").decode("utf-8")
        assert "RuntimeError: unexpected failure" in error_text


class _StubTransport:
    def __init__(self):
        self.last_record = None

    def send(self, record):
        self.last_record = record
        return {"stored": 1}


class _StubKafka:
    def __init__(self):
        self.calls: list[dict[str, Any]] = []

    def send(self, record, **kwargs):
        self.calls.append({"record": record, "kwargs": kwargs})
        return {"status": "delivered"}


def test_producer_workflow_applies_json_app_headers():
    transport = _StubTransport()
    kafka = _StubKafka()
    workflow = ProducerWorkflow(transport=transport, kafka_transport=kafka)

    app_props = {"format": "json", "json": {"alpha": "one", "beta": 2}}
    schema = {"type": "object", "properties": {}}

    result = workflow.deliver(
        "json",
        schema,
        {},
        app_properties=app_props,
        transport_options={},
    )

    assert transport.last_record is not None
    headers = transport.last_record["headers"]["kafka"]
    assert headers["alpha"] == "one"
    assert headers["beta"] == 2

    metadata = result.metadata.get("headers", {})
    assert metadata.get("format") == "json"
    assert metadata.get("json") == app_props["json"]
    assert metadata.get("kafka", {}).get("alpha") == "one"


def test_producer_workflow_applies_avro_app_headers():
    transport = _StubTransport()
    kafka = _StubKafka()
    workflow = ProducerWorkflow(transport=transport, kafka_transport=kafka)

    binary = base64.b64encode(b"approps").decode("ascii")
    app_props = {
        "format": "avro",
        "json": {"alpha": "one"},
        "avro": {
            "entries": {"alpha": "one"},
            "binary": binary,
            "schema": {"type": "record", "name": "AppProps", "fields": []},
        },
    }
    schema = {"type": "record", "name": "Test", "fields": []}

    result = workflow.deliver(
        "avro",
        schema,
        {},
        app_properties=app_props,
        transport_options={},
    )

    assert transport.last_record is not None
    headers = transport.last_record["headers"]["kafka"]
    assert headers["alpha"] == "one"
    assert headers["app.properties.avro"] == base64.b64decode(binary)

    metadata = result.metadata.get("headers", {})
    assert metadata.get("format") == "avro"
    assert metadata.get("avro", {}).get("binary") == binary
    assert metadata.get("json", {}).get("alpha") == "one"
    assert metadata.get("kafka", {}).get("app.properties.avro") == binary


def test_producer_workflow_encodes_avro_with_schema_id():
    transport = _StubTransport()
    kafka = _StubKafka()
    workflow = ProducerWorkflow(transport=transport, kafka_transport=kafka)

    schema = {
        "type": "record",
        "name": "Order",
        "fields": [
            {"name": "order_id", "type": "string"},
            {"name": "amount", "type": "double"},
        ],
    }
    instance = {"order_id": "abc-123", "amount": 42.5}

    result = workflow.deliver(
        "avro",
        schema,
        instance,
        transport_options={"schema_metadata": {"schema_id": "27"}},
    )

    assert kafka.calls, "Expected Kafka transport to be invoked"
    kafka_call = kafka.calls[-1]
    payload = kafka_call["kwargs"].get("payload")
    assert isinstance(payload, (bytes, bytearray, memoryview))
    payload_bytes = bytes(payload)
    assert payload_bytes[:1] == b"\x00"
    assert payload_bytes[1:5] == struct.pack(">I", 27)

    decoded = schemaless_reader(io.BytesIO(payload_bytes[5:]), parse_schema(schema))
    assert decoded == instance

    headers = kafka_call["record"]["headers"]["kafka"]
    assert headers["schemaId"] == "27"

    metadata = result.metadata or {}
    assert metadata.get("schema_id") == 27
    headers_meta = metadata.get("headers", {}).get("kafka", {})
    assert headers_meta.get("schemaId") == "27"


def test_producer_workflow_handles_minimal_payload():
    transport = _StubTransport()
    kafka = _StubKafka()
    workflow = ProducerWorkflow(transport=transport, kafka_transport=kafka)

    result = workflow.deliver(
        None,
        None,
        {"message": "hello"},
        transport_options={"topic": "orders", "schema_id": 42},
    )

    assert kafka.calls, "Expected Kafka transport to be invoked"
    kafka_call = kafka.calls[-1]
    assert kafka_call["kwargs"].get("topic") == "orders"
    headers = kafka_call["record"]["headers"]["kafka"]
    assert headers.get("schemaId") == "42"
    metadata = result.metadata or {}
    assert metadata.get("schema_id") == 42
    transport_meta = metadata.get("transport", {})
    assert transport_meta.get("topic") == "orders"
