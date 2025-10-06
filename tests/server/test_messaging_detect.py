import json
import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from server.messaging_detect import (
    ContentType,
    MessagingStandard,
    detect_messaging_file,
)


@pytest.fixture
def write_text(tmp_path):
    def _write(name: str, content: str) -> Path:
        path = tmp_path / name
        path.write_text(content)
        return path

    return _write


@pytest.fixture
def write_bytes(tmp_path):
    def _write(name: str, content: bytes) -> Path:
        path = tmp_path / name
        path.write_bytes(content)
        return path

    return _write


def test_detects_avro_schema(write_text):
    avro_schema = json.dumps(
        {
            "type": "record",
            "name": "User",
            "namespace": "example",
            "fields": [
                {"name": "id", "type": "string"},
                {"name": "age", "type": "int"},
            ],
        }
    )
    path = write_text("user.avsc", avro_schema)

    result = detect_messaging_file(str(path))

    assert result.is_messaging_format
    assert result.standard is MessagingStandard.AVRO
    assert result.content_type is ContentType.SCHEMA
    assert result.metadata["schema_type"] == "record"


def test_detects_avro_binary(write_bytes):
    avro_binary = b"Obj\x01" + b"\x00" * 16
    path = write_bytes("messages.avro", avro_binary)

    result = detect_messaging_file(str(path))

    assert result.is_messaging_format
    assert result.standard is MessagingStandard.AVRO
    assert result.content_type is ContentType.SCHEMA_DATA


def test_detects_json_schema(write_text):
    schema = json.dumps(
        {
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "title": "Event",
            "type": "object",
            "properties": {"id": {"type": "string"}},
        }
    )
    path = write_text("event.schema.json", schema)

    result = detect_messaging_file(str(path))

    assert result.is_messaging_format
    assert result.standard is MessagingStandard.JSON_SCHEMA
    assert result.content_type is ContentType.SCHEMA
    assert result.metadata["version"] == "Draft 2020-12"


def test_detects_asyncapi_yaml(write_text):
    asyncapi = """
asyncapi: "2.6.0"
info:
  title: Example API
channels:
  user/signed_up:
    subscribe:
      message:
        name: UserSignedUp
""".strip()
    path = write_text("asyncapi.yaml", asyncapi)

    result = detect_messaging_file(str(path))

    assert result.is_messaging_format
    assert result.standard is MessagingStandard.ASYNC_API
    assert result.content_type is ContentType.SCHEMA
    assert result.metadata["version"] == "2.6.0"


def test_detects_openapi_yaml(write_text):
    openapi = """
openapi: 3.1.0
info:
  title: Example Service
paths:
  /ping:
    get:
      responses:
        "200":
          description: pong
""".strip()
    path = write_text("openapi.yaml", openapi)

    result = detect_messaging_file(str(path))

    assert result.is_messaging_format
    assert result.standard is MessagingStandard.OPEN_API
    assert result.content_type is ContentType.SCHEMA
    assert result.metadata["paths_count"] == 1


def test_detects_kafka_connect_json(write_text):
    payload = json.dumps(
        {
            "schema": {"type": "struct", "name": "com.example.Event"},
            "payload": {"id": "123", "type": "created"},
        }
    )
    path = write_text("event.json", payload)

    result = detect_messaging_file(str(path))

    assert result.is_messaging_format
    assert result.standard is MessagingStandard.KAFKA_CONNECT
    assert result.content_type is ContentType.SCHEMA_DATA
    assert result.metadata["schema_type"] == "struct"


def test_detects_proto_definition(write_text):
    proto = """
syntax = "proto3";
package example;

message User {
  string id = 1;
  string email = 2;
}
""".strip()
    path = write_text("user.proto", proto)

    result = detect_messaging_file(str(path))

    assert result.is_messaging_format
    assert result.standard is MessagingStandard.PROTOBUF
    assert result.content_type is ContentType.SCHEMA
    assert result.metadata["message_count"] == 1


def test_detects_thrift_definition(write_text):
    thrift = """
namespace py example

struct User {
  1: string id
  2: string email
}
""".strip()
    path = write_text("user.thrift", thrift)

    result = detect_messaging_file(str(path))

    assert result.is_messaging_format
    assert result.standard is MessagingStandard.THRIFT
    assert result.content_type is ContentType.SCHEMA
    assert result.metadata["struct_count"] == 1


def test_detects_protobuf_binary(write_bytes):
    protobuf_message = bytes(
        [
            0x0A,
            0x01,
            0x61,
            0x10,
            0x01,
            0x18,
            0x02,
            0x20,
            0x03,
            0x28,
            0x04,
        ]
    )
    path = write_bytes("message.bin", protobuf_message)

    result = detect_messaging_file(str(path))

    assert result.is_messaging_format
    assert result.standard is MessagingStandard.PROTOBUF
    assert result.content_type is ContentType.DATA
    assert result.metadata["confidence"] in {"high", "medium"}
