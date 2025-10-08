"""Lightweight messaging file detection helpers."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any, Dict, Optional, Union


class ContentType(Enum):
    """High level description of what a file contains."""

    SCHEMA = "schema"
    DATA = "data"
    SCHEMA_DATA = "schema+data"


class MessagingStandard(Enum):
    """Recognised messaging formats."""

    AVRO = "avro"
    JSON_SCHEMA = "json_schema"
    ASYNC_API = "async_api"
    OPEN_API = "open_api"
    KAFKA_CONNECT = "kafka_connect"
    PROTOBUF = "protobuf"
    THRIFT = "thrift"


@dataclass
class MessagingDetectionResult:
    """Represents the outcome of messaging file detection."""

    standard: MessagingStandard
    content_type: ContentType
    metadata: Dict[str, Any] = field(default_factory=dict)
    supported: bool = False
    text_preview: Optional[str] = None

    @property
    def is_messaging_format(self) -> bool:
        """Compatibility shim for older callers that expect a truthy result."""

        return True


_Source = Union[str, Path, bytes, bytearray]


def detect_messaging_file(
    source: _Source, *, filename: str | None = None
) -> Optional[MessagingDetectionResult]:
    """Best-effort messaging file detector.

    Parameters
    ----------
    source:
        Either a path to a file on disk or the raw bytes to inspect.
    filename:
        Optional hint when *source* is raw bytes.
    """

    data, filename_hint = _coerce_source(source, filename)

    extension_hint = None
    if filename_hint:
        extension_hint = Path(filename_hint).suffix.lower()

    avro_binary_detection = _detect_avro_binary(data)
    if avro_binary_detection:
        return avro_binary_detection

    text: Optional[str]
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        text = None

    if text is not None:
        stripped = text.strip()

        # JSON based formats
        json_detection = _detect_json_payload(stripped, extension_hint)
        if json_detection:
            json_detection.text_preview = text
            return json_detection

        # YAML style specifications
        async_api_detection = _detect_asyncapi(stripped, extension_hint)
        if async_api_detection:
            async_api_detection.text_preview = text
            return async_api_detection

        openapi_detection = _detect_openapi(stripped, extension_hint)
        if openapi_detection:
            openapi_detection.text_preview = text
            return openapi_detection

        # Interface definition languages
        proto_detection = _detect_proto(stripped, extension_hint)
        if proto_detection:
            proto_detection.text_preview = text
            return proto_detection

        thrift_detection = _detect_thrift(stripped, extension_hint)
        if thrift_detection:
            thrift_detection.text_preview = text
            return thrift_detection

    protobuf_detection = _detect_protobuf_binary(extension_hint)
    if protobuf_detection:
        return protobuf_detection

    return None


def _coerce_source(
    source: _Source, filename: str | None
) -> tuple[bytes, Optional[str]]:
    if isinstance(source, (str, Path)):
        path = Path(source)
        data = path.read_bytes()
        return data, filename or path.name
    if isinstance(source, (bytes, bytearray)):
        return bytes(source), filename
    raise TypeError("source must be path-like or raw bytes")


def _detect_avro_binary(data: bytes) -> Optional[MessagingDetectionResult]:
    if len(data) >= 4 and data[:4] == b"Obj\x01":
        return MessagingDetectionResult(
            standard=MessagingStandard.AVRO,
            content_type=ContentType.SCHEMA_DATA,
            metadata={"container": "object"},
            supported=True,
        )
    return None


def _detect_json_payload(
    text: str, extension_hint: Optional[str]
) -> Optional[MessagingDetectionResult]:
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        return None

    if not isinstance(parsed, dict):
        return None

    if "schema" in parsed and "payload" in parsed:
        metadata: Dict[str, Any] = {}
        schema_value = parsed.get("schema")
        if isinstance(schema_value, dict):
            metadata["schema"] = schema_value
            schema_type = schema_value.get("type")
            if isinstance(schema_type, str):
                metadata["schema_type"] = schema_type
        payload_value = parsed.get("payload")
        metadata["payload"] = payload_value
        topic = parsed.get("topic")
        if isinstance(topic, str) and topic.strip():
            metadata["topic"] = topic.strip()
        return MessagingDetectionResult(
            standard=MessagingStandard.KAFKA_CONNECT,
            content_type=ContentType.SCHEMA_DATA,
            metadata=metadata,
            supported=False,
        )

    schema_uri = parsed.get("$schema")
    if isinstance(schema_uri, str):
        metadata = {"version": _format_json_schema_version(schema_uri)}
        title = parsed.get("title")
        if isinstance(title, str) and title.strip():
            metadata["title"] = title.strip()
        return MessagingDetectionResult(
            standard=MessagingStandard.JSON_SCHEMA,
            content_type=ContentType.SCHEMA,
            metadata=metadata,
            supported=False,
        )

    if {"type", "name", "fields"}.issubset(parsed.keys()):
        metadata = {}
        schema_type = parsed.get("type")
        if isinstance(schema_type, str):
            metadata["schema_type"] = schema_type
        name = parsed.get("name")
        if isinstance(name, str):
            metadata["name"] = name
        namespace = parsed.get("namespace")
        if isinstance(namespace, str):
            metadata["namespace"] = namespace
        return MessagingDetectionResult(
            standard=MessagingStandard.AVRO,
            content_type=ContentType.SCHEMA,
            metadata=metadata,
            supported=True,
        )

    return None


def _format_json_schema_version(uri: str) -> str:
    match = re.search(r"draft[\-/ ]?(\d{4}-\d{2})", uri, re.IGNORECASE)
    if match:
        return f"Draft {match.group(1)}"
    return uri


def _detect_asyncapi(
    text: str, extension_hint: Optional[str]
) -> Optional[MessagingDetectionResult]:
    if extension_hint not in {None, ".yaml", ".yml", ".json"}:
        return None

    match = re.search(r"^\s*asyncapi\s*:\s*['\"]?([^'\"\s]+)['\"]?", text, re.MULTILINE)
    if not match:
        return None

    version = match.group(1)
    metadata = {"version": version}
    return MessagingDetectionResult(
        standard=MessagingStandard.ASYNC_API,
        content_type=ContentType.SCHEMA,
        metadata=metadata,
        supported=False,
    )


def _detect_openapi(
    text: str, extension_hint: Optional[str]
) -> Optional[MessagingDetectionResult]:
    if extension_hint not in {None, ".yaml", ".yml", ".json"}:
        return None

    match = re.search(r"^\s*openapi\s*:\s*['\"]?([^'\"\s]+)['\"]?", text, re.MULTILINE)
    if not match:
        return None

    version = match.group(1)
    metadata = {"version": version, "paths_count": _count_openapi_paths(text)}
    return MessagingDetectionResult(
        standard=MessagingStandard.OPEN_API,
        content_type=ContentType.SCHEMA,
        metadata=metadata,
        supported=False,
    )


def _count_openapi_paths(text: str) -> int:
    paths_block = re.search(
        r"^\s*paths\s*:\s*(?:\n(?P<body>(?:\s{2,}.+\n?)+))", text, re.MULTILINE
    )
    if not paths_block:
        return 0

    body = paths_block.group("body") or ""
    count = 0
    for line in body.splitlines():
        if re.match(r"^\s{2,}/[^\s:]+:\s*$", line):
            count += 1
    return count


def _detect_proto(
    text: str, extension_hint: Optional[str]
) -> Optional[MessagingDetectionResult]:
    if extension_hint not in {None, ".proto"}:
        return None

    has_syntax = bool(
        re.search(r"^\s*syntax\s*=\s*\"proto[23]\"\s*;", text, re.MULTILINE)
    )
    message_matches = re.findall(r"^\s*message\s+\w+", text, re.MULTILINE)
    service_matches = re.findall(r"^\s*service\s+\w+", text, re.MULTILINE)

    if not message_matches and not service_matches:
        return None
    if not has_syntax and extension_hint != ".proto":
        return None

    metadata: Dict[str, Any] = {
        "message_count": len(message_matches),
        "service_count": len(service_matches),
    }
    package_match = re.search(r"^\s*package\s+([^;]+);", text, re.MULTILINE)
    if package_match:
        metadata["package"] = package_match.group(1).strip()
    syntax_match = re.search(r"^\s*syntax\s*=\s*\"([^\"]+)\"", text, re.MULTILINE)
    if syntax_match:
        metadata["syntax"] = syntax_match.group(1)

    return MessagingDetectionResult(
        standard=MessagingStandard.PROTOBUF,
        content_type=ContentType.SCHEMA,
        metadata=metadata,
        supported=False,
    )


def _detect_thrift(
    text: str, extension_hint: Optional[str]
) -> Optional[MessagingDetectionResult]:
    if extension_hint not in {None, ".thrift"}:
        return None

    has_namespace = bool(re.search(r"^\s*namespace\s+\w+\s+\w+", text, re.MULTILINE))
    struct_matches = re.findall(r"^\s*struct\s+\w+", text, re.MULTILINE)
    service_matches = re.findall(r"^\s*service\s+\w+", text, re.MULTILINE)

    if not any((has_namespace, struct_matches, service_matches)):
        return None

    metadata: Dict[str, Any] = {
        "struct_count": len(struct_matches),
        "service_count": len(service_matches),
    }
    namespace_match = re.search(r"^\s*namespace\s+\w+\s+([\w\.]+)", text, re.MULTILINE)
    if namespace_match:
        metadata["namespace"] = namespace_match.group(1)

    return MessagingDetectionResult(
        standard=MessagingStandard.THRIFT,
        content_type=ContentType.SCHEMA,
        metadata=metadata,
        supported=False,
    )


def _detect_protobuf_binary(
    extension_hint: Optional[str],
) -> Optional[MessagingDetectionResult]:
    if extension_hint in {".pb", ".pbbin", ".pb.bin", ".bin", ".protobin", ".pb2"}:
        return MessagingDetectionResult(
            standard=MessagingStandard.PROTOBUF,
            content_type=ContentType.DATA,
            metadata={"confidence": "medium"},
            supported=False,
        )
    return None
