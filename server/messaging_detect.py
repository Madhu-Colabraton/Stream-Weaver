"""Lightweight messaging file detection helpers."""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from typing import Any, Dict, Optional


@dataclass
class MessagingDetectionResult:
    """Represents the outcome of messaging file detection."""

    standard: str
    content_type: str
    metadata: Dict[str, Any] = field(default_factory=dict)
    supported: bool = False
    text_preview: Optional[str] = None


_FRIENDLY_EXTENSIONS = {
    ".proto": "protobuf",
    ".thrift": "thrift",
}


def detect_messaging_file(data: bytes, *, filename: str | None = None) -> Optional[MessagingDetectionResult]:
    """Best-effort messaging file detector.

    The detector is intentionally conservative—it only returns a result when the
    payload is confidently recognised.  Consumers can use the detection
    metadata to decide how to surface unsupported-but-recognised formats.
    """

    if len(data) >= 4 and data[:4] == b"Obj\x01":
        # Avro object container – supported elsewhere in the workflow.
        return MessagingDetectionResult(
            standard="avro",
            content_type="schema+data",
            metadata={"note": "Avro object container"},
            supported=True,
        )

    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        text = None

    if text is None:
        return None

    stripped = text.strip()
    extension = None
    if filename:
        lowered = filename.lower()
        for suffix, standard in _FRIENDLY_EXTENSIONS.items():
            if lowered.endswith(suffix):
                extension = standard
                break

    proto_detection = _detect_proto(stripped, extension)
    if proto_detection:
        proto_detection.text_preview = text
        return proto_detection

    thrift_detection = _detect_thrift(stripped, extension)
    if thrift_detection:
        thrift_detection.text_preview = text
        return thrift_detection

    schema_payload_detection = _detect_schema_payload(stripped)
    if schema_payload_detection:
        schema_payload_detection.text_preview = text
        return schema_payload_detection

    return None


def _detect_proto(text: str, extension_hint: str | None) -> Optional[MessagingDetectionResult]:
    if extension_hint not in {None, "protobuf"}:
        return None

    has_syntax = bool(re.search(r"^\s*syntax\s*=\s*\"proto[23]\"\s*;", text, re.MULTILINE))
    has_message = bool(re.search(r"^\s*message\s+\w+", text, re.MULTILINE))
    has_service = bool(re.search(r"^\s*service\s+\w+", text, re.MULTILINE))

    if not has_message and not has_service:
        return None
    if not has_syntax and extension_hint != "protobuf":
        return None

    metadata: Dict[str, Any] = {
        "message_count": len(re.findall(r"^\s*message\s+\w+", text, re.MULTILINE)),
        "service_count": len(re.findall(r"^\s*service\s+\w+", text, re.MULTILINE)),
    }
    package_match = re.search(r"^\s*package\s+([^;]+);", text, re.MULTILINE)
    if package_match:
        metadata["package"] = package_match.group(1).strip()
    syntax_match = re.search(r"^\s*syntax\s*=\s*\"([^\"]+)\"", text, re.MULTILINE)
    if syntax_match:
        metadata["syntax"] = syntax_match.group(1)

    return MessagingDetectionResult(
        standard="protobuf",
        content_type="schema",
        metadata=metadata,
        supported=False,
    )


def _detect_thrift(text: str, extension_hint: str | None) -> Optional[MessagingDetectionResult]:
    if extension_hint not in {None, "thrift"}:
        return None

    has_namespace = bool(re.search(r"^\s*namespace\s+\w+\s+\w+", text, re.MULTILINE))
    has_struct = bool(re.search(r"^\s*struct\s+\w+", text, re.MULTILINE))
    has_service = bool(re.search(r"^\s*service\s+\w+", text, re.MULTILINE))

    if not any((has_namespace, has_struct, has_service)):
        return None

    metadata: Dict[str, Any] = {
        "struct_count": len(re.findall(r"^\s*struct\s+\w+", text, re.MULTILINE)),
        "service_count": len(re.findall(r"^\s*service\s+\w+", text, re.MULTILINE)),
    }
    namespace_match = re.search(r"^\s*namespace\s+\w+\s+([\w\.]+)", text, re.MULTILINE)
    if namespace_match:
        metadata["namespace"] = namespace_match.group(1)

    return MessagingDetectionResult(
        standard="thrift",
        content_type="schema",
        metadata=metadata,
        supported=False,
    )


def _detect_schema_payload(text: str) -> Optional[MessagingDetectionResult]:
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        return None

    if not isinstance(parsed, dict):
        return None

    if "schema" not in parsed or "payload" not in parsed:
        return None

    metadata: Dict[str, Any] = {}
    schema_value = parsed.get("schema")
    payload_value = parsed.get("payload")

    if isinstance(schema_value, dict):
        metadata["schema"] = schema_value
        schema_type = schema_value.get("type")
        if isinstance(schema_type, str):
            metadata["schema_type"] = schema_type
    if payload_value is not None:
        metadata["payload"] = payload_value

    topic = parsed.get("topic")
    if isinstance(topic, str) and topic.strip():
        metadata["topic"] = topic.strip()

    return MessagingDetectionResult(
        standard="kafka_connect",
        content_type="schema+data",
        metadata=metadata,
        supported=False,
    )
