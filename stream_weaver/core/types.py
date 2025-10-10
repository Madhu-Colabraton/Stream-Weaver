"""Core datatypes used by the Stream-Weaver workflow."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, Optional


@dataclass
class SchemaSource:
    """Represents the origin of a schema passed into the workflow."""

    inline: Optional[str] = None
    file_bytes: Optional[bytes] = None
    url: Optional[str] = None
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass
class AvroContainerPreview:
    """Preview extracted from an Avro object container."""

    schema: Dict[str, Any]
    first_record: Optional[Any]


@dataclass
class MessagingDetection:
    """Metadata returned by the messaging detector."""

    standard: str
    content_type: str
    metadata: Dict[str, Any] = field(default_factory=dict)
    supported: bool = False


@dataclass
class SchemaFetchResult:
    """Result returned by :meth:`SchemaWorkflow.fetch_schema`."""

    text: Optional[str] = None
    avro_container: Optional[AvroContainerPreview] = None
    messaging_detection: Optional[MessagingDetection] = None


@dataclass
class WorkflowLoadResult:
    """Return value for the load pipeline (A1–A4)."""

    kind: str
    flattened_schema: Dict[str, Any]
    ast: Any
    fields: Any
    metadata: Dict[str, Any] = field(default_factory=dict)
    populated: Optional[Dict[str, Any]] = None
    dummy_envelope: Optional[Dict[str, Any]] = None
    display_schema: Optional[Dict[str, Any]] = None
    original_schema: Optional[Dict[str, Any]] = None

    def as_dict(self) -> Dict[str, Any]:
        flattened = (
            self.display_schema
            if self.display_schema is not None
            else self.flattened_schema
        )
        data = {
            "kind": self.kind,
            "flattened_schema": flattened,
            "ast": self.ast,
            "fields": self.fields,
            "metadata": self.metadata,
        }
        if self.populated is not None:
            data["populated"] = self.populated
        if self.dummy_envelope is not None:
            payload = dict(self.dummy_envelope)
            payload.setdefault("active", True)
            if self.original_schema is not None:
                payload.setdefault("original_schema", self.original_schema)
        else:
            payload = {"active": False}
        data["dummy_envelope"] = payload
        if self.original_schema is not None:
            data.setdefault("original_schema", self.original_schema)
        return data


@dataclass
class DeliveryResult:
    """Represents the payload produced by the delivery stage."""

    payload: bytes
    mimetype: str
    filename: Optional[str]
    inline: bool = False
    headers: Dict[str, str] = field(default_factory=dict)
    metadata: Optional[Dict[str, Any]] = None


@dataclass
class WorkflowExportResult:
    """Result returned by :meth:`SchemaWorkflow.export`."""

    validated_instance: Dict[str, Any]
    delivery: DeliveryResult
    validated_instances: list[Dict[str, Any]] = field(default_factory=list)
