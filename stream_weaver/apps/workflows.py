"""Workflow specialisations for the individual applications."""
from __future__ import annotations

import json
from typing import Any, Dict, Optional

from stream_weaver.core import DeliveryResult, FetchError, SchemaSource, SchemaWorkflow
from stream_weaver.core.types import WorkflowLoadResult

from .registry import (
    SESSION_STORE,
    SchemaRegistryAuthError,
    SchemaRegistryError,
    SchemaRegistryNotFound,
    SchemaRegistrySessionStore,
    extract_schema_display_name,
)
from .transports import TRANSPORT, InMemoryTransport


class RegistryWorkflow(SchemaWorkflow):
    """Workflow that fetches schemas from a live Schema Registry."""

    def __init__(self, session_store: SchemaRegistrySessionStore | None = None):
        super().__init__()
        self.session_store = session_store or SESSION_STORE

    def load(self, source: SchemaSource) -> WorkflowLoadResult:
        metadata = dict(source.metadata or {})
        subject = metadata.get("subject")
        session_id = metadata.get("session")
        version = metadata.get("version")

        if subject and session_id:
            try:
                session = self.session_store.get(session_id)
            except KeyError as exc:
                raise FetchError("Unknown or expired Schema Registry session identifier.") from exc

            try:
                schema_text, registry_info = session.get_schema_text(subject, version=version)
            except SchemaRegistryNotFound as exc:
                raise FetchError(str(exc)) from exc
            except SchemaRegistryAuthError as exc:
                raise FetchError(str(exc)) from exc
            except SchemaRegistryError as exc:
                raise FetchError(
                    f"Failed to fetch schema for subject '{subject}': {exc}"
                ) from exc

            enriched_metadata = {
                "subject": registry_info.get("subject", subject),
                "session": session_id,
            }
            client_id = getattr(session, "client_id", None)
            if client_id:
                enriched_metadata["client_id"] = client_id
            if registry_info.get("version") is not None:
                enriched_metadata["version"] = registry_info.get("version")
            if registry_info.get("id") is not None:
                enriched_metadata["schema_id"] = registry_info.get("id")
            if registry_info.get("schemaType"):
                enriched_metadata["schema_type"] = registry_info.get("schemaType")
            if registry_info.get("references"):
                enriched_metadata["references"] = registry_info.get("references")

            schema_name = extract_schema_display_name(
                schema_text, registry_info.get("schemaType")
            )
            if schema_name:
                enriched_metadata["name"] = schema_name

            inline_source = SchemaSource(inline=schema_text, metadata=enriched_metadata)
            result = super().load(inline_source)
            result.metadata.update(enriched_metadata)
            return result

        if subject and not session_id:
            raise FetchError("Provide a Schema Registry session identifier.")

        return super().load(source)


class ProducerWorkflow(RegistryWorkflow):
    """App C workflow that overrides delivery to push to a transport."""

    def __init__(
        self,
        transport: InMemoryTransport | None = None,
        session_store: SchemaRegistrySessionStore | None = None,
    ):
        super().__init__(session_store=session_store)
        self.transport = transport or TRANSPORT

    def deliver(
        self,
        kind: str,
        schema: Dict[str, object],
        instance: Dict[str, object],
        *,
        app_properties: Optional[Dict[str, object]] = None,
    ) -> DeliveryResult:
        kafka_headers: Dict[str, Any] = {}
        if app_properties:
            kafka_headers.update(app_properties)

        record = {
            "kind": kind,
            "schema": schema,
            "instance": instance,
            "headers": {"kafka": kafka_headers},
        }

        ack = self.transport.send(record)
        headers_metadata = {"kafka": dict(kafka_headers)}
        payload = json.dumps({"status": "queued", "ack": ack}).encode("utf-8")
        return DeliveryResult(
            payload=payload,
            mimetype="application/json",
            filename=None,
            inline=True,
            metadata={"ack": ack, "headers": headers_metadata},
        )


class ConsumerWorkflow(ProducerWorkflow):
    """App D workflow that validates incoming records and reuses delivery."""

    def consume(
        self,
        subject: str,
        record: Dict[str, object],
        *,
        session: Optional[str] = None,
        version: Optional[str | int] = None,
    ):
        metadata = {"subject": subject}
        if session is not None:
            metadata["session"] = session
        if version is not None:
            metadata["version"] = version

        load_result = self.load(SchemaSource(metadata=metadata))
        validated = self.prepare_instance(load_result.kind, load_result.flattened_schema, record)
        delivery = super().deliver(load_result.kind, load_result.flattened_schema, validated)
        ack = (delivery.metadata or {}).get("ack") if isinstance(delivery.metadata, dict) else None
        return {
            "kind": load_result.kind,
            "ast": load_result.ast,
            "fields": load_result.fields,
            "validated_instance": validated,
            "transport_ack": ack,
        }
