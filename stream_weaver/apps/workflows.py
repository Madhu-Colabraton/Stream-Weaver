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
from .transports import KAFKA_TRANSPORT, TRANSPORT, InMemoryTransport, KafkaTransport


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
        kafka_transport: KafkaTransport | None = None,
    ):
        super().__init__(session_store=session_store)
        self.transport = transport or TRANSPORT
        self.kafka_transport = kafka_transport or KAFKA_TRANSPORT

    def deliver(
        self,
        kind: str,
        schema: Dict[str, object],
        instance: Dict[str, object],
        *,
        app_properties: Optional[Dict[str, object]] = None,
        transport_options: Optional[Dict[str, Any]] = None,
    ) -> DeliveryResult:
        kafka_headers: Dict[str, Any] = {}
        if app_properties:
            kafka_headers.update(app_properties)

        options = dict(transport_options or {})
        session_id = options.get("session_id")
        subject = options.get("subject")
        topic = options.get("topic")
        partition = options.get("partition")
        key = options.get("key")

        record = {
            "kind": kind,
            "schema": schema,
            "instance": instance,
            "headers": {"kafka": kafka_headers},
            "transport": {
                "session": session_id,
                "subject": subject,
                "topic": topic,
                "partition": partition,
                "key": key,
            },
        }

        ack: Dict[str, Any] = {}

        memory_ack = self.transport.send(record)
        if isinstance(memory_ack, dict):
            ack.update(memory_ack)

        client_properties = None
        if isinstance(session_id, str) and session_id:
            try:
                session = self.session_store.get(session_id)
            except KeyError:
                session = None
            if session is not None:
                client_properties = getattr(session, "client_properties", None)

        kafka_ack = None
        if self.kafka_transport is not None:
            kafka_ack = self.kafka_transport.send(
                record,
                client_properties=client_properties,
                topic=topic,
                partition=partition,
                key=key,
                subject=subject,
                session_id=session_id,
            )
        if kafka_ack:
            ack["kafka"] = kafka_ack

        headers_metadata = {"kafka": dict(kafka_headers)}
        payload = json.dumps({"status": "queued", "ack": ack}).encode("utf-8")

        transport_metadata = {
            "session": session_id,
            "subject": subject,
            "topic": topic,
            "partition": partition,
            "key": key,
        }
        transport_metadata = {
            key: value
            for key, value in transport_metadata.items()
            if value not in (None, "")
        }

        return DeliveryResult(
            payload=payload,
            mimetype="application/json",
            filename=None,
            inline=True,
            metadata={"ack": ack, "headers": headers_metadata, "transport": transport_metadata},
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
        transport_options = {
            "session_id": session,
            "subject": subject,
        }
        delivery = super().deliver(
            load_result.kind,
            load_result.flattened_schema,
            validated,
            transport_options=transport_options,
        )
        ack = (delivery.metadata or {}).get("ack") if isinstance(delivery.metadata, dict) else None
        return {
            "kind": load_result.kind,
            "ast": load_result.ast,
            "fields": load_result.fields,
            "validated_instance": validated,
            "transport_ack": ack,
        }
