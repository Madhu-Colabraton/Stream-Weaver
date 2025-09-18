"""Workflow specialisations for the individual applications."""
from __future__ import annotations

import json
from typing import Dict

from stream_weaver.core import DeliveryResult, FetchError, SchemaSource, SchemaWorkflow

from .registry import REGISTRY_SCHEMAS
from .transports import TRANSPORT, InMemoryTransport


class RegistryWorkflow(SchemaWorkflow):
    """App B workflow overriding A1 (fetch) to use a registry source."""

    def __init__(self, registry: Dict[str, str] | None = None):
        super().__init__()
        self.registry = registry or REGISTRY_SCHEMAS

    def fetch_schema(self, source: SchemaSource) -> str:
        subject = (source.metadata or {}).get("subject")
        if subject:
            try:
                return self.registry[subject]
            except KeyError as exc:  # pragma: no cover - defensive
                raise FetchError(f"Subject '{subject}' not found in registry.") from exc
        return super().fetch_schema(source)


class ProducerWorkflow(RegistryWorkflow):
    """App C workflow that overrides delivery to push to a transport."""

    def __init__(self, transport: InMemoryTransport | None = None, registry: Dict[str, str] | None = None):
        super().__init__(registry=registry)
        self.transport = transport or TRANSPORT

    def deliver(self, kind: str, schema: Dict[str, object], instance: Dict[str, object]) -> DeliveryResult:
        ack = self.transport.send({
            "kind": kind,
            "schema": schema,
            "instance": instance,
        })
        payload = json.dumps({"status": "queued", "ack": ack}).encode("utf-8")
        return DeliveryResult(
            payload=payload,
            mimetype="application/json",
            filename=None,
            inline=True,
            metadata={"ack": ack},
        )


class ConsumerWorkflow(ProducerWorkflow):
    """App D workflow that validates incoming records and reuses delivery."""

    def consume(self, subject: str, record: Dict[str, object]):
        load_result = self.load(SchemaSource(metadata={"subject": subject}))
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
