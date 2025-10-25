"""Workflow specialisations for the individual applications."""

from __future__ import annotations

import base64
import binascii
import json
import struct
from collections.abc import Mapping
from copy import deepcopy
from io import BytesIO
from typing import Any, Dict, Optional

from fastavro import parse_schema, schemaless_writer
from server.avro_schema import prepare_named_types_for_parsing
from server.validate_export import _normalize_avro_preview_types

from stream_weaver.core import (
    DeliveryResult,
    FetchError,
    SchemaProcessingError,
    SchemaSource,
    SchemaWorkflow,
)
from stream_weaver.core.sw_server_core import (
    SchemasDictionary,
    SubjectsDictionary,
    SubjectsSchemasMap,
)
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


def _interpret_app_properties_payload(
    app_properties: Any,
) -> tuple[str | None, Dict[str, Any] | None, Dict[str, Any] | None]:
    if not isinstance(app_properties, dict):
        return (None, None, None)

    format_value = app_properties.get("format")
    format_hint = (
        format_value.lower().strip() if isinstance(format_value, str) else None
    )

    json_entries: Dict[str, Any] | None = None
    if "json" in app_properties:
        json_candidate = app_properties.get("json")
        if isinstance(json_candidate, dict):
            json_entries = dict(json_candidate)
        elif json_candidate is None:
            json_entries = None

    avro_payload: Dict[str, Any] | None = None
    if "avro" in app_properties:
        avro_candidate = app_properties.get("avro")
        if isinstance(avro_candidate, dict):
            avro_payload = {}
            entries_candidate = avro_candidate.get("entries")
            if isinstance(entries_candidate, dict):
                avro_payload["entries"] = dict(entries_candidate)
            binary_candidate = avro_candidate.get("binary")
            if isinstance(binary_candidate, str):
                avro_payload["binary"] = binary_candidate
            schema_candidate = avro_candidate.get("schema")
            if isinstance(schema_candidate, dict):
                avro_payload["schema"] = dict(schema_candidate)
            if not avro_payload:
                avro_payload = None
        elif avro_candidate is None:
            avro_payload = None

    entries_candidate = app_properties.get("entries")
    if isinstance(entries_candidate, dict):
        if format_hint == "avro":
            avro_payload = avro_payload or {}
            avro_payload.setdefault("entries", dict(entries_candidate))
        elif json_entries is None:
            json_entries = dict(entries_candidate)

    binary_candidate = app_properties.get("binary")
    if isinstance(binary_candidate, str):
        avro_payload = avro_payload or {}
        avro_payload["binary"] = binary_candidate

    schema_candidate = app_properties.get("schema")
    if isinstance(schema_candidate, dict):
        avro_payload = avro_payload or {}
        avro_payload["schema"] = dict(schema_candidate)

    if json_entries is None and avro_payload is None:
        recognised = {"format", "json", "avro", "entries", "binary", "schema"}
        legacy_entries = {
            key: value
            for key, value in app_properties.items()
            if isinstance(key, str) and key not in recognised
        }
        if legacy_entries:
            json_entries = dict(legacy_entries)

    return (format_hint, json_entries, avro_payload)


def _determine_app_properties_format(
    kind: str,
    format_hint: str | None,
    json_entries: Dict[str, Any] | None,
    avro_payload: Dict[str, Any] | None,
) -> str | None:
    preferred = "avro" if isinstance(kind, str) and kind.lower() == "avro" else "json"
    if format_hint in {"json", "avro"}:
        preferred = format_hint

    if preferred == "avro":
        if avro_payload is not None:
            return "avro"
        if json_entries is not None:
            return "json"
        return None

    if preferred == "json":
        if json_entries is not None:
            return "json"
        if avro_payload is not None:
            return "avro"
        return None

    return None


def _build_json_app_headers(entries: Dict[str, Any]) -> Dict[str, Any]:
    return {key: value for key, value in entries.items() if isinstance(key, str)}


def _build_avro_app_headers(payload: Dict[str, Any]) -> Dict[str, Any]:
    headers: Dict[str, Any] = {}

    entries = payload.get("entries")
    if isinstance(entries, dict):
        headers.update(
            {key: value for key, value in entries.items() if isinstance(key, str)}
        )

    binary_value = payload.get("binary")
    if isinstance(binary_value, str) and binary_value:
        try:
            headers["app.properties.avro"] = base64.b64decode(
                binary_value, validate=True
            )
        except (binascii.Error, ValueError) as exc:
            raise ValueError("Invalid base64 value for app.properties.avro") from exc

    schema_value = payload.get("schema")
    if isinstance(schema_value, dict) and schema_value:
        headers["app.properties.schema"] = json.dumps(
            schema_value, ensure_ascii=False, separators=(",", ":")
        )

    return headers


def _serialise_header_metadata(headers: Dict[str, Any]) -> Dict[str, Any]:
    metadata: Dict[str, Any] = {}
    for key, value in headers.items():
        if not isinstance(key, str):
            continue
        if isinstance(value, (bytes, bytearray, memoryview)):
            metadata[key] = base64.b64encode(bytes(value)).decode("ascii")
        else:
            metadata[key] = value
    return metadata


def _coerce_schema_id(candidate: Any) -> Optional[int]:
    if candidate is None or isinstance(candidate, bool):
        return None
    if isinstance(candidate, int):
        return candidate if candidate >= 0 else None
    if isinstance(candidate, float):
        if not candidate.is_integer() or candidate < 0:
            return None
        return int(candidate)
    if isinstance(candidate, (bytes, bytearray, memoryview)):
        try:
            text = bytes(candidate).decode("utf-8")
        except UnicodeDecodeError:
            return None
        return _coerce_schema_id(text)
    if isinstance(candidate, str):
        stripped = candidate.strip()
        if not stripped:
            return None
        try:
            value = int(stripped)
        except ValueError:
            return None
        return value if value >= 0 else None
    return None


def _extract_schema_id(*sources: Mapping[str, Any] | None) -> Optional[int]:
    for source in sources:
        if not isinstance(source, Mapping):
            continue
        for key in ("schema_id", "schemaId", "id"):
            if key in source:
                value = _coerce_schema_id(source.get(key))
                if value is not None:
                    return value
    return None


_CONFLUENT_MAGIC_BYTE = b"\x00"


def _encode_avro_with_schema_id(
    schema: Mapping[str, Any], instance: Mapping[str, Any], schema_id: int
) -> bytes:
    prepared = prepare_named_types_for_parsing(schema)
    parsed = parse_schema(prepared)
    buffer = BytesIO()
    schemaless_writer(buffer, parsed, instance)
    return _CONFLUENT_MAGIC_BYTE + struct.pack(">I", schema_id) + buffer.getvalue()


class RegistryWorkflow(SchemaWorkflow):
    """Workflow that fetches schemas from the cache or a live Schema Registry."""

    def __init__(self, session_store: SchemaRegistrySessionStore | None = None):
        super().__init__()
        self.session_store = session_store or SESSION_STORE

    def _load_from_cache(
        self, metadata: Dict[str, Any]
    ) -> tuple[SchemaSource, Dict[str, Any]] | None:
        schema_entry = None
        schema_text: str | None = None

        schema_id = _extract_schema_id(metadata)
        subject_name = metadata.get("subject")
        version_hint = metadata.get("version")

        version_number: int | None = None
        if version_hint is not None:
            try:
                version_number = int(version_hint)
            except (TypeError, ValueError) as exc:
                raise FetchError("Invalid schema version specified.") from exc

        if schema_id is not None:
            try:
                schema_entry = SchemasDictionary.get_schema_metadata(schema_id)
            except KeyError:
                schema_entry = None
        elif subject_name:
            try:
                subject_id = SubjectsDictionary.get_subject_id(subject_name)
            except KeyError:
                return None

            try:
                if version_number is None:
                    schema_entry = (
                        SubjectsSchemasMap.get_latest_schema_metadata_for_subject(
                            subject_id
                        )
                    )
                else:
                    schema_entry = (
                        SubjectsSchemasMap.get_schema_metadata_for_subject_version(
                            subject_id, version_number
                        )
                    )
            except KeyError:
                return None

        if schema_entry is None:
            return None

        try:
            schema_text = SchemasDictionary.get_schema(schema_entry.schema_id)
        except KeyError as exc:
            raise FetchError(
                f"Cached schema text for id {schema_entry.schema_id} is unavailable."
            ) from exc

        subjects = SubjectsSchemasMap.get_subjects_for_schema(schema_entry.schema_id)
        enriched_metadata: Dict[str, Any] = dict(metadata)
        if subjects:
            enriched_metadata.setdefault("subjects", [s.subject_name for s in subjects])
            if not subject_name:
                enriched_metadata["subject"] = subjects[0].subject_name
                enriched_metadata["subject_id"] = subjects[0].id
            else:
                for entry in subjects:
                    if entry.subject_name == subject_name:
                        enriched_metadata.setdefault("subject_id", entry.id)
                        break

        enriched_metadata["schema_id"] = schema_entry.schema_id
        enriched_metadata["version"] = schema_entry.version
        enriched_metadata["schema_type"] = schema_entry.schema_type
        enriched_metadata["name"] = schema_entry.schema_name

        inline_source = SchemaSource(inline=schema_text, metadata=enriched_metadata)
        return inline_source, enriched_metadata

    def load(self, source: SchemaSource) -> WorkflowLoadResult:
        metadata = dict(source.metadata or {})
        session_id = metadata.get("session")
        subject = metadata.get("subject")

        cached = self._load_from_cache(metadata)
        if cached is not None:
            inline_source, enriched_metadata = cached
            result = super().load(inline_source)
            result.metadata.update(enriched_metadata)
            return result

        if subject and session_id:
            try:
                session = self.session_store.get(session_id)
            except KeyError as exc:
                raise FetchError(
                    "Unknown or expired Schema Registry session identifier."
                ) from exc

            try:
                schema_text, registry_info = session.get_schema_text(
                    subject, version=metadata.get("version")
                )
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
        dummy_envelope: Optional[Dict[str, Any]] = None,
        app_properties: Optional[Dict[str, object]] = None,
        transport_options: Optional[Dict[str, Any]] = None,
    ) -> DeliveryResult:
        format_hint, json_entries, avro_payload = _interpret_app_properties_payload(
            app_properties
        )
        selected_format = _determine_app_properties_format(
            kind, format_hint, json_entries, avro_payload
        )

        if selected_format == "avro" and avro_payload is not None:
            kafka_headers = _build_avro_app_headers(avro_payload)
        elif selected_format == "json" and json_entries is not None:
            kafka_headers = _build_json_app_headers(json_entries)
        elif isinstance(app_properties, dict):
            kafka_headers = {
                key: value
                for key, value in app_properties.items()
                if isinstance(key, str)
            }
        else:
            kafka_headers = {}

        headers_metadata: Dict[str, Any] = {}
        if selected_format is not None:
            headers_metadata["format"] = selected_format
        if json_entries is not None:
            headers_metadata["json"] = dict(json_entries)
        if avro_payload is not None:
            headers_metadata["avro"] = dict(avro_payload)

        base_delivery = super().deliver(
            kind,
            schema,
            instance,
            dummy_envelope=dummy_envelope,
        )

        payload_bytes = base_delivery.payload
        payload_mimetype = base_delivery.mimetype
        payload_filename = base_delivery.filename
        payload_inline = base_delivery.inline
        payload_metadata = dict(base_delivery.metadata or {})

        options = dict(transport_options or {})
        schema_metadata_raw = options.pop("schema_metadata", None)
        schema_metadata = (
            dict(schema_metadata_raw)
            if isinstance(schema_metadata_raw, Mapping)
            else None
        )
        producer_properties_raw = options.pop("producer_properties", None)
        session_id = options.get("session_id")
        subject = options.get("subject")
        subject_id = options.get("subject_id")
        topic = options.get("topic")
        topic_id = options.get("topic_id")
        partition = options.get("partition")
        key = options.get("key")

        schema_id = _extract_schema_id(schema_metadata, payload_metadata)

        if kind.lower() == "avro" and schema_id is not None:
            try:
                payload_bytes = _encode_avro_with_schema_id(schema, instance, schema_id)
                payload_mimetype = "application/octet-stream"
                payload_metadata.setdefault("schema_id", schema_id)
            except Exception as exc:  # pragma: no cover - defensive
                raise SchemaProcessingError(
                    f"Failed to encode Avro payload using schema ID {schema_id}: {exc}"
                ) from exc

        if schema_id is not None:
            kafka_headers = dict(kafka_headers)
            kafka_headers.setdefault("schemaId", str(schema_id))

        producer_properties: Mapping[str, Any] | None = None
        if isinstance(producer_properties_raw, Mapping):
            producer_properties = {
                str(key): (value if isinstance(value, str) else str(value))
                for key, value in producer_properties_raw.items()
                if isinstance(key, str)
            }

        record = {
            "kind": kind,
            "schema": schema,
            "instance": instance,
            "payload": payload_bytes,
            "mimetype": payload_mimetype,
            "headers": {"kafka": kafka_headers},
            "transport": {
                "session": session_id,
                "subject": subject,
                "subject_id": subject_id,
                "topic": topic,
                "topic_id": topic_id,
                "partition": partition,
                "key": key,
            },
        }

        ack: Dict[str, Any] = {}

        memory_ack = self.transport.send(record)
        if isinstance(memory_ack, dict):
            ack.update(memory_ack)

        client_properties = None
        if producer_properties is not None:
            client_properties = producer_properties
        elif isinstance(session_id, str) and session_id:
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
                payload=payload_bytes,
                mimetype=payload_mimetype,
            )
        if kafka_ack:
            ack["kafka"] = kafka_ack

        headers_metadata["kafka"] = _serialise_header_metadata(kafka_headers)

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

        status_value = payload_metadata.get("status") or "queued"

        return DeliveryResult(
            payload=payload_bytes,
            mimetype=payload_mimetype,
            filename=payload_filename,
            inline=payload_inline,
            metadata={
                **payload_metadata,
                "status": status_value,
                "ack": ack,
                "headers": headers_metadata,
                "transport": transport_metadata,
            },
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
        validated = self.prepare_instance(
            load_result.kind,
            load_result.flattened_schema,
            record,
            dummy_envelope=load_result.dummy_envelope,
        )
        preview_instance = validated
        if load_result.kind == "avro":
            try:
                preview_instance = _normalize_avro_preview_types(
                    load_result.flattened_schema,
                    deepcopy(validated),
                )
            except Exception:  # pragma: no cover - defensive
                preview_instance = deepcopy(validated)
        transport_options = {
            "session_id": session,
            "subject": subject,
        }
        delivery = super().deliver(
            load_result.kind,
            load_result.flattened_schema,
            validated,
            dummy_envelope=load_result.dummy_envelope,
            transport_options=transport_options,
        )
        ack = (
            (delivery.metadata or {}).get("ack")
            if isinstance(delivery.metadata, dict)
            else None
        )
        return {
            "kind": load_result.kind,
            "ast": load_result.ast,
            "fields": load_result.fields,
            "validated_instance": preview_instance,
            "transport_ack": ack,
        }
