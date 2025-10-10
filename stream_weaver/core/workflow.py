"""Shared A1–A6 workflow used across Stream-Weaver apps."""

from __future__ import annotations

import inspect
import json
import traceback
from collections import OrderedDict
from copy import deepcopy
from io import BytesIO
from typing import Any, Dict

from fastavro import reader as avro_reader
from fastavro import writer as avro_writer
from fastavro.schema import parse_schema
from server.avro_schema import prepare_named_types_for_parsing
from server.field_spec import build_avro_field_specs, build_json_field_specs
from server.messaging_detect import detect_messaging_file
from server.schema_detect import (
    JSON_KEYWORDS,
    JSON_METADATA_ONLY_KEYS,
    detect_schema_kind_or_fail,
)
from server.schema_normalize import normalize_to_ordered_ast
from server.schema_ref import flatten_refs_or_fail
from server.utils import fetch_bytes_limit, fetch_text_limit, format_size_limit
from server.validate_export import (
    _normalize_avro_nulls,
    _normalize_avro_preview_types,
    validate_and_render_export,
)

from .coercion import coerce_instance_by_fields
from .debug import build_debug_zip_bytes
from .errors import (
    DeliveryError,
    FetchError,
    FieldValidationError,
    SchemaProcessingError,
)
from .types import (
    AvroContainerPreview,
    DeliveryResult,
    MessagingDetection,
    SchemaFetchResult,
    SchemaSource,
    WorkflowExportResult,
    WorkflowLoadResult,
)
from .utils import enum_value


class SchemaWorkflow:
    """Encapsulates the A1–A6 schema workflow used by every app."""

    max_bytes: int = 5 * 1024 * 1024

    # --------- A1: fetch schema ---------
    def fetch_schema(self, source: SchemaSource) -> SchemaFetchResult:
        if source.inline is not None:
            return SchemaFetchResult(text=source.inline)

        if source.file_bytes is not None:
            data = source.file_bytes
            if len(data) > self.max_bytes:
                limit_label = format_size_limit(self.max_bytes)
                raise FetchError(f"Schema size exceeds {limit_label} limit.")
            filename_hint = None
            if source.metadata and isinstance(source.metadata.get("name"), str):
                filename_hint = source.metadata.get("name")

            detection_result = detect_messaging_file(data, filename=filename_hint)
            detection_payload: MessagingDetection | None = None
            if detection_result is not None:
                standard_value = enum_value(detection_result.standard)
                content_type_value = enum_value(detection_result.content_type)
                detection_payload = MessagingDetection(
                    standard=standard_value,
                    content_type=content_type_value,
                    metadata=dict(detection_result.metadata),
                    supported=detection_result.supported,
                )

                if (
                    detection_result.supported
                    and standard_value == "avro"
                    and content_type_value == "schema+data"
                ):
                    container = self._extract_avro_container_preview(data)
                    return SchemaFetchResult(
                        avro_container=container,
                        messaging_detection=detection_payload,
                    )

                if not detection_result.supported:
                    text_payload = detection_result.text_preview
                    if text_payload is None:
                        try:
                            text_payload = data.decode("utf-8", errors="strict")
                        except UnicodeDecodeError:  # pragma: no cover - defensive
                            text_payload = None
                    return SchemaFetchResult(
                        text=text_payload,
                        messaging_detection=detection_payload,
                    )

            if self._is_avro_object_container(data):
                container = self._extract_avro_container_preview(data)
                return SchemaFetchResult(
                    avro_container=container,
                    messaging_detection=detection_payload,
                )
            try:
                text = data.decode("utf-8", errors="strict")
            except UnicodeDecodeError as exc:  # pragma: no cover - defensive
                raise FetchError(f"Schema is not valid UTF-8: {exc}") from exc
            return SchemaFetchResult(text=text, messaging_detection=detection_payload)

        if source.url:
            trimmed = source.url
            for separator in ("#", "?"):
                if separator in trimmed:
                    trimmed = trimmed.split(separator, 1)[0]
            if trimmed.lower().endswith(".avro"):
                data = fetch_bytes_limit(source.url, max_bytes=self.max_bytes)
                if self._is_avro_object_container(data):
                    container = self._extract_avro_container_preview(data)
                    return SchemaFetchResult(avro_container=container)
                try:
                    text = data.decode("utf-8", errors="strict")
                except UnicodeDecodeError:
                    text = fetch_text_limit(source.url, max_bytes=self.max_bytes)
                return SchemaFetchResult(text=text)

            text = fetch_text_limit(source.url, max_bytes=self.max_bytes)
            return SchemaFetchResult(text=text)

        raise FetchError("Provide a schema file, inline text, or URL.")

    # --------- A2 + A3 + A4 ---------
    def parse_and_flatten(self, raw_text: str) -> tuple[str, Dict[str, Any]]:
        try:
            stripped = self._strip_json_comments(raw_text)
            document = json.loads(stripped, object_pairs_hook=OrderedDict)
        except json.JSONDecodeError as exc:
            raise SchemaProcessingError(f"Schema is not valid JSON: {exc}") from exc

        try:
            kind = detect_schema_kind_or_fail(document)
        except ValueError as exc:
            fallback_kind = None
            if isinstance(document, dict):
                candidates = self._extract_json_property_candidates(document)
                if candidates:
                    fallback_kind = "json"
            if fallback_kind is None:
                raise SchemaProcessingError(str(exc)) from exc
            kind = fallback_kind
        flattened = flatten_refs_or_fail(document, kind)
        return kind, flattened

    @staticmethod
    def _strip_json_comments(text: str) -> str:
        """Remove C/CPP style comments while preserving character positions."""

        chars = list(text)
        length = len(chars)
        i = 0
        in_string = False
        escape = False

        while i < length:
            ch = chars[i]

            if in_string:
                if escape:
                    escape = False
                elif ch == "\\":
                    escape = True
                elif ch == '"':
                    in_string = False
                i += 1
                continue

            if ch == '"':
                in_string = True
                i += 1
                continue

            if ch == "/" and i + 1 < length:
                next_char = chars[i + 1]
                if next_char == "/":
                    chars[i] = " "
                    chars[i + 1] = " "
                    j = i + 2
                    while j < length and chars[j] not in ("\n", "\r"):
                        chars[j] = " "
                        j += 1
                    i = j
                    continue
                if next_char == "*":
                    chars[i] = " "
                    chars[i + 1] = " "
                    j = i + 2
                    closed = False
                    while j < length:
                        current = chars[j]
                        if current == "*" and j + 1 < length and chars[j + 1] == "/":
                            chars[j] = " "
                            chars[j + 1] = " "
                            j += 2
                            closed = True
                            break
                        if current not in ("\n", "\r"):
                            chars[j] = " "
                        j += 1
                    if not closed:
                        i = j
                        continue
                    i = j
                    continue

            i += 1

        return "".join(chars)

    def build_view_model(
        self, kind: str, flattened_schema: Dict[str, Any]
    ) -> WorkflowLoadResult:
        (
            effective_schema,
            dummy_envelope,
            display_schema,
        ) = self._ensure_schema_envelope(kind, flattened_schema)

        ast_source = effective_schema
        if display_schema is not None:
            if isinstance(display_schema, dict) and "type" not in display_schema:
                ast_source = effective_schema
            else:
                ast_source = display_schema
        ast = normalize_to_ordered_ast(ast_source, kind)
        if kind == "json":
            fields = build_json_field_specs(effective_schema)
        else:
            fields = build_avro_field_specs(effective_schema)
        return WorkflowLoadResult(
            kind=kind,
            flattened_schema=effective_schema,
            ast=ast,
            fields=fields,
            dummy_envelope=dummy_envelope,
            display_schema=display_schema,
            original_schema=display_schema,
        )

    def load(self, source: SchemaSource) -> WorkflowLoadResult:
        fetch_result = self.fetch_schema(source)
        raw = self._require_text(fetch_result)
        kind, flattened = self.parse_and_flatten(raw)
        result = self.build_view_model(kind, flattened)
        if source.metadata:
            result.metadata.update(source.metadata)
        return result

    # --------- A5 ---------
    @staticmethod
    def prepare_instance(
        kind: str,
        schema: Dict[str, Any],
        instance: Dict[str, Any],
        *,
        dummy_envelope: Dict[str, Any] | None = None,
    ) -> Dict[str, Any]:
        effective_schema, _ = SchemaWorkflow._resolve_effective_schema(
            kind, schema, dummy_envelope
        )
        try:
            coerced = coerce_instance_by_fields(
                kind,
                effective_schema,
                SchemaWorkflow._strip_dummy_envelope_instance(
                    kind, instance, dummy_envelope
                ),
            )
            validated = validate_and_render_export(kind, effective_schema, coerced)
        except ValueError as exc:
            message = str(exc) or "Validation failed"
            raise FieldValidationError(message) from exc

        return SchemaWorkflow._strip_dummy_envelope_instance(
            kind, validated, dummy_envelope
        )

    def prepare_instances(
        self,
        kind: str,
        schema: Dict[str, Any],
        instances: list[Dict[str, Any]],
        *,
        dummy_envelope: Dict[str, Any] | None = None,
    ) -> list[Dict[str, Any]]:
        validated_records: list[Dict[str, Any]] = []
        for record in instances:
            validated_records.append(
                self._call_prepare_instance(
                    kind, schema, record, dummy_envelope
                )
            )
        return validated_records

    # --------- A6 ---------
    @staticmethod
    def deliver(
        kind: str,
        schema: Dict[str, Any],
        instance: Dict[str, Any],
        *,
        dummy_envelope: Dict[str, Any] | None = None,
    ) -> DeliveryResult:
        effective_schema, _ = SchemaWorkflow._resolve_effective_schema(
            kind, schema, dummy_envelope
        )
        normalized_instance = SchemaWorkflow._strip_dummy_envelope_instance(
            kind, instance, dummy_envelope
        )
        if kind == "json":
            payload = json.dumps(
                normalized_instance, indent=2, ensure_ascii=False
            ).encode("utf-8")
            return DeliveryResult(
                payload=payload, mimetype="application/json", filename="export.json"
            )

        try:
            prepared = prepare_named_types_for_parsing(effective_schema)
            parsed = parse_schema(prepared)
            buffer = BytesIO()
            avro_writer(buffer, parsed, [normalized_instance])
            payload = buffer.getvalue()
            return DeliveryResult(
                payload=payload, mimetype="application/avro", filename="export.avro"
            )
        except Exception as exc:
            payload, header = build_debug_zip_bytes(
                kind,
                effective_schema,
                instance,
                f"Writer error: {type(exc).__name__}: {exc}",
            )
            headers = {"X-Validation-Error": header}
            raise DeliveryError(
                "Failed to deliver Avro payload", headers=headers
            ) from exc

    def deliver_many(
        self,
        kind: str,
        schema: Dict[str, Any],
        instances: list[Dict[str, Any]],
        *,
        dummy_envelope: Dict[str, Any] | None = None,
    ) -> DeliveryResult:
        if not instances:
            return self._call_deliver(
                kind, schema, {}, dummy_envelope=dummy_envelope
            )

        if len(instances) == 1:
            return self._call_deliver(
                kind, schema, instances[0], dummy_envelope=dummy_envelope
            )

        effective_schema, _ = SchemaWorkflow._resolve_effective_schema(
            kind, schema, dummy_envelope
        )
        normalized_instances = [
            SchemaWorkflow._strip_dummy_envelope_instance(
                kind, record, dummy_envelope
            )
            for record in instances
        ]

        if kind == "json":
            payload_bytes = json.dumps(
                {"schema": effective_schema, "records": normalized_instances},
                indent=2,
                ensure_ascii=False,
            ).encode("utf-8")
            return DeliveryResult(
                payload=payload_bytes,
                mimetype="application/json",
                filename="export.json",
            )

        try:
            prepared = prepare_named_types_for_parsing(effective_schema)
            parsed = parse_schema(prepared)
            buffer = BytesIO()
            avro_writer(buffer, parsed, normalized_instances)
            payload = buffer.getvalue()
            return DeliveryResult(
                payload=payload, mimetype="application/avro", filename="export.avro"
            )
        except Exception as exc:
            payload, header = build_debug_zip_bytes(
                kind,
                effective_schema,
                {"instances": normalized_instances},
                f"Writer error: {type(exc).__name__}: {exc}",
            )
            headers = {"X-Validation-Error": header}
            raise DeliveryError(
                "Failed to deliver Avro payload", headers=headers
            ) from exc

    @staticmethod
    def _is_avro_object_container(data: bytes) -> bool:
        return len(data) >= 4 and data[:4] == b"Obj\x01"

    @staticmethod
    def _extract_avro_container_preview(data: bytes) -> AvroContainerPreview:
        try:
            reader = avro_reader(BytesIO(data))
        except Exception as exc:  # pragma: no cover - defensive
            raise FetchError(f"Failed to read Avro object container: {exc}") from exc

        try:
            if hasattr(reader, "writer_schema"):
                schema = getattr(reader, "writer_schema")
            else:  # pragma: no cover - compatibility fallback
                schema = getattr(reader, "schema", None)
            if not isinstance(schema, dict):
                raise FetchError(
                    "Avro container did not include a valid schema header."
                )
            try:
                first_record = next(reader)
            except StopIteration:
                first_record = None
        finally:
            close = getattr(reader, "close", None)
            if callable(close):
                close()

        normalized_record = first_record
        if first_record is not None and isinstance(schema, dict):
            preview_ready = deepcopy(first_record)
            named_schemas_map: Dict[str, Any] | None = None
            collected_named: Dict[str, Any] = {}
            raw_named = getattr(reader, "_named_schemas", None)
            if isinstance(raw_named, dict) and raw_named:
                for key, value in raw_named.items():
                    if key in {"writer", "reader"} and isinstance(value, dict):
                        inner_map = value
                    elif isinstance(key, str) and isinstance(value, dict):
                        inner_map = {key: value}
                    else:
                        continue
                    for inner_name, inner_schema in inner_map.items():
                        if (
                            isinstance(inner_name, str)
                            and isinstance(inner_schema, dict)
                            and inner_name not in collected_named
                        ):
                            collected_named[inner_name] = inner_schema

            try:
                prepared = prepare_named_types_for_parsing(schema)
                parsed = parse_schema(prepared)
            except Exception:
                pass
            else:
                candidates = (
                    parsed.get("__named_schemas") if isinstance(parsed, dict) else None
                )
                if isinstance(candidates, dict):
                    for name, definition in candidates.items():
                        if (
                            isinstance(name, str)
                            and isinstance(definition, dict)
                            and name not in collected_named
                        ):
                            collected_named[name] = definition

            if collected_named:
                named_schemas_map = collected_named

            try:
                preview_ready = _normalize_avro_preview_types(
                    schema, preview_ready, named_schemas_map
                )
            except Exception:
                # Consider logging the exception to aid in debugging, e.g.:
                # import logging
                # logging.warning("Failed to normalize Avro preview", exc_info=True)
                preview_ready = deepcopy(first_record)

            normalized_record = preview_ready
            try:
                flattened_schema = flatten_refs_or_fail(OrderedDict(schema), "avro")
            except ValueError:
                flattened_schema = None
            if flattened_schema is not None and isinstance(preview_ready, dict):
                try:
                    coerced = coerce_instance_by_fields(
                        "avro", flattened_schema, preview_ready
                    )
                    normalized_record = _normalize_avro_nulls(flattened_schema, coerced)
                except Exception:
                    normalized_record = preview_ready

        return AvroContainerPreview(schema=schema, first_record=normalized_record)

    @staticmethod
    def _require_text(fetch_result: SchemaFetchResult) -> str:
        if fetch_result.text is None:
            raise FetchError(
                "Schema source resolved to an Avro object container rather than schema text."
            )
        return fetch_result.text

    def export(
        self,
        kind: str,
        schema: Dict[str, Any],
        instance: Dict[str, Any],
        *,
        dummy_envelope: Dict[str, Any] | None = None,
        instances: list[Dict[str, Any]] | None = None,
        bulk_count: int | None = None,
    ) -> WorkflowExportResult:
        del bulk_count  # Bulk count is currently informational only.
        candidate_instances: list[Dict[str, Any]] = []
        if isinstance(instances, list) and instances:
            candidate_instances.extend(instances)
        else:
            candidate_instances.append(instance)

        validated_instances: list[Dict[str, Any]] = []
        try:
            validated_instances = self.prepare_instances(
                kind, schema, candidate_instances, dummy_envelope=dummy_envelope
            )
            delivery = self.deliver_many(
                kind,
                schema,
                validated_instances,
                dummy_envelope=dummy_envelope,
            )
        except FieldValidationError:
            raise
        except DeliveryError as exc:
            effective_schema = self._resolve_effective_schema(
                kind, schema, dummy_envelope
            )[0]
            debug_payload = (
                validated_instances[0]
                if len(validated_instances) == 1
                else {"instances": validated_instances or candidate_instances}
            )
            delivery = self._build_debug_delivery(
                kind,
                effective_schema,
                debug_payload,
                self._format_delivery_error(exc),
                exc.headers,
            )
        except Exception as exc:
            effective_schema = self._resolve_effective_schema(
                kind, schema, dummy_envelope
            )[0]
            debug_payload = (
                validated_instances[0]
                if len(validated_instances) == 1
                else {"instances": validated_instances or candidate_instances}
            )
            delivery = self._build_debug_delivery(
                kind,
                effective_schema,
                debug_payload,
                self._format_unexpected_error(exc),
            )
        first_validated = (
            validated_instances[0]
            if validated_instances
            else candidate_instances[0] if candidate_instances else {}
        )
        return WorkflowExportResult(
            validated_instance=first_validated,
            delivery=delivery,
            validated_instances=validated_instances,
        )

    @staticmethod
    def _resolve_effective_schema(
        kind: str,
        schema: Dict[str, Any],
        dummy_envelope: Dict[str, Any] | None,
    ) -> tuple[Dict[str, Any], Dict[str, Any] | None]:
        if not dummy_envelope or not dummy_envelope.get("active"):
            return schema, None

        protocol_hint = dummy_envelope.get("protocol") if dummy_envelope else None
        effective, metadata, _ = SchemaWorkflow._ensure_schema_envelope(
            protocol_hint or kind, schema
        )
        if metadata is None:
            return schema, None
        return effective, metadata

    @staticmethod
    def _strip_dummy_envelope_instance(
        kind: str,
        instance: Dict[str, Any],
        dummy_envelope: Dict[str, Any] | None,
    ) -> Dict[str, Any]:
        if not dummy_envelope or not dummy_envelope.get("active"):
            return instance

        sentinel = dummy_envelope.get("sentinel_field")
        if sentinel and isinstance(instance, dict):
            inner = instance.get(sentinel)
            if isinstance(inner, dict) and len(instance) == 1:
                return inner

        return instance

    def _call_prepare_instance(
        self,
        kind: str,
        schema: Dict[str, Any],
        instance: Dict[str, Any],
        dummy_envelope: Dict[str, Any] | None,
    ) -> Dict[str, Any]:
        prepare_callable = getattr(self, "prepare_instance")
        accepts_dummy = True
        try:
            signature = inspect.signature(prepare_callable)
        except (TypeError, ValueError):
            signature = None
        if signature is not None:
            accepts_dummy = any(
                param.kind == inspect.Parameter.VAR_KEYWORD or name == "dummy_envelope"
                for name, param in signature.parameters.items()
            )
        if accepts_dummy:
            return prepare_callable(
                kind, schema, instance, dummy_envelope=dummy_envelope
            )
        return prepare_callable(kind, schema, instance)

    def _call_deliver(
        self,
        kind: str,
        schema: Dict[str, Any],
        instance: Dict[str, Any],
        dummy_envelope: Dict[str, Any] | None,
    ) -> DeliveryResult:
        deliver_callable = getattr(self, "deliver")
        accepts_dummy = True
        try:
            signature = inspect.signature(deliver_callable)
        except (TypeError, ValueError):
            signature = None
        if signature is not None:
            accepts_dummy = any(
                param.kind == inspect.Parameter.VAR_KEYWORD or name == "dummy_envelope"
                for name, param in signature.parameters.items()
            )
        if accepts_dummy:
            return deliver_callable(
                kind, schema, instance, dummy_envelope=dummy_envelope
            )
        return deliver_callable(kind, schema, instance)

    @staticmethod
    def _ensure_schema_envelope(
        kind: str, flattened_schema: Dict[str, Any]
    ) -> tuple[Dict[str, Any], Dict[str, Any] | None, Dict[str, Any] | None]:
        protocol = kind
        try:
            detected = detect_schema_kind_or_fail(flattened_schema)
        except ValueError:
            detected = None

        if detected in {"json", "avro"}:
            protocol = detected

        if protocol == "json":
            return SchemaWorkflow._ensure_json_envelope(flattened_schema)
        if protocol == "avro":
            return SchemaWorkflow._ensure_avro_envelope(flattened_schema)
        return flattened_schema, None, None

    @staticmethod
    def _ensure_json_envelope(
        flattened_schema: Dict[str, Any],
    ) -> tuple[Dict[str, Any], Dict[str, Any] | None, Dict[str, Any] | None]:
        if not isinstance(flattened_schema, dict):
            return flattened_schema, None, None

        has_type = isinstance(flattened_schema.get("type"), str)
        properties = flattened_schema.get("properties")
        if has_type or not isinstance(properties, dict):
            candidates = SchemaWorkflow._extract_json_property_candidates(
                flattened_schema
            )
            if not candidates:
                return flattened_schema, None, None

            display_schema = deepcopy(flattened_schema)
            original = deepcopy(flattened_schema)
            effective_schema = OrderedDict()
            effective_schema["type"] = "object"
            for key, value in flattened_schema.items():
                if key in JSON_KEYWORDS or key in JSON_METADATA_ONLY_KEYS:
                    effective_schema[key] = deepcopy(value)
            effective_schema["properties"] = OrderedDict(
                (name, deepcopy(value)) for name, value in candidates
            )
            field_names = [name for name, _ in candidates]
            metadata = {
                "active": True,
                "protocol": "json",
                "wrapper": "object",
                "original_schema": original,
                "field_names": field_names,
            }
            return effective_schema, metadata, display_schema

        display_schema = deepcopy(flattened_schema)
        original = deepcopy(flattened_schema)
        effective_schema = deepcopy(flattened_schema)
        effective_schema["type"] = "object"
        field_names: list[str] = []
        if isinstance(flattened_schema.get("properties"), dict):
            field_names = [
                name
                for name in flattened_schema["properties"].keys()
                if isinstance(name, str)
            ]
        metadata = {
            "active": True,
            "protocol": "json",
            "wrapper": "object",
            "original_schema": original,
            "field_names": field_names,
        }
        return effective_schema, metadata, display_schema

    @staticmethod
    def _extract_json_property_candidates(
        flattened_schema: Dict[str, Any],
    ) -> list[tuple[str, Any]]:
        if not isinstance(flattened_schema, dict):
            return []

        candidates: list[tuple[str, Any]] = []
        for key, value in flattened_schema.items():
            if key in JSON_KEYWORDS or key in JSON_METADATA_ONLY_KEYS:
                continue
            if key == "type":
                return []
            if not isinstance(value, (dict, OrderedDict)):
                return []
            candidates.append((key, value))
        return candidates

    @staticmethod
    def _ensure_avro_envelope(
        flattened_schema: Dict[str, Any],
    ) -> tuple[Dict[str, Any], Dict[str, Any] | None, Dict[str, Any] | None]:
        dummy_name = "StreamWeaverRecord"
        if isinstance(flattened_schema, list):
            if flattened_schema and all(
                isinstance(item, dict)
                and "name" in item
                and "type" in item
                and not (
                    isinstance(item.get("type"), str)
                    and item["type"] in {"record", "enum", "fixed"}
                    and any(
                        key in item
                        for key in (
                            "fields",
                            "symbols",
                            "size",
                        )
                    )
                )
                for item in flattened_schema
            ):
                wrapped = OrderedDict(
                    [
                        ("type", "record"),
                        ("name", dummy_name),
                        ("fields", deepcopy(flattened_schema)),
                    ]
                )
                display_schema = deepcopy(flattened_schema)
                metadata = {
                    "active": True,
                    "protocol": "avro",
                    "record_name": dummy_name,
                    "wrapper": "record",
                    "original_schema": deepcopy(flattened_schema),
                    "field_names": [
                        item.get("name")
                        for item in flattened_schema
                        if isinstance(item, dict) and isinstance(item.get("name"), str)
                    ],
                }
                return wrapped, metadata, display_schema
            return flattened_schema, None, None

        if not isinstance(flattened_schema, dict):
            return flattened_schema, None, None

        name = flattened_schema.get("name")
        type_value = flattened_schema.get("type")
        has_fields = isinstance(flattened_schema.get("fields"), list)

        if (
            isinstance(name, str)
            and not has_fields
            and type_value is not None
            and not (
                isinstance(type_value, str)
                and type_value in {"record", "enum", "fixed"}
                and any(
                    key in flattened_schema
                    for key in (
                        "fields",
                        "symbols",
                        "size",
                    )
                )
            )
        ):
            wrapped = OrderedDict(
                [
                    ("type", "record"),
                    ("name", dummy_name),
                    ("fields", [deepcopy(flattened_schema)]),
                ]
            )
            metadata = {
                "active": True,
                "protocol": "avro",
                "record_name": dummy_name,
            }
            display_schema = [deepcopy(flattened_schema)]
            return wrapped, metadata, display_schema

        if isinstance(flattened_schema.get("type"), str):
            return flattened_schema, None, None

        fields = flattened_schema.get("fields")
        if not isinstance(fields, list):
            return flattened_schema, None, None

        wrapped = OrderedDict([("type", "record")])
        wrapped["name"] = dummy_name
        for key, value in flattened_schema.items():
            if key in {"type", "fields", "name"}:
                continue
            wrapped[key] = deepcopy(value)
        wrapped["fields"] = deepcopy(fields)
        display_schema = deepcopy(flattened_schema)
        metadata = {
            "active": True,
            "protocol": "avro",
            "record_name": dummy_name,
            "wrapper": "record",
            "original_schema": deepcopy(flattened_schema),
            "field_names": [
                field.get("name")
                for field in fields
                if isinstance(field, dict) and isinstance(field.get("name"), str)
            ],
        }
        return wrapped, metadata, display_schema

    @staticmethod
    def _build_debug_delivery(
        kind: str,
        schema: Dict[str, Any],
        instance: Dict[str, Any],
        error_text: str,
        extra_headers: Dict[str, str] | None = None,
    ) -> DeliveryResult:
        payload, header = build_debug_zip_bytes(kind, schema, instance, error_text)
        headers = dict(extra_headers or {})
        headers.setdefault("X-Validation-Error", header)
        return DeliveryResult(
            payload=payload,
            mimetype="application/zip",
            filename="export_debug.zip",
            headers=headers,
        )

    @staticmethod
    def _error_headline(exc: BaseException) -> str:
        message = str(exc).strip()
        if message:
            return f"{type(exc).__name__}: {message}"
        return type(exc).__name__

    def _format_unexpected_error(self, exc: BaseException) -> str:
        headline = self._error_headline(exc)
        stack = "".join(
            traceback.format_exception(type(exc), exc, exc.__traceback__)
        ).strip()
        if stack:
            return f"{headline}\n\n{stack}"
        return headline

    def _format_delivery_error(self, exc: DeliveryError) -> str:
        headline = self._error_headline(exc)
        cause = exc.__cause__
        if cause is None:
            return headline
        cause_text = self._format_unexpected_error(cause)
        return f"{headline}\n\nCaused by:\n{cause_text}"
