"""Utilities shared by app blueprints."""

from __future__ import annotations

import base64
import json
import math
from io import BytesIO
from typing import Any, Dict, Iterable, Mapping, Tuple

from fastavro import reader as avro_reader
from fastavro import writer as avro_writer
from fastavro.schema import parse_schema
from flask import Response, current_app, send_file

from stream_weaver.core import DeliveryResult

APP_PROPERTIES_SCHEMA: Dict[str, Any] = {
    "type": "record",
    "name": "AppProperties",
    "namespace": "stream_weaver.kafka",
    "fields": [
        {
            "name": "entries",
            "type": {
                "type": "map",
                "values": ["null", "string"],
            },
            "default": {},
        }
    ],
}

PARSED_APP_PROPERTIES_SCHEMA = parse_schema(APP_PROPERTIES_SCHEMA)


def _stringify_app_property_value(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, (int, float)):
        if isinstance(value, float) and not math.isfinite(value):
            return None
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, bool):
        return "true" if value else "false"
    try:
        return json.dumps(value, ensure_ascii=False)
    except (TypeError, ValueError):
        return str(value)


def _deserialise_app_property_value(value: Any) -> Any:
    if value in (None, ""):
        return value
    if isinstance(value, (int, float, bool)):
        return value
    if isinstance(value, str):
        trimmed = value.strip()
        if not trimmed:
            return ""
        try:
            return json.loads(trimmed)
        except json.JSONDecodeError:
            return value
    if isinstance(value, Mapping):
        return {
            str(key): _deserialise_app_property_value(item)
            for key, item in value.items()
        }
    if isinstance(value, Iterable) and not isinstance(value, (bytes, bytearray)):
        return [_deserialise_app_property_value(item) for item in value]
    return value


def encode_app_properties_to_avro(
    properties: Mapping[str, Any],
) -> Tuple[bytes, Dict[str, Any]]:
    serialisable: Dict[str, Any] = {}
    for key, raw in properties.items():
        if key is None:
            continue
        key_text = str(key).strip()
        if not key_text:
            continue
        serialisable[key_text] = _stringify_app_property_value(raw)

    buffer = BytesIO()
    avro_writer(buffer, PARSED_APP_PROPERTIES_SCHEMA, [{"entries": serialisable}])
    return buffer.getvalue(), serialisable


def decode_app_properties_avro(data: bytes) -> Dict[str, Any]:
    buffer = BytesIO(data)
    try:
        reader = avro_reader(buffer)
    except Exception as exc:  # pragma: no cover - defensive against malformed files
        raise ValueError(
            "App-properties file is not a valid Avro object container."
        ) from exc

    try:
        record = next(reader)
    except StopIteration as exc:
        raise ValueError(
            "App-properties Avro file did not contain any records."
        ) from exc

    if (
        isinstance(record, Mapping)
        and "entries" in record
        and isinstance(record["entries"], Mapping)
    ):
        source = record["entries"]
    elif isinstance(record, Mapping):
        source = record
    else:
        raise ValueError(
            "App-properties Avro record must be a map or record with an 'entries' map."
        )

    result: Dict[str, Any] = {}
    for key, value in source.items():
        key_text = str(key).strip()
        if not key_text:
            continue
        result[key_text] = _deserialise_app_property_value(value)

    return result


def convert_app_properties_payload(
    *,
    json_source: Mapping[str, Any] | None = None,
    avro_bytes: bytes | None = None,
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """Return JSON and Avro representations of the provided properties."""

    if avro_bytes is None and json_source is None:
        raise ValueError("Provide JSON data or Avro bytes to convert app-properties.")

    json_payload: Dict[str, Any]
    avro_payload: Dict[str, Any]

    if avro_bytes is not None:
        json_payload = decode_app_properties_avro(avro_bytes)
    elif json_source is not None:
        json_payload = dict(json_source)
    else:  # pragma: no cover - guard against future refactors
        json_payload = {}

    avro_blob, avro_entries = encode_app_properties_to_avro(json_payload)
    avro_payload = {
        "schema": APP_PROPERTIES_SCHEMA,
        "binary": base64.b64encode(avro_blob).decode("ascii"),
        "entries": avro_entries,
    }

    return json_payload, avro_payload


def send_delivery(delivery: DeliveryResult) -> Response:
    if delivery.inline or not delivery.filename:
        response = current_app.response_class(
            delivery.payload, mimetype=delivery.mimetype
        )
    else:
        buffer = BytesIO(delivery.payload)
        response = send_file(
            buffer,
            mimetype=delivery.mimetype,
            as_attachment=True,
            download_name=delivery.filename,
        )
    for header, value in delivery.headers.items():
        response.headers[header] = value
    return response
