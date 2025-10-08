from stream_weaver.core.coercion import coerce_instance_by_fields
from server.validate_export import validate_and_render_export
import pathlib
import sys
from datetime import date, datetime, time, timezone

import pytest


ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def test_avro_null_field_allows_nullish_string():
    schema = {
        "type": "record",
        "name": "NullRecord",
        "fields": [
            {"name": "null_field", "type": "null"},
        ],
    }

    instance = {"null_field": "<null_711930>"}
    cleaned = validate_and_render_export("avro", schema, dict(instance))

    assert cleaned["null_field"] is None


def test_avro_null_field_inserts_default_when_missing():
    schema = {
        "type": "record",
        "name": "NullDefaultRecord",
        "fields": [
            {"name": "nothing", "type": "null", "default": None},
        ],
    }

    cleaned = validate_and_render_export("avro", schema, {})

    assert "nothing" in cleaned
    assert cleaned["nothing"] is None


def test_avro_union_null_branch_accepts_nullish_literal():
    schema = {
        "type": "record",
        "name": "UnionRecord",
        "fields": [
            {"name": "maybe", "type": ["null", "string"]},
        ],
    }

    instance = {"maybe": "NULL"}
    cleaned = validate_and_render_export("avro", schema, dict(instance))

    assert cleaned["maybe"] is None


def test_avro_bytes_field_coercion_yields_binary_data():
    schema = {
        "type": "record",
        "name": "BinaryRecord",
        "fields": [
            {"name": "payload", "type": "bytes"},
        ],
    }

    raw_instance = {"payload": "QUJD"}
    coerced = coerce_instance_by_fields("avro", schema, dict(raw_instance))

    assert coerced["payload"] == b"ABC"

    cleaned = validate_and_render_export("avro", schema, dict(coerced))
    assert cleaned["payload"] == b"ABC"


def test_avro_bytes_field_accepts_integer_sequences():
    schema = {
        "type": "record",
        "name": "BinarySequenceRecord",
        "fields": [
            {"name": "payload", "type": "bytes"},
        ],
    }

    raw_instance = {"payload": [0, 255, 1, 2]}
    coerced = coerce_instance_by_fields("avro", schema, dict(raw_instance))

    assert coerced["payload"] == bytes([0, 255, 1, 2])

    cleaned = validate_and_render_export("avro", schema, dict(coerced))
    assert cleaned["payload"] == bytes([0, 255, 1, 2])


def test_avro_bytes_logical_duration_round_trip():
    schema = {
        "type": "record",
        "name": "DurationRecord",
        "fields": [
            {
                "name": "duration",
                "type": {
                    "type": "bytes",
                    "logicalType": "duration",
                },
            },
        ],
    }

    raw_instance = {"duration": "00 00 00 00 00 00 00 00 00 00 00 00"}
    coerced = coerce_instance_by_fields("avro", schema, dict(raw_instance))

    assert coerced["duration"] == b"\x00" * 12

    cleaned = validate_and_render_export("avro", schema, dict(coerced))
    assert cleaned["duration"] == b"\x00" * 12


def test_avro_named_type_deduplication_before_validation():
    schema = {
        "type": "record",
        "name": "message",
        "namespace": "party_lifecycle_management",
        "fields": [
            {
                "name": "primary_text",
                "type": {
                    "type": "record",
                    "name": "text",
                    "fields": [
                        {
                            "name": "content",
                            "type": ["null", "string"],
                            "default": None,
                        },
                    ],
                },
            },
            {
                "name": "secondary_text",
                "type": {
                    "type": "record",
                    "name": "text",
                    "fields": [
                        {
                            "name": "content",
                            "type": ["null", "string"],
                            "default": None,
                        },
                    ],
                },
            },
        ],
    }

    instance = {
        "primary_text": {"content": "hello"},
        "secondary_text": {"content": "<null_0>"},
    }

    cleaned = validate_and_render_export("avro", schema, dict(instance))

    assert cleaned["primary_text"]["content"] == "hello"
    assert cleaned["secondary_text"]["content"] is None


def test_avro_union_default_wrapped_by_field_name_is_scrubbed():
    schema = {
        "type": "record",
        "name": "UnionRecord",
        "fields": [
            {
                "name": "union_example",
                "type": ["null", "string", "double"],
                "default": {"union_example": 123.456},
            },
        ],
    }

    instance = {"union_example": None}

    cleaned = validate_and_render_export("avro", schema, dict(instance))

    assert cleaned["union_example"] is None


def test_avro_int_range_error_is_human_readable():
    schema = {
        "type": "record",
        "name": "SampleRecord",
        "namespace": "com.mycorp.mynamespace",
        "fields": [
            {"name": "my_field1", "type": "int"},
        ],
    }

    with pytest.raises(ValueError) as excinfo:
        validate_and_render_export("avro", schema, {"my_field1": 3_123_123_123})

    assert "outside the valid range for Avro 'int' (-2147483648 to 2147483647)" in str(
        excinfo.value
    )


def test_avro_temporal_logical_types_coerce_native_values():
    schema = {
        "type": "record",
        "name": "TemporalRecord",
        "fields": [
            {"name": "birth_date", "type": {"type": "int", "logicalType": "date"}},
            {
                "name": "login_time_ms",
                "type": {"type": "int", "logicalType": "time-millis"},
            },
            {
                "name": "login_time_us",
                "type": {"type": "long", "logicalType": "time-micros"},
            },
            {
                "name": "created_at_ms",
                "type": {"type": "long", "logicalType": "timestamp-millis"},
            },
            {
                "name": "created_at_us",
                "type": {"type": "long", "logicalType": "timestamp-micros"},
            },
            {
                "name": "created_at_ns",
                "type": {"type": "long", "logicalType": "timestamp-nanos"},
            },
            {
                "name": "local_created_ms",
                "type": {"type": "long", "logicalType": "local-timestamp-millis"},
            },
            {
                "name": "local_created_us",
                "type": {"type": "long", "logicalType": "local-timestamp-micros"},
            },
            {
                "name": "local_created_ns",
                "type": {"type": "long", "logicalType": "local-timestamp-nanos"},
            },
        ],
    }

    aware_dt = datetime(2025, 10, 1, 12, 30, 45, 468000, tzinfo=timezone.utc)
    naive_dt = datetime(2025, 10, 1, 12, 30, 45, 468000)
    clock = time(12, 30, 45, 468000)
    expected_birth_date = (aware_dt.date() - date(1970, 1, 1)).days

    delta_utc = aware_dt - datetime(1970, 1, 1, tzinfo=timezone.utc)
    utc_seconds = delta_utc.days * 86400 + delta_utc.seconds
    expected_created_ms = utc_seconds * 1_000 + delta_utc.microseconds // 1_000
    expected_created_us = utc_seconds * 1_000_000 + delta_utc.microseconds
    expected_created_ns = utc_seconds * 1_000_000_000 + delta_utc.microseconds * 1_000

    delta_local = naive_dt - datetime(1970, 1, 1)
    local_seconds = delta_local.days * 86400 + delta_local.seconds
    expected_local_ms = local_seconds * 1_000 + delta_local.microseconds // 1_000
    expected_local_us = local_seconds * 1_000_000 + delta_local.microseconds
    expected_local_ns = local_seconds * 1_000_000_000 + delta_local.microseconds * 1_000

    total_seconds = clock.hour * 3600 + clock.minute * 60 + clock.second
    expected_time_ms = total_seconds * 1_000 + clock.microsecond // 1_000
    expected_time_us = total_seconds * 1_000_000 + clock.microsecond

    raw_instance = {
        "birth_date": aware_dt.date(),
        "login_time_ms": clock,
        "login_time_us": clock,
        "created_at_ms": aware_dt,
        "created_at_us": aware_dt,
        "created_at_ns": aware_dt,
        "local_created_ms": naive_dt,
        "local_created_us": naive_dt,
        "local_created_ns": naive_dt,
    }

    coerced = coerce_instance_by_fields("avro", schema, dict(raw_instance))

    assert coerced["birth_date"] == expected_birth_date
    assert coerced["login_time_ms"] == expected_time_ms
    assert coerced["login_time_us"] == expected_time_us
    assert coerced["created_at_ms"] == expected_created_ms
    assert coerced["created_at_us"] == expected_created_us
    assert coerced["created_at_ns"] == expected_created_ns
    assert coerced["local_created_ms"] == expected_local_ms
    assert coerced["local_created_us"] == expected_local_us
    assert coerced["local_created_ns"] == expected_local_ns

    cleaned = validate_and_render_export("avro", schema, dict(coerced))
    assert cleaned == coerced
