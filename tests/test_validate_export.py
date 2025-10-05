import pathlib
import sys

import pytest


ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


from server.validate_export import validate_and_render_export
from stream_weaver.core.coercion import coerce_instance_by_fields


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
                        {"name": "content", "type": ["null", "string"], "default": None},
                    ],
                },
            },
            {
                "name": "secondary_text",
                "type": {
                    "type": "record",
                    "name": "text",
                    "fields": [
                        {"name": "content", "type": ["null", "string"], "default": None},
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

    assert (
        "outside the valid range for Avro 'int' (-2147483648 to 2147483647)"
        in str(excinfo.value)
    )
