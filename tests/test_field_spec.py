from pathlib import Path
from server.field_spec import build_json_field_specs
from server.schema_ref import flatten_refs_or_fail
from server.field_spec import build_avro_field_specs
from collections import OrderedDict
import json
import pathlib
import sys

PROJECT_ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


def _spec_by_name(specs):
    return {spec["name"]: spec for spec in specs}


def test_avro_field_specs_include_logical_type_and_size_facets():
    schema = OrderedDict(
        {
            "type": "record",
            "name": "FacetRecord",
            "fields": [
                OrderedDict(
                    {
                        "name": "event_ts",
                        "type": OrderedDict(
                            {
                                "type": "long",
                                "logicalType": "timestamp-millis",
                                "min": 0,
                            }
                        ),
                    }
                ),
                OrderedDict(
                    {
                        "name": "id_fixed",
                        "type": OrderedDict(
                            {
                                "type": "fixed",
                                "name": "IdFixed",
                                "size": 8,
                            }
                        ),
                    }
                ),
                OrderedDict(
                    {
                        "name": "code",
                        "type": OrderedDict(
                            {
                                "type": "string",
                                "minLength": 3,
                                "maxLength": 6,
                            }
                        ),
                    }
                ),
                OrderedDict(
                    {
                        "name": "optional_fixed",
                        "type": [
                            "null",
                            OrderedDict(
                                {
                                    "type": "fixed",
                                    "name": "OptFixed",
                                    "size": 4,
                                    "min": 0,
                                    "max": 9999,
                                }
                            ),
                        ],
                    }
                ),
            ],
        }
    )

    specs = build_avro_field_specs(schema)
    by_name = _spec_by_name(specs)

    ts_spec = by_name["event_ts"]
    assert ts_spec["logicalType"] == "timestamp-millis"
    assert ts_spec["min"] == 0

    fixed_spec = by_name["id_fixed"]
    assert fixed_spec["type"] == "fixed"
    assert fixed_spec["size"] == 8

    code_spec = by_name["code"]
    assert code_spec["minLength"] == 3
    assert code_spec["maxLength"] == 6

    optional_fixed_spec = by_name["optional_fixed"]
    assert optional_fixed_spec["nullable"] is True
    assert optional_fixed_spec["size"] == 4
    assert optional_fixed_spec["min"] == 0
    assert optional_fixed_spec["max"] == 9999


def test_avro_field_specs_include_numeric_bounds_for_integers():
    schema = OrderedDict(
        {
            "type": "record",
            "name": "BoundsRecord",
            "fields": [
                OrderedDict({"name": "int_id", "type": "int"}),
                OrderedDict({"name": "long_id", "type": "long"}),
                OrderedDict(
                    {
                        "name": "narrow_int",
                        "type": OrderedDict({"type": "int", "min": -5, "max": 5}),
                    }
                ),
            ],
        }
    )

    specs = build_avro_field_specs(schema)
    by_name = _spec_by_name(specs)

    int_spec = by_name["int_id"]
    assert int_spec["avroType"] == "int"
    assert int_spec["min"] == -(2**31)
    assert int_spec["max"] == (2**31) - 1
    assert int_spec["avroMin"] == str(-(2**31))
    assert int_spec["avroMax"] == str((2**31) - 1)

    long_spec = by_name["long_id"]
    assert long_spec["avroType"] == "long"
    assert long_spec["avroMin"] == str(-(2**63))
    assert long_spec["avroMax"] == str((2**63) - 1)
    assert "min" not in long_spec
    assert "max" not in long_spec

    narrow_spec = by_name["narrow_int"]
    assert narrow_spec["min"] == -5
    assert narrow_spec["max"] == 5
    assert narrow_spec["avroType"] == "int"
    assert narrow_spec["avroMin"] == str(-(2**31))
    assert narrow_spec["avroMax"] == str((2**31) - 1)


def test_avro_field_specs_mark_nested_records_as_placeholders():
    schema = OrderedDict(
        {
            "type": "record",
            "name": "Wrapper",
            "fields": [
                OrderedDict(
                    {
                        "name": "profile",
                        "type": OrderedDict(
                            {
                                "type": "record",
                                "name": "Profile",
                                "fields": [
                                    OrderedDict(
                                        {
                                            "name": "description",
                                            "type": "string",
                                        }
                                    ),
                                    OrderedDict(
                                        {
                                            "name": "created_at",
                                            "type": "long",
                                        }
                                    ),
                                ],
                            }
                        ),
                    }
                ),
            ],
        }
    )

    specs = build_avro_field_specs(schema)
    by_name = _spec_by_name(specs)

    profile_spec = by_name["profile"]
    assert profile_spec["type"] == "object"
    assert profile_spec.get("avroRecordPlaceholder") is True

    description_spec = by_name["profile.description"]
    assert description_spec["type"] == "string"


def test_avro_union_with_null_default_prefers_non_null_branch():
    schema = OrderedDict(
        {
            "type": "record",
            "name": "UnionDefaults",
            "fields": [
                OrderedDict(
                    {
                        "name": "maybe_string",
                        "type": ["null", "string"],
                        "default": None,
                    }
                ),
            ],
        }
    )

    specs = build_avro_field_specs(schema)
    maybe_spec = _spec_by_name(specs)["maybe_string"]

    assert maybe_spec["type"] == "string"
    assert maybe_spec["nullable"] is True
    assert "default" not in maybe_spec


def test_avro_union_with_primary_default_preserves_value():
    schema = OrderedDict(
        {
            "type": "record",
            "name": "UnionDefaults",
            "fields": [
                OrderedDict(
                    {
                        "name": "status",
                        "type": ["string", "null"],
                        "default": "pending",
                    }
                ),
            ],
        }
    )

    specs = build_avro_field_specs(schema)
    status_spec = _spec_by_name(specs)["status"]

    assert status_spec["type"] == "string"
    assert status_spec["nullable"] is True
    assert status_spec["default"] == "pending"


def test_decimal_byte_defaults_preserve_original_bytes():
    schema = OrderedDict(
        {
            "type": "record",
            "name": "DecimalDefaults",
            "fields": [
                OrderedDict(
                    {
                        "name": "price_decimal_bytes",
                        "type": OrderedDict(
                            {
                                "type": "bytes",
                                "logicalType": "decimal",
                                "precision": 12,
                                "scale": 4,
                            }
                        ),
                        "default": b"\x02\xdd\xde\xfaL",
                    }
                ),
                OrderedDict(
                    {
                        "name": "balance_fixed",
                        "type": OrderedDict(
                            {
                                "type": "fixed",
                                "name": "Balance",
                                "size": 4,
                                "logicalType": "decimal",
                                "precision": 9,
                                "scale": 2,
                            }
                        ),
                        "default": b"\x00\x00\x04\xd2",
                    }
                ),
            ],
        }
    )

    specs = build_avro_field_specs(schema)
    by_name = _spec_by_name(specs)

    price_spec = by_name["price_decimal_bytes"]
    assert price_spec["default"] == "02 DD DE FA 4C"

    balance_spec = by_name["balance_fixed"]
    assert balance_spec["default"] == "00 00 04 D2"


def test_wrapped_single_avro_field_produces_specs() -> None:
    schema = OrderedDict(
        {
            "type": "record",
            "name": "StreamWeaverRecord",
            "fields": [
                OrderedDict(
                    {
                        "name": "price_decimal_bytes",
                        "type": OrderedDict(
                            {
                                "type": "bytes",
                                "logicalType": "decimal",
                                "precision": 38,
                                "scale": 4,
                            }
                        ),
                        "doc": "Decimal stored in bytes (big-endian two's complement).",
                        "default": "\u0002\u00dd\u00de\u00fa\u004c",
                    }
                )
            ],
        }
    )

    specs = build_avro_field_specs(schema)
    by_name = _spec_by_name(specs)

    assert "price_decimal_bytes" in by_name
    price_spec = by_name["price_decimal_bytes"]
    assert price_spec["type"] == "bytes"
    assert price_spec.get("precision") == 38
    assert price_spec.get("scale") == 4


def test_avro_top_level_union_of_named_records_builds_field_specs() -> None:
    schema = json.loads(
        """
        [
          {
            "doc": "Record A which starts the cyclic dependency.",
            "fields": [
              {"name": "name", "type": "string"},
              {"name": "next_b", "type": ["null", "com.example.MyTest.RecordB"]}
            ],
            "name": "RecordA",
            "type": "record"
          },
          {
            "doc": "Record B which is part of the cyclic dependency.",
            "fields": [
              {"name": "description", "type": "string"},
              {"name": "next_c", "type": ["null", "com.example.MyTest.RecordC"]}
            ],
            "name": "RecordB",
            "type": "record"
          },
          {
            "doc": "Record C which closes the cyclic dependency.",
            "fields": [
              {"name": "label", "type": "string"},
              {"name": "next_a", "type": ["null", "com.example.MyTest.RecordA"]}
            ],
            "name": "RecordC",
            "type": "record"
          },
          {
            "doc": "An independent record.",
            "fields": [
              {"name": "value", "type": "double"}
            ],
            "name": "RecordD",
            "type": "record"
          },
          {
            "doc": "Record Z contains other records, including a cyclic dependency.",
            "fields": [
              {"name": "id", "type": "long"},
              {"name": "record_a", "type": "com.example.MyTest.RecordA"},
              {"name": "record_b", "type": "com.example.MyTest.RecordB"},
              {"name": "record_c", "type": "com.example.MyTest.RecordC"},
              {"name": "record_d", "type": "com.example.MyTest.RecordD"}
            ],
            "name": "RecordZ",
            "namespace": "com.example.MyTest",
            "type": "record"
          }
        ]
        """,
        object_pairs_hook=OrderedDict,
    )

    flattened = flatten_refs_or_fail(schema, "avro")
    specs = build_avro_field_specs(flattened)

    assert specs, "Top-level Avro unions should produce field specifications"
    names = {spec["name"] for spec in specs}
    assert "name" in names
    assert any(name.startswith(("next_b", "record_a")) for name in names)


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def test_json_field_specs_include_common_facets():
    schema = OrderedDict(
        [
            ("type", "object"),
            (
                "properties",
                OrderedDict(
                    [
                        (
                            "username",
                            OrderedDict(
                                [
                                    ("type", "string"),
                                    ("minLength", 3),
                                    ("maxLength", 10),
                                    ("format", "email"),
                                ]
                            ),
                        ),
                        (
                            "age",
                            OrderedDict(
                                [
                                    ("type", ["null", "integer"]),
                                    ("minimum", 0),
                                    ("maximum", 120),
                                ]
                            ),
                        ),
                        (
                            "score",
                            OrderedDict(
                                [
                                    ("type", "number"),
                                    ("exclusiveMinimum", 0),
                                    ("exclusiveMaximum", 1),
                                ]
                            ),
                        ),
                        (
                            "luckyNumber",
                            OrderedDict(
                                [
                                    ("type", "integer"),
                                    (
                                        "anyOf",
                                        [
                                            OrderedDict([("minimum", 5)]),
                                            OrderedDict([("maximum", 99)]),
                                        ],
                                    ),
                                ]
                            ),
                        ),
                        (
                            "group",
                            OrderedDict(
                                [
                                    ("type", "string"),
                                    ("const", "phb.group"),
                                ]
                            ),
                        ),
                    ]
                ),
            ),
            ("required", ["username", "age"]),
        ]
    )

    fields = build_json_field_specs(schema)
    by_name = {f["name"]: f for f in fields}

    username = by_name["username"]
    assert username["minLength"] == 3
    assert username["maxLength"] == 10
    assert username["format"] == "email"

    age = by_name["age"]
    assert age["minimum"] == 0
    assert age["maximum"] == 120
    assert age["nullable"] is True

    score = by_name["score"]
    assert score["exclusiveMinimum"] == 0
    assert score["exclusiveMaximum"] == 1

    lucky = by_name["luckyNumber"]
    assert lucky["minimum"] == 5
    assert lucky["maximum"] == 99

    group = by_name["group"]
    assert group["const"] == "phb.group"


def test_json_field_specs_normalize_binary_defaults_and_constraints():
    schema = OrderedDict(
        [
            ("type", "object"),
            (
                "properties",
                OrderedDict(
                    [
                        (
                            "payload",
                            OrderedDict(
                                [
                                    ("type", "string"),
                                    ("default", b"\x01\x02\x03"),
                                    ("enum", [b"\x04\x05", "plain", None]),
                                    ("const", b"abc"),
                                ]
                            ),
                        ),
                        (
                            "metadata",
                            OrderedDict(
                                [
                                    ("type", "object"),
                                    ("default", OrderedDict([("raw", b"\xff\x00")])),
                                ]
                            ),
                        ),
                    ]
                ),
            ),
        ]
    )

    fields = build_json_field_specs(schema)
    by_name = {f["name"]: f for f in fields}

    payload = by_name["payload"]
    assert payload["default"] == "base64:AQID"
    assert payload["const"] == "base64:YWJj"
    assert payload["enum"] == ["base64:BAU=", "plain", None]

    metadata = by_name["metadata"]
    assert isinstance(metadata["default"], OrderedDict)
    assert metadata["default"]["raw"] == "base64:/wA="
