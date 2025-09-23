from collections import OrderedDict
import pathlib
import sys

PROJECT_ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from server.field_spec import build_avro_field_specs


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
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from server.field_spec import build_json_field_specs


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

