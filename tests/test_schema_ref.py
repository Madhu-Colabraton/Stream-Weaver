from collections import OrderedDict
import json
import pathlib
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from server.constants import SCHEMA_REFERENCE_RECURSION_LIMIT
from server.schema_ref import flatten_refs_or_fail


def test_flatten_avro_recursive_type_allows_cycles():
    schema = OrderedDict(
        json.loads(
            """
            {
              "type": "record",
              "name": "Node",
              "fields": [
                {"name": "value", "type": "int"},
                {"name": "next", "type": ["null", "Node"]}
              ]
            }
            """
        )
    )

    flattened = flatten_refs_or_fail(schema, "avro")

    fields = flattened["fields"]
    assert isinstance(fields, list)
    next_union = fields[1]["type"]
    assert next_union[0] == "null"

    recursive_branch = next_union[1]
    assert isinstance(recursive_branch, OrderedDict)

    expansions = 0
    branch = recursive_branch
    while isinstance(branch, OrderedDict):
        assert branch.get("name") == "Node"
        fields = branch.get("fields")
        assert isinstance(fields, list)
        assert len(fields) == 2

        next_field = fields[1]
        assert isinstance(next_field, dict)
        inner_union = next_field.get("type")
        assert isinstance(inner_union, list)
        assert inner_union[0] == "null"

        branch = inner_union[1]
        expansions += 1
        assert expansions <= SCHEMA_REFERENCE_RECURSION_LIMIT

    assert branch == "Node"


def test_flatten_avro_missing_named_type_raises():
    schema = OrderedDict(
        json.loads(
            """
            {
              "type": "record",
              "name": "Wrapper",
              "fields": [
                {"name": "value", "type": "Unknown"}
              ]
            }
            """
        )
    )

    with pytest.raises(ValueError, match="Unknown") as excinfo:
        flatten_refs_or_fail(schema, "avro")

    assert "Unknown" in str(excinfo.value)


def test_flatten_avro_nested_map_values_resolve_named_types():
    schema = OrderedDict(
        json.loads(
            """
            {
              "type": "record",
              "name": "Example",
              "namespace": "com.example",
              "fields": [
                {
                  "name": "status",
                  "type": {
                    "type": "enum",
                    "name": "status_enum",
                    "symbols": ["NEW", "ACTIVE", "PAUSED", "CLOSED"],
                    "doc": "Uppercase symbols enforce case sensitivity."
                  },
                  "default": "PAUSED"
                },
                {
                  "name": "string_to_user_map",
                  "type": { "type": "map", "values": {
                    "type": "record",
                    "name": "user",
                    "fields": [
                      { "name": "user_id", "type": "long"},
                      { "name": "name", "type": "string"},
                      { "name": "email", "type": "string"},
                      { "name": "status", "type": "status_enum"}
                    ]
                  }},
                  "default": {}
                }
              ]
            }
            """
        )
    )

    flattened = flatten_refs_or_fail(schema, "avro")

    fields = flattened.get("fields")
    assert isinstance(fields, list)
    assert len(fields) == 2

    map_field = fields[1]
    assert isinstance(map_field, dict)
    map_type = map_field.get("type")
    assert isinstance(map_type, dict)
    values = map_type.get("values")
    assert isinstance(values, dict)

    values_fields = values.get("fields")
    assert isinstance(values_fields, list)
    status_field = values_fields[3]
    assert status_field.get("name") == "status"
    status_type = status_field.get("type")
    assert isinstance(status_type, dict)
    assert status_type.get("type") == "enum"
    assert status_type.get("name") == "status_enum"


def test_flatten_avro_protocol_types_use_default_namespace() -> None:
    schema = OrderedDict(
        json.loads(
            """
            {
              "protocol": "DocumentDirectory",
              "namespace": "document_directory",
              "types": [
                {
                  "type": "record",
                  "name": "DocumentDirectoryEntry",
                  "fields": [
                    {
                      "name": "service",
                      "type": ["null", "document_directory.BusinessService"]
                    }
                  ]
                },
                {
                  "type": "record",
                  "name": "BusinessService",
                  "fields": [
                    {
                      "name": "entry",
                      "type": "document_directory.DocumentDirectoryEntry"
                    }
                  ]
                }
              ]
            }
            """
        )
    )

    flattened = flatten_refs_or_fail(schema, "avro")

    types = flattened.get("types")
    assert isinstance(types, list)
    assert len(types) >= 2

    entry_record = types[0]
    assert isinstance(entry_record, dict)
    entry_fields = entry_record.get("fields")
    assert isinstance(entry_fields, list)
    service_field = entry_fields[0]
    union_type = service_field.get("type")
    assert isinstance(union_type, list)
    assert union_type[0] == "null"

    business_service = union_type[1]
    assert isinstance(business_service, dict)
    assert business_service.get("name") == "BusinessService"

    nested_fields = business_service.get("fields")
    assert isinstance(nested_fields, list)
    nested_type = nested_fields[0].get("type")
    assert isinstance(nested_type, dict)
    assert nested_type.get("name") == "DocumentDirectoryEntry"


def test_flatten_json_refs_allow_boolean_targets() -> None:
    schema = OrderedDict(
        [
            (
                "$defs",
                OrderedDict(
                    [
                        ("allow", True),
                        ("forbid", False),
                    ]
                ),
            ),
            (
                "properties",
                OrderedDict(
                    [
                        (
                            "accepted",
                            OrderedDict(
                                [
                                    ("$ref", "#/$defs/allow"),
                                    ("title", "Accepted value"),
                                ]
                            ),
                        ),
                        (
                            "rejected",
                            OrderedDict(
                                [
                                    ("$ref", "#/$defs/forbid"),
                                    ("description", "Rejected value"),
                                ]
                            ),
                        ),
                    ]
                ),
            ),
        ]
    )

    flattened = flatten_refs_or_fail(schema, "json")

    accepted = flattened["properties"]["accepted"]
    assert isinstance(accepted, OrderedDict)
    assert accepted["title"] == "Accepted value"
    assert "allOf" not in accepted

    rejected = flattened["properties"]["rejected"]
    assert isinstance(rejected, OrderedDict)
    assert rejected["description"] == "Rejected value"
    assert rejected.get("allOf") == [False]


def test_flatten_json_refs_cycle_reports_unresolved_reference() -> None:
    schema = OrderedDict(
        [
            (
                "$defs",
                OrderedDict(
                    [
                        ("A", OrderedDict([("$ref", "#/$defs/B")])),
                        ("B", OrderedDict([("$ref", "#/$defs/A")])),
                    ]
                ),
            ),
            ("$ref", "#/$defs/A"),
        ]
    )

    with pytest.raises(ValueError, match=r"Unresolved \$ref remain"):
        flatten_refs_or_fail(schema, "json")
