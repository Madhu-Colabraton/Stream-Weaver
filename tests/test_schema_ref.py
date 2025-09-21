from collections import OrderedDict
import json
import pathlib
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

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
    assert recursive_branch["name"] == "Node"

    deeper_union = recursive_branch["fields"][1]["type"]
    assert isinstance(deeper_union, list)
    assert deeper_union[1]["name"] == "Node"

    deepest_union = deeper_union[1]["fields"][1]["type"]
    assert isinstance(deepest_union, list)
    assert deepest_union[1] == "Node"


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
