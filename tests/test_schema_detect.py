import pathlib
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from server.schema_detect import detect_schema_kind_or_fail


@pytest.mark.parametrize(
    "schema",
    [
        {"type": "string"},
        {"type": "array", "items": {"type": "number"}},
        {"enum": ["red", "green", "blue"]},
        {"$ref": "#/definitions/item"},
        {},
        {"title": "Anything"},
    ],
)
def test_detect_json_schema(schema):
    assert detect_schema_kind_or_fail(schema) == "json"


@pytest.mark.parametrize(
    "schema",
    [
        {
            "type": "record",
            "name": "Order",
            "fields": [
                {"name": "id", "type": "string"},
                {"name": "amount", "type": "double"},
            ],
        },
        "string",
        ["null", "int"],
        {"type": "array", "items": "long"},
    ],
)
def test_detect_avro_schema(schema):
    assert detect_schema_kind_or_fail(schema) == "avro"


def test_detect_raises_for_unknown_schema():
    with pytest.raises(ValueError):
        detect_schema_kind_or_fail(123)


def test_detect_raises_for_unrecognized_mapping():
    with pytest.raises(ValueError):
        detect_schema_kind_or_fail({"foo": "bar"})
