import pathlib
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from stream_weaver.core.coercion import coerce_instance_by_fields


def _avro_schema(field_type: str):
    return {
        "type": "record",
        "name": "SampleRecord",
        "namespace": "com.mycorp.mynamespace",
        "fields": [
            {"name": "my_field1", "type": field_type},
        ],
    }


def test_coerce_avro_int_out_of_range_raises_value_error():
    schema = _avro_schema("int")

    with pytest.raises(ValueError) as excinfo:
        coerce_instance_by_fields("avro", schema, {"my_field1": 3_123_123_123})

    assert "outside the valid range for Avro 'int'" in str(excinfo.value)


def test_coerce_avro_long_out_of_range_raises_value_error():
    schema = _avro_schema("long")

    too_large = 2**63

    with pytest.raises(ValueError) as excinfo:
        coerce_instance_by_fields("avro", schema, {"my_field1": too_large})

    assert "outside the valid range for Avro 'long'" in str(excinfo.value)
