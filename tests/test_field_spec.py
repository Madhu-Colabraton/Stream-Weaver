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
