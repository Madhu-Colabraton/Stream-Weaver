import pathlib
import sys


ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


import pytest

from server.avro_schema import dedupe_named_types


def test_conflicting_named_type_error_includes_definitions() -> None:
    schema = {
        "type": "record",
        "name": "Container",
        "fields": [
            {
                "name": "first",
                "type": {
                    "type": "record",
                    "name": "Datetime",
                    "fields": [],
                    "doc": "from-first",
                },
            },
            {
                "name": "second",
                "type": {
                    "type": "record",
                    "name": "Datetime",
                    "fields": [],
                    "doc": "from-second",
                },
            },
        ],
    }

    with pytest.raises(
        ValueError, match="Conflicting Avro named type definition: Datetime"
    ) as excinfo:
        dedupe_named_types(schema)

    message = str(excinfo.value)
    assert "Conflicting Avro named type definition: Datetime" in message
    assert '"doc": "from-first"' in message
    assert '"doc": "from-second"' in message
