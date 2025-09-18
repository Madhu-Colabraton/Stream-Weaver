import pathlib
import sys


ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


from server.validate_export import validate_and_render_export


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
