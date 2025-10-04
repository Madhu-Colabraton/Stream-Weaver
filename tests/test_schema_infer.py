from __future__ import annotations

import json

import pytest

from server.schema_infer import infer_schema_from_payload


def test_infer_json_schema_from_array_of_records():
    payload = json.dumps(
        [
            {"name": "Ada", "age": 33, "details": {"city": "Paris"}},
            {"name": "Bob", "age": 41},
        ]
    )

    inferred = infer_schema_from_payload(payload, source_name="customers.json")
    assert inferred is not None
    kind, schema, record = inferred

    assert kind == "json"
    assert schema["type"] == "object"
    properties = schema["properties"]
    assert properties["name"]["type"] == "string"
    assert properties["age"]["type"] == "integer"
    assert properties["details"]["type"] == "object"
    assert properties["details"]["properties"]["city"]["type"] == "string"
    assert record["name"] == "Ada"
    assert record["details"]["city"] == "Paris"


def test_infer_avro_schema_from_record_uses_filename_hint():
    payload = json.dumps({"customer_id": "123", "active": True, "age": 512})

    inferred = infer_schema_from_payload(payload, source_name="customer.avro")
    assert inferred is not None
    kind, schema, record = inferred

    assert kind == "avro"
    assert schema["type"] == "record"
    assert schema["fields"][0]["name"] == "customer_id"
    assert schema["fields"][0]["type"] == "string"
    assert schema["fields"][1]["type"] == "boolean"
    assert schema["fields"][2]["type"] in {"int", "long"}
    assert record["customer_id"] == "123"


@pytest.mark.parametrize("payload", ["null", "[]", json.dumps([])])
def test_infer_schema_returns_none_when_unusable(payload):
    assert infer_schema_from_payload(payload) is None
