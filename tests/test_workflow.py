import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from stream_weaver.core import SchemaSource, SchemaWorkflow


def test_workflow_load_and_export_json():
    schema = {
        "type": "object",
        "properties": {
            "order_id": {"type": "string"},
            "amount": {"type": "number", "minimum": 0},
        },
        "required": ["order_id", "amount"],
    }

    workflow = SchemaWorkflow()
    load_result = workflow.load(SchemaSource(inline=json.dumps(schema)))

    assert load_result.kind == "json"
    assert "fields" in load_result.as_dict()

    export_result = workflow.export(
        load_result.kind,
        load_result.flattened_schema,
        {"order_id": "abc-123", "amount": "42.5"},
    )

    assert export_result.validated_instance["amount"] == 42.5
    assert export_result.delivery.mimetype == "application/json"


def test_workflow_load_json_with_comments():
    raw_schema = """
    {
      // Describe the order payload
      "type": "object",
      "properties": {
        "order_id": {
          "type": "string" /* primary identifier */
        },
        "amount": {
          /* Ensure we support multi-line
             block comments as well */
          "type": "number"
        }
      },
      "required": [
        "order_id",
        // require the amount too
        "amount"
      ]
    }
    """

    workflow = SchemaWorkflow()
    result = workflow.load(SchemaSource(inline=raw_schema))

    assert result.kind == "json"
    properties = result.flattened_schema["properties"]
    assert properties["order_id"]["type"] == "string"
    assert properties["amount"]["type"] == "number"


def test_workflow_load_json_with_local_ref():
    schema = {
        "$defs": {
            "int32": {
                "type": "integer",
                "minimum": -2_147_483_648,
                "maximum": 2_147_483_647,
            }
        },
        "type": "object",
        "properties": {
            "order_id": {"type": "string"},
            "quantity": {
                "$ref": "#/$defs/int32",
                "title": "Quantity",
            },
        },
        "required": ["order_id", "quantity"],
    }

    workflow = SchemaWorkflow()
    result = workflow.load(SchemaSource(inline=json.dumps(schema)))

    quantity = result.flattened_schema["properties"]["quantity"]
    assert quantity["type"] == "integer"
    assert quantity["title"] == "Quantity"
    assert quantity["minimum"] == -2_147_483_648
    assert quantity["maximum"] == 2_147_483_647


def test_workflow_load_avro_with_comments():
    raw_schema = """
    {
      /* Comment before schema definition */
      "type": "record", // record definition
      "name": "OrderEvent",
      "fields": [
        {
          "name": "order_id", /* identifier field */
          "type": "string"
        },
        {
          // numeric amount of the order
          "name": "amount",
          "type": "double"
        }
      ]
    }
    """

    workflow = SchemaWorkflow()
    result = workflow.load(SchemaSource(inline=raw_schema))

    assert result.kind == "avro"
    fields = result.flattened_schema["fields"]
    assert any(field["name"] == "order_id" for field in fields)
    assert any(field["name"] == "amount" for field in fields)
