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
