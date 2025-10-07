import json
import subprocess
from decimal import Decimal
from datetime import date, datetime, time
from io import BytesIO
from pathlib import Path

import pytest
from fastavro import reader as avro_reader

from stream_weaver.core import SchemaSource, SchemaWorkflow

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SAMPLES_DIR = PROJECT_ROOT / "tests" / "samples"
TREE_SCRIPT = PROJECT_ROOT / "tests" / "js" / "tree_roundtrip.js"


def _json_safe(value):
    if isinstance(value, dict):
        return {key: _json_safe(val) for key, val in value.items()}
    if isinstance(value, list):
        return [_json_safe(entry) for entry in value]
    if isinstance(value, bytes):
        return list(value)
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    return value


def _run_tree_script(payload: dict) -> dict:
    safe_payload = _json_safe(payload)
    result = subprocess.run(
        ["node", str(TREE_SCRIPT)],
        input=json.dumps(safe_payload),
        capture_output=True,
        text=True,
        cwd=PROJECT_ROOT,
        check=False,
    )
    if result.returncode != 0:
        raise AssertionError(
            "tree_roundtrip.js exited with %s\nSTDOUT:\n%s\nSTDERR:\n%s"
            % (result.returncode, result.stdout, result.stderr)
        )
    stdout = result.stdout.strip()
    start = stdout.find("{")
    end = stdout.rfind("}")
    if start == -1 or end == -1 or end < start:
        raise AssertionError(f"Unexpected script output: {stdout}")
    return json.loads(stdout[start : end + 1])


def _normalize(value):
    safe = _json_safe(value)
    if isinstance(safe, dict):
        return {key: _normalize(safe[key]) for key in sorted(safe)}
    if isinstance(safe, list):
        return [_normalize(entry) for entry in safe]
    return safe


def _parse_delivery(delivery):
    if delivery.mimetype == "application/json":
        return json.loads(delivery.payload.decode("utf-8"))
    if delivery.mimetype == "application/avro":
        with BytesIO(delivery.payload) as buffer:
            avro_records = list(avro_reader(buffer))
        assert len(avro_records) == 1
        return avro_records[0]
    raise AssertionError(f"Unsupported mimetype: {delivery.mimetype}")


def _pythonize(value):
    if isinstance(value, dict):
        return {key: _pythonize(val) for key, val in value.items()}
    if isinstance(value, list):
        return [_pythonize(entry) for entry in value]
    return value


@pytest.mark.parametrize(
    "sample_path",
    sorted(SAMPLES_DIR.glob("*")),
    ids=lambda path: path.name,
)
def test_tree_export_and_regenerate_roundtrip(sample_path: Path):
    workflow = SchemaWorkflow()
    schema_text = sample_path.read_text()
    load_result = workflow.load(SchemaSource(inline=schema_text))

    base_tree = _run_tree_script(
        {
            "kind": load_result.kind,
            "flattened_schema": load_result.flattened_schema,
            "fields": load_result.fields,
            "metadata": load_result.metadata,
            "ast": load_result.ast,
        }
    )

    m1 = _pythonize(base_tree["instance"])
    export_result = workflow.export(
        load_result.kind, load_result.flattened_schema, _pythonize(m1)
    )
    m2 = _parse_delivery(export_result.delivery)

    reopened_tree = _run_tree_script(
        {
            "kind": load_result.kind,
            "flattened_schema": load_result.flattened_schema,
            "fields": load_result.fields,
            "metadata": load_result.metadata,
            "ast": load_result.ast,
            "populated": m2,
        }
    )
    m3 = _pythonize(reopened_tree["instance"])

    canon_m1 = _normalize(export_result.validated_instance)
    canon_m2 = _normalize(m2)
    canon_m3 = _normalize(m3)

    assert canon_m1 == canon_m2 == canon_m3

    regenerated_tree = _run_tree_script(
        {
            "kind": load_result.kind,
            "flattened_schema": load_result.flattened_schema,
            "fields": load_result.fields,
            "metadata": load_result.metadata,
            "ast": load_result.ast,
            "reason": "regenerate",
        }
    )
    m4 = _pythonize(regenerated_tree["instance"])

    regen_export = workflow.export(
        load_result.kind, load_result.flattened_schema, _pythonize(m4)
    )
    m5 = _parse_delivery(regen_export.delivery)

    canon_m4 = _normalize(regen_export.validated_instance)
    assert canon_m4 != canon_m1

    reopened_regen_tree = _run_tree_script(
        {
            "kind": load_result.kind,
            "flattened_schema": load_result.flattened_schema,
            "fields": load_result.fields,
            "metadata": load_result.metadata,
            "ast": load_result.ast,
            "populated": m5,
        }
    )
    m6 = _pythonize(reopened_regen_tree["instance"])

    canon_m5 = _normalize(m5)
    canon_m6 = _normalize(m6)

    assert canon_m4 == canon_m5 == canon_m6
