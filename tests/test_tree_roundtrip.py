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
    try:
        return json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        raise AssertionError(
            f"Failed to decode JSON from script output: {result.stdout}"
        ) from exc


def _normalize(value):
    safe = _json_safe(value)
    if isinstance(safe, dict):
        return {key: _normalize(safe[key]) for key in sorted(safe)}
    if isinstance(safe, list):
        return [_normalize(entry) for entry in safe]
    return safe


def _flatten(value, prefix=()):
    flat = {}

    def walk(node, segments):
        if isinstance(node, dict):
            if segments:
                flat[".".join(segments)] = node
            for key in sorted(node):
                walk(node[key], segments + (str(key),))
            return
        if isinstance(node, list):
            if segments:
                flat[".".join(segments)] = node
            for index, entry in enumerate(node):
                walk(entry, segments + (str(index),))
            return
        flat[".".join(segments)] = node

    walk(_normalize(value), tuple(prefix))
    return flat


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
            "seedBase": seed_base,
        }
    )
    seed_base = base_tree["seedBase"]

    m1 = _pythonize(base_tree["instance"])
    export_result = workflow.export(
        load_result.kind, load_result.flattened_schema, _pythonize(m1)
        }
    )

    m1 = base_tree["instance"]
    export_result = workflow.export(
        load_result.kind, load_result.flattened_schema, m1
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
            "seedBase": seed_base,
        }
    )
    seed_base = reopened_tree["seedBase"]
    m3 = _pythonize(reopened_tree["instance"])
        }
    )
    m3 = reopened_tree["instance"]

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
            "seedBase": seed_base,
        }
    )
    seed_base = regenerated_tree["seedBase"]
    m4 = _pythonize(regenerated_tree["instance"])

    regen_export = workflow.export(
        load_result.kind, load_result.flattened_schema, _pythonize(m4)
        }
    )
    m4 = regenerated_tree["instance"]

    regen_export = workflow.export(
        load_result.kind, load_result.flattened_schema, m4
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
            "seedBase": seed_base,
        }
    )
    seed_base = reopened_regen_tree["seedBase"]
    m6 = _pythonize(reopened_regen_tree["instance"])
        }
    )
    m6 = reopened_regen_tree["instance"]

    canon_m5 = _normalize(m5)
    canon_m6 = _normalize(m6)

    assert canon_m4 == canon_m5 == canon_m6

    second_regenerated_tree = _run_tree_script(
        {
            "kind": load_result.kind,
            "flattened_schema": load_result.flattened_schema,
            "fields": load_result.fields,
            "metadata": load_result.metadata,
            "ast": load_result.ast,
            "reason": "regenerate",
            "seedBase": seed_base,
            "avoidInstance": m4,
        }
    )
    seed_base = second_regenerated_tree["seedBase"]
    m7 = _pythonize(second_regenerated_tree["instance"])

    second_regen_export = workflow.export(
        load_result.kind, load_result.flattened_schema, _pythonize(m7)
    )
    m8 = _parse_delivery(second_regen_export.delivery)

    reopened_second_regen_tree = _run_tree_script(
        {
            "kind": load_result.kind,
            "flattened_schema": load_result.flattened_schema,
            "fields": load_result.fields,
            "metadata": load_result.metadata,
            "ast": load_result.ast,
            "populated": m8,
            "seedBase": seed_base,
        }
    )
    seed_base = reopened_second_regen_tree["seedBase"]
    m9 = _pythonize(reopened_second_regen_tree["instance"])

    canon_m7 = _normalize(second_regen_export.validated_instance)
    canon_m8 = _normalize(m8)
    canon_m9 = _normalize(m9)

    assert canon_m7 == canon_m8 == canon_m9

    flat_m4 = _flatten(canon_m4)
    flat_m7 = _flatten(canon_m7)

    assert flat_m4.keys() == flat_m7.keys()
    for key in flat_m4:
        assert (
            flat_m4[key] != flat_m7[key]
        ), f"Field {key!r} reused value between regenerations"
