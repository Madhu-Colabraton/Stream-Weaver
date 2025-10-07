import json
import subprocess
from decimal import Decimal
from datetime import date, datetime, time
from io import BytesIO
from pathlib import Path
from typing import Any, Dict

import pytest
from fastavro import reader as avro_reader

from stream_weaver.core import SchemaSource, SchemaWorkflow

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SAMPLES_DIR = PROJECT_ROOT / "tests" / "samples"
TREE_SCRIPT = PROJECT_ROOT / "tests" / "js" / "tree_roundtrip.js"


def _json_safe(value: Any) -> Any:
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


def _run_tree_script(payload: Dict[str, Any]) -> Dict[str, Any]:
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
    except json.JSONDecodeError as exc:  # pragma: no cover - defensive
        raise AssertionError(
            f"Failed to decode JSON from script output: {result.stdout}"
        ) from exc


def _normalize(value: Any) -> Any:
    safe = _json_safe(value)
    if isinstance(safe, dict):
        return {key: _normalize(safe[key]) for key in sorted(safe)}
    if isinstance(safe, list):
        return [_normalize(entry) for entry in safe]
    return safe


def _flatten(value: Any, prefix: tuple[str, ...] = ()) -> Dict[str, Any]:
    flat: Dict[str, Any] = {}

    def walk(node: Any, segments: tuple[str, ...]) -> None:
        if isinstance(node, dict):
            for key in sorted(node):
                walk(node[key], segments + (str(key),))
            return
        if isinstance(node, list):
            for index, entry in enumerate(node):
                walk(entry, segments + (str(index),))
            return
        flat[".".join(segments)] = node

    walk(_normalize(value), tuple(prefix))
    return flat


def _parse_delivery(delivery) -> Any:
    if delivery.mimetype == "application/json":
        return json.loads(delivery.payload.decode("utf-8"))
    if delivery.mimetype == "application/avro":
        with BytesIO(delivery.payload) as buffer:
            avro_records = list(avro_reader(buffer))
        assert len(avro_records) == 1
        return avro_records[0]
    raise AssertionError(f"Unsupported mimetype: {delivery.mimetype}")


def _pythonize(value: Any) -> Any:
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
def test_tree_export_and_regenerate_roundtrip(sample_path: Path) -> None:
    workflow = SchemaWorkflow()
    schema_text = sample_path.read_text()
    load_result = workflow.load(SchemaSource(inline=schema_text))

    seed_base: int | None = None

    def run_tree(**extra: Any) -> Dict[str, Any]:
        nonlocal seed_base
        payload = {
            "kind": load_result.kind,
            "flattened_schema": load_result.flattened_schema,
            "fields": load_result.fields,
            "metadata": load_result.metadata,
            "ast": load_result.ast,
        }
        if seed_base is not None:
            payload["seedBase"] = seed_base
        payload.update(extra)
        result = _run_tree_script(payload)
        if isinstance(result.get("seedBase"), int):
            seed_base = result["seedBase"]
        return result

    def export_instance(instance: Dict[str, Any]):
        return workflow.export(
            load_result.kind, load_result.flattened_schema, _pythonize(instance)
        )

    # Phase 1
    base_tree = run_tree()
    m1 = _pythonize(base_tree["instance"])
    export_result = export_instance(m1)
    m2 = _parse_delivery(export_result.delivery)
    reopened_tree = run_tree(populated=m2)
    m3 = _pythonize(reopened_tree["instance"])

    canon_m1 = _normalize(m1)
    canon_m2 = _normalize(m2)
    canon_m3 = _normalize(m3)

    assert canon_m1 == canon_m2 == canon_m3

    # Phase 2
    regenerated_tree = run_tree(reason="regenerate", avoidInstance=m1)
    m4 = _pythonize(regenerated_tree["instance"])
    regen_export = export_instance(m4)
    m5 = _parse_delivery(regen_export.delivery)
    reopened_regen_tree = run_tree(populated=m5)
    m6 = _pythonize(reopened_regen_tree["instance"])

    canon_m4 = _normalize(m4)
    canon_m5 = _normalize(m5)
    canon_m6 = _normalize(m6)

    assert canon_m4 == canon_m5 == canon_m6

    flat_m1 = _flatten(canon_m1)
    flat_m4 = _flatten(canon_m4)
    assert flat_m1.keys() == flat_m4.keys()
    for key in flat_m1:
        assert (
            flat_m1[key] != flat_m4[key]
        ), f"Field {key!r} reused value after regenerate"

    # Phase 3
    second_regenerated_tree = run_tree(reason="regenerate", avoidInstance=m4)
    m7 = _pythonize(second_regenerated_tree["instance"])
    second_regen_export = export_instance(m7)
    m8 = _parse_delivery(second_regen_export.delivery)
    reopened_second_regen_tree = run_tree(populated=m8)
    m9 = _pythonize(reopened_second_regen_tree["instance"])

    canon_m7 = _normalize(m7)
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


def test_json_safe_and_pythonize_handle_edge_cases() -> None:
    payload = {
        "bytes": b"\x00\x01",
        "decimal": Decimal("1.25"),
        "datetime": datetime(2024, 2, 3, 4, 5, 6),
        "nested": [
            {"when": date(2024, 2, 3)},
            time(1, 2, 3),
        ],
    }
    safe_payload = _json_safe(payload)
    assert safe_payload["bytes"] == [0, 1]
    assert safe_payload["decimal"] == "1.25"
    assert safe_payload["datetime"] == "2024-02-03T04:05:06"
    assert safe_payload["nested"][0]["when"] == "2024-02-03"
    assert safe_payload["nested"][1] == "01:02:03"

    pythonized = _pythonize(safe_payload)
    assert pythonized["bytes"] == [0, 1]
    assert pythonized["decimal"] == "1.25"


def test_flatten_orders_nested_structures() -> None:
    nested = {
        "b": [
            {"x": 1},
            {"y": 2},
        ],
        "a": {"inner": 3},
    }
    flat = _flatten(nested)
    assert flat == {
        "a.inner": 3,
        "b.0.x": 1,
        "b.1.y": 2,
    }


def test_run_tree_script_reports_subprocess_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    class DummyCompleted:
        def __init__(self) -> None:
            self.returncode = 1
            self.stdout = "oops"
            self.stderr = "bad"

    def fake_run(*args: Any, **kwargs: Any):
        return DummyCompleted()

    monkeypatch.setattr(subprocess, "run", fake_run)

    with pytest.raises(AssertionError) as excinfo:
        _run_tree_script({"demo": "value"})

    assert "tree_roundtrip.js exited" in str(excinfo.value)


def test_parse_delivery_rejects_unknown_mimetype() -> None:
    class DummyDelivery:
        def __init__(self) -> None:
            self.mimetype = "text/plain"
            self.payload = b""

    with pytest.raises(AssertionError, match="Unsupported mimetype"):
        _parse_delivery(DummyDelivery())
