import json
import struct
import subprocess
import zipfile
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation, localcontext
from io import BytesIO
from pathlib import Path
from typing import Any, Dict
from uuid import UUID

import pytest
from fastavro import reader as avro_reader

from stream_weaver.core import SchemaSource, SchemaWorkflow

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SAMPLES_DIR = PROJECT_ROOT / "tests" / "samples"
SCHEMAS_DIR = PROJECT_ROOT / "tests" / "schemas"

EPOCH_DATE = date(1970, 1, 1)
EPOCH_DATETIME_UTC = datetime(1970, 1, 1, tzinfo=timezone.utc)
EPOCH_DATETIME_LOCAL = datetime(1970, 1, 1)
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
    if isinstance(value, UUID):
        return str(value)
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


def _normalised_flat_keys(
    flat: Dict[str, Any], field_map: Dict[tuple[str, ...], Dict[str, Any]]
) -> set[str]:
    array_paths = {
        path for path, spec in field_map.items() if spec.get("type") == "array"
    }
    map_paths = {path for path, spec in field_map.items() if spec.get("type") == "map"}
    normalised: set[str] = set()

    for key in flat:
        segments = key.split(".")
        normalised_segments: list[str] = []
        prefix: tuple[str, ...] = ()
        idx = 0
        while idx < len(segments):
            segment = segments[idx]
            normalised_segments.append(segment)
            prefix = prefix + (segment,)
            idx += 1

            if prefix in array_paths or prefix in map_paths:
                placeholder = "*" if prefix in array_paths else "<key>"
                normalised_segments.append(placeholder)
                if idx < len(segments):
                    idx += 1
        normalised.add(".".join(normalised_segments))

    return normalised


def _should_skip_value_check(
    key: str, field_map: Dict[tuple[str, ...], Dict[str, Any]]
) -> bool:
    segments = key.split(".")
    while segments:
        spec = field_map.get(tuple(segments))
        if spec:
            if spec.get("enum"):
                return True
            type_name = str(spec.get("type") or "").lower()
            if type_name in {"bytes", "fixed", "null", "boolean", "map", "object"}:
                return True
            logical = str(spec.get("logicalType") or "").lower()
            if "time" in logical or logical == "date":
                return True
            fmt = str(spec.get("format") or "").lower()
            if fmt:
                return True
            if spec.get("multipleOf") not in (None, 0):
                return True
            if spec.get("pattern"):
                return True
            return False
        segments = segments[:-1]
    return False


def _apply_json_multiples(
    value: Any,
    field_map: Dict[tuple[str, ...], Dict[str, Any]],
    path: tuple[str, ...] = (),
) -> Any:
    spec = field_map.get(path)
    if isinstance(value, dict):
        return {
            key: _apply_json_multiples(value[key], field_map, path + (key,))
            for key in value
        }
    if isinstance(value, list):
        return [
            _apply_json_multiples(entry, field_map, path + (str(index),))
            for index, entry in enumerate(value)
        ]
    if spec:
        multiple = spec.get("multipleOf")
        if multiple not in (None, 0):
            default = spec.get("default")
            if isinstance(default, (int, float)):
                return float(default)
            return float(multiple)
    return value


def _parse_delivery(delivery) -> Any:
    if delivery.mimetype == "application/json":
        return json.loads(delivery.payload.decode("utf-8"))
    if delivery.mimetype == "application/avro":
        with BytesIO(delivery.payload) as buffer:
            avro_records = list(avro_reader(buffer))
        assert len(avro_records) == 1
        return avro_records[0]
    if delivery.mimetype == "application/zip":
        with zipfile.ZipFile(BytesIO(delivery.payload)) as archive:
            if "instance.json" in archive.namelist():
                raw = archive.read("instance.json")
                return json.loads(raw.decode("utf-8"))
        raise AssertionError("Zip delivery did not include instance.json")
    raise AssertionError(f"Unsupported mimetype: {delivery.mimetype}")


def _pythonize(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: _pythonize(val) for key, val in value.items()}
    if isinstance(value, list):
        return [_pythonize(entry) for entry in value]
    return value


def _build_field_map(
    fields: list[Dict[str, Any]],
) -> Dict[tuple[str, ...], Dict[str, Any]]:
    field_map: Dict[tuple[str, ...], Dict[str, Any]] = {}
    for spec in fields:
        path = spec.get("path")
        if not path:
            continue
        segments = tuple(segment for segment in path.split(".") if segment)
        if segments:
            field_map[segments] = spec
    return field_map


def _format_decimal(value: Any, spec: Dict[str, Any]) -> Any:
    if isinstance(value, str):
        return value
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, (bytes, bytearray, memoryview)):
        data = bytes(value)
    elif isinstance(value, list):
        try:
            data = bytes(int(v) & 0xFF for v in value)
        except Exception:  # pragma: no cover - defensive
            return value
    elif isinstance(value, int):
        data = None
        unscaled = value
    else:
        return value

    if isinstance(value, (bytes, bytearray, memoryview, list)):
        if len(data) == 0:
            unscaled = 0
        else:
            unscaled = int.from_bytes(data, "big", signed=True)

    try:
        scale = int(spec.get("scale") or 0)
    except (TypeError, ValueError):
        scale = 0
    precision_val = spec.get("precision")
    try:
        precision = int(precision_val) if precision_val is not None else None
    except (TypeError, ValueError):
        precision = None

    quantizer = Decimal(1)
    if scale > 0:
        quantizer = Decimal(1).scaleb(-scale)

    with localcontext() as ctx:
        ctx.prec = max(precision or 38, len(str(unscaled)) + scale + 2)
        decimal_value = Decimal(unscaled).scaleb(-scale)
        if scale > 0:
            decimal_value = decimal_value.quantize(quantizer)
    return format(decimal_value, "f")


def _format_date(value: Any) -> Any:
    if isinstance(value, date) and not isinstance(value, datetime):
        return value.isoformat()
    if not isinstance(value, int):
        return value
    try:
        return (EPOCH_DATE + timedelta(days=value)).isoformat()
    except OverflowError:  # pragma: no cover - defensive
        return value


def _format_time(value: Any, logical_type: str) -> Any:
    if isinstance(value, time):
        return value.isoformat()
    if not isinstance(value, int):
        return value
    if logical_type == "time-nanos":
        seconds, nanos = divmod(value, 1_000_000_000)
        seconds %= 24 * 3600
        hours, remainder = divmod(seconds, 3600)
        minutes, seconds = divmod(remainder, 60)
        if nanos:
            return f"{hours:02}:{minutes:02}:{seconds:02}.{nanos:09d}"
        return f"{hours:02}:{minutes:02}:{seconds:02}"

    if logical_type == "time-micros":
        total_micros = value
    else:  # time-millis
        total_micros = value * 1000
    seconds, micros = divmod(total_micros, 1_000_000)
    seconds %= 24 * 3600
    hours, remainder = divmod(seconds, 3600)
    minutes, seconds = divmod(remainder, 60)
    return time(
        hour=hours, minute=minutes, second=seconds, microsecond=micros
    ).isoformat()


def _format_timestamp(value: Any, logical_type: str) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if not isinstance(value, int):
        return value
    if logical_type == "timestamp-nanos":
        return value

    if logical_type.endswith("micros"):
        delta = timedelta(microseconds=value)
    else:
        delta = timedelta(milliseconds=value)

    if logical_type.startswith("local"):
        return (EPOCH_DATETIME_LOCAL + delta).isoformat()
    return (EPOCH_DATETIME_UTC + delta).isoformat()


def _canonicalize_scalar(value: Any, spec: Dict[str, Any] | None) -> Any:
    if not spec:
        return value
    logical = str(spec.get("logicalType") or "").lower()
    if logical == "decimal":
        return _format_decimal(value, spec)
    if logical == "date":
        return _format_date(value)
    if logical in {"time-millis", "time-micros", "time-nanos"}:
        return _format_time(value, logical)
    if logical in {
        "timestamp-millis",
        "timestamp-micros",
        "timestamp-nanos",
        "local-timestamp-millis",
        "local-timestamp-micros",
    }:
        return _format_timestamp(value, logical)
    if spec.get("type") == "float":
        try:
            return struct.unpack("!f", struct.pack("!f", float(value)))[0]
        except (TypeError, ValueError, OverflowError):  # pragma: no cover - defensive
            return value
    return value


def _canonicalize_with_fields(
    value: Any,
    field_map: Dict[tuple[str, ...], Dict[str, Any]],
    path: tuple[str, ...] = (),
) -> Any:
    spec = field_map.get(path)
    logical = str((spec or {}).get("logicalType") or "").lower()
    if spec and spec.get("type") == "object" and isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            pass
        else:
            value = parsed
    if logical in {
        "decimal",
        "date",
        "time-millis",
        "time-micros",
        "time-nanos",
        "timestamp-millis",
        "timestamp-micros",
        "timestamp-nanos",
        "local-timestamp-millis",
        "local-timestamp-micros",
    }:
        return _canonicalize_scalar(value, spec)

    if isinstance(value, dict):
        return {
            key: _canonicalize_with_fields(value[key], field_map, path + (str(key),))
            for key in value
        }
    if isinstance(value, list):
        return [
            _canonicalize_with_fields(entry, field_map, path + (str(index),))
            for index, entry in enumerate(value)
        ]
    return _canonicalize_scalar(value, spec)


def _schema_fixtures() -> list[Path]:
    allowed_suffixes = {".json", ".yml", ".yaml", ".avsc"}
    fixture_paths: list[Path] = []
    for directory in (SAMPLES_DIR, SCHEMAS_DIR):
        if not directory.exists():
            continue
        for candidate in directory.iterdir():
            if candidate.is_file() and candidate.suffix.lower() in allowed_suffixes:
                fixture_paths.append(candidate)
    return sorted(fixture_paths)


@pytest.mark.parametrize(
    "sample_path",
    _schema_fixtures(),
    ids=lambda path: path.relative_to(PROJECT_ROOT),
)
def test_tree_export_and_regenerate_roundtrip(sample_path: Path) -> None:
    workflow = SchemaWorkflow()
    schema_text = sample_path.read_text()
    load_result = workflow.load(SchemaSource(inline=schema_text))

    seed_base: int | None = None
    field_map = _build_field_map(load_result.fields)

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
        payload = _pythonize(instance)
        if load_result.kind == "json":
            payload = _apply_json_multiples(payload, field_map)
        return workflow.export(load_result.kind, load_result.flattened_schema, payload)

    def canonicalize(instance: Dict[str, Any]) -> Dict[str, Any]:
        adjusted = instance
        if load_result.kind == "json":
            adjusted = _apply_json_multiples(instance, field_map)
        return _normalize(_canonicalize_with_fields(adjusted, field_map))

    # Phase 1
    base_tree = run_tree()
    m1 = _pythonize(base_tree["instance"])
    export_result = export_instance(m1)
    m2 = _parse_delivery(export_result.delivery)
    reopened_tree = run_tree(populated=m2)
    m3 = _pythonize(reopened_tree["instance"])
    reopened_export = export_instance(m3)
    m3_exported = _parse_delivery(reopened_export.delivery)

    canon_m1 = canonicalize(m1)
    canon_m2 = canonicalize(m2)
    canon_m3 = canonicalize(m3)

    assert canon_m1 == canon_m2 == canon_m3
    if load_result.kind == "json":
        assert canonicalize(m3_exported) == canon_m3

    # Phase 2
    regenerated_tree = run_tree(reason="regenerate", avoidInstance=m1)
    m4 = _pythonize(regenerated_tree["instance"])
    regen_export = export_instance(m4)
    m5 = _parse_delivery(regen_export.delivery)
    reopened_regen_tree = run_tree(populated=m5)
    m6 = _pythonize(reopened_regen_tree["instance"])
    reopened_regen_export = export_instance(m6)
    m6_exported = _parse_delivery(reopened_regen_export.delivery)

    canon_m4 = canonicalize(m4)
    canon_m5 = canonicalize(m5)
    canon_m6 = canonicalize(m6)

    assert canon_m4 == canon_m5 == canon_m6
    if load_result.kind == "json":
        assert canonicalize(m6_exported) == canon_m6

    flat_m1 = _flatten(canon_m1)
    flat_m4 = _flatten(canon_m4)
    assert _normalised_flat_keys(flat_m1, field_map).issubset(
        _normalised_flat_keys(flat_m4, field_map)
    )
    for key in set(flat_m1) & set(flat_m4):
        if _should_skip_value_check(key, field_map):
            continue
        assert flat_m1[key] != flat_m4[key], (
            f"Field {key!r} reused value after regenerate"
        )

    # Phase 3
    second_regenerated_tree = run_tree(reason="regenerate", avoidInstance=m4)
    m7 = _pythonize(second_regenerated_tree["instance"])
    second_regen_export = export_instance(m7)
    m8 = _parse_delivery(second_regen_export.delivery)
    reopened_second_regen_tree = run_tree(populated=m8)
    m9 = _pythonize(reopened_second_regen_tree["instance"])
    reopened_second_regen_export = export_instance(m9)
    m9_exported = _parse_delivery(reopened_second_regen_export.delivery)

    canon_m7 = canonicalize(m7)
    canon_m8 = canonicalize(m8)
    canon_m9 = canonicalize(m9)

    assert canon_m7 == canon_m8 == canon_m9
    if load_result.kind == "json":
        assert canonicalize(m9_exported) == canon_m9

    assert canon_m4 != canon_m7

    flat_m4 = _flatten(canon_m4)
    flat_m7 = _flatten(canon_m7)
    assert _normalised_flat_keys(flat_m4, field_map).issubset(
        _normalised_flat_keys(flat_m7, field_map)
    )
    for key in set(flat_m4) & set(flat_m7):
        if _should_skip_value_check(key, field_map):
            continue
        assert flat_m4[key] != flat_m7[key], (
            f"Field {key!r} reused value between regenerations"
        )


def test_avro_schema_without_top_level_record_regenerates_unique() -> None:
    schema_path = SCHEMAS_DIR / "no-records.avsc"
    schema_text = schema_path.read_text()

    workflow = SchemaWorkflow()
    load_result = workflow.load(SchemaSource(inline=schema_text))

    assert load_result.kind == "avro"
    assert load_result.fields
    field_names = {field.get("name") for field in load_result.fields}
    assert "price_decimal_bytes" in field_names

    payload: Dict[str, Any] = {
        "kind": load_result.kind,
        "flattened_schema": load_result.flattened_schema,
        "fields": load_result.fields,
        "metadata": load_result.metadata,
        "ast": load_result.ast,
    }

    base_tree = _run_tree_script(payload)
    seed_base = base_tree.get("seedBase")
    base_instance = _pythonize(base_tree["instance"])

    regen_payload = dict(payload)
    if isinstance(seed_base, int):
        regen_payload["seedBase"] = seed_base
    regen_payload.update({"reason": "regenerate", "avoidInstance": base_instance})
    regen_tree = _run_tree_script(regen_payload)
    regen_instance = _pythonize(regen_tree["instance"])

    assert base_instance != regen_instance
    assert base_instance.get("price_decimal_bytes") is not None
    assert regen_instance.get("price_decimal_bytes") is not None
    assert base_instance["price_decimal_bytes"] != regen_instance["price_decimal_bytes"]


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


def test_run_tree_script_reports_subprocess_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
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
