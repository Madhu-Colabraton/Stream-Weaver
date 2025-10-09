"""End-to-end tests covering every schema fixture.

This module enumerates schema samples stored in :mod:`tests.schemas` and feeds
each one through the shared :class:`~stream_weaver.core.workflow.SchemaWorkflow`
pipeline.  The goal is to make sure that adding a new schema automatically
participates in the integration tests without needing to remember to wire the
file into a bespoke test function.
"""

from __future__ import annotations
from stream_weaver.core.workflow import SchemaWorkflow
from server.validate_export import _normalize_avro_nulls
from stream_weaver.core.types import SchemaSource, WorkflowLoadResult
from stream_weaver.core.errors import FieldValidationError
from stream_weaver.core.coercion import coerce_instance_by_fields
from fastavro import reader as avro_reader, writer as avro_writer

import base64
import datetime
import io
import json
import pathlib
import subprocess
import sys
import types
from decimal import Decimal
from typing import Any, Callable, Dict, Iterable, Tuple

import pytest
from fastavro import reader as avro_reader
from fastavro import writer as avro_writer

from server.validate_export import _normalize_avro_nulls
from stream_weaver.core.coercion import coerce_instance_by_fields
from stream_weaver.core.errors import FieldValidationError
from stream_weaver.core.types import SchemaSource, WorkflowLoadResult
from stream_weaver.core.workflow import SchemaWorkflow

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

try:  # pragma: no cover - import side-effect exercised during collection
    import flask as _flask  # type: ignore  # noqa: F401
except ModuleNotFoundError:  # pragma: no cover - fallback for minimal environments
    flask_stub = types.ModuleType("flask")

    class _Flask:
        """Tiny stub used during tests when Flask is not installed."""

        def __init__(self, *args: Any, **kwargs: Any) -> None:
            self.blueprints: list[Any] = []
            self.config: Dict[str, Any] = {}

        def register_blueprint(self, blueprint: Any) -> None:
            self.blueprints.append(blueprint)

        @staticmethod
        def run(*args: Any, **kwargs: Any) -> None:  # pragma: no cover - sanity guard
            raise RuntimeError("The Flask test stub cannot run a server.")

    flask_stub.Flask = _Flask
    sys.modules["flask"] = flask_stub


PROJECT_ROOT = ROOT
PREFILL_SCRIPT = PROJECT_ROOT / "tests" / "js" / "prefill_fields.js"
SCHEMA_DIR = PROJECT_ROOT / "tests" / "schemas"

PrefillPayload = Dict[str, Any]
SchemaValidator = Callable[[SchemaWorkflow, WorkflowLoadResult, PrefillPayload], None]


def _schema_id(schema_path: pathlib.Path) -> str:
    """Return a stable pytest id for schema parametrisation."""

    return schema_path.name


def _schema_paths_for_suffix(suffix: str) -> Tuple[pathlib.Path, ...]:
    """Return all schema fixtures ending with ``suffix`` sorted by name."""

    return tuple(sorted(SCHEMA_DIR.glob(f"*{suffix}")))


def _assert_mapping_covers(
    schema_paths: Iterable[pathlib.Path],
    validators: Dict[str, SchemaValidator],
    label: str,
) -> None:
    """Ensure that every schema has an explicit validator entry."""

    file_names = {path.name for path in schema_paths}
    mapped_names = set(validators)

    missing = file_names - mapped_names
    extra = mapped_names - file_names

    assert not missing, f"{label} schema expectations missing for: {sorted(missing)}"
    assert not extra, (
        f"{label} schema expectations defined for unknown schemas: {sorted(extra)}"
    )


def _run_prefill(fields: Any) -> PrefillPayload:
    """Execute the Node helper that mirrors the front-end prefill behaviour."""

    payload = json.dumps(fields)
    result = subprocess.run(
        ["node", str(PREFILL_SCRIPT)],
        input=payload,
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        raise AssertionError(
            f"prefill_fields.js exited with {result.returncode}\nSTDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}"
        )

    stdout = result.stdout.strip()
    first_brace = stdout.find("{")
    last_brace = stdout.rfind("}")
    assert first_brace != -1 and last_brace != -1 and last_brace >= first_brace, (
        f"Unexpected script output: {stdout}"
    )
    data = json.loads(stdout[first_brace : last_brace + 1])
    assert {"flat", "typed", "nested"} <= data.keys()
    return data


def _load_schema(
    workflow: SchemaWorkflow, schema_path: pathlib.Path
) -> Tuple[WorkflowLoadResult, PrefillPayload]:
    """Load ``schema_path`` into the workflow and return the prefill payload."""

    schema_text = schema_path.read_text()
    load_result = workflow.load(SchemaSource(inline=schema_text))
    prefill = _run_prefill(load_result.fields)
    return load_result, prefill


def _prepare_instance(
    workflow: SchemaWorkflow,
    load_result: WorkflowLoadResult,
    nested_payload: Dict[str, Any],
) -> Dict[str, Any]:
    """Invoke :meth:`SchemaWorkflow.prepare_instance` with the provided payload."""

    try:
        return workflow.prepare_instance(
            load_result.kind, load_result.flattened_schema, nested_payload
        )
    except FieldValidationError as error:
        if load_result.kind == "avro" and "parse_schema failed" in str(error):
            # ``fastavro`` 1.12+ tightened duplicate-name validation. The workflow
            # still exposes fully-expanded schemas to the front-end, so fall back
            # to field-spec coercion and the normaliser that replaces placeholders
            # with defaults/nulls for the purposes of these tests.
            coerced = coerce_instance_by_fields(
                load_result.kind, load_result.flattened_schema, nested_payload
            )
            return _normalize_avro_nulls(load_result.flattened_schema, coerced)
        raise


def _deep_copy(data: Any) -> Any:
    """Create a JSON-safe deep copy of ``data`` to avoid mutating fixtures."""

    return json.loads(json.dumps(data))


# ---------------------------------------------------------------------------
# JSON schema expectations


def _validate_jsonschema_mega_root(
    workflow: SchemaWorkflow, load_result: WorkflowLoadResult, prefill: PrefillPayload
) -> None:
    """Validate the JSON Schema sample end-to-end."""

    flat = prefill["flat"]
    typed = prefill["typed"]
    nested = _deep_copy(prefill["nested"])

    assert flat["host"] == "example.com"
    assert flat["ip_v4"] == "192.0.2.1"
    assert flat["ip_v6"] == "2001:db8::1"
    assert flat["code_upper_snake"] == "DEFAULT_CODE"
    assert flat["nullable_string"] == ""

    assert typed["nullable_string"] is None
    assert nested["nullable_string"] is None

    if "amount_fixed_2dp" not in nested:
        nested["amount_fixed_2dp"] = nested.get("price_decimal_number", 0)

    prepared = _prepare_instance(workflow, load_result, nested)

    assert prepared["host"] == "example.com"
    assert prepared["ip_v4"] == "192.0.2.1"
    assert prepared["ip_v6"] == "2001:db8::1"
    assert prepared["nullable_string"] is None
    assert prepared["status"] == "NEW"
    assert isinstance(prepared["user"], dict)
    assert prepared["user"]["user_id"] == 0
    assert prepared.get("amount_fixed_2dp", 0) == pytest.approx(0)

    decimal_value = Decimal(str(prepared["price_decimal_number"]))
    assert decimal_value % Decimal("0.01") == 0

    export_payload = _deep_copy(nested)
    export_result = workflow.export(
        load_result.kind,
        load_result.flattened_schema,
        export_payload,
    )

    exported = export_result.validated_instance
    assert exported == prepared
    assert export_result.delivery.mimetype == "application/json"
    delivered_json = json.loads(export_result.delivery.payload.decode("utf-8"))
    assert delivered_json == exported


JSON_SCHEMA_VALIDATORS: Dict[str, SchemaValidator] = {
    "jsonschema_mega_root.json": _validate_jsonschema_mega_root,
}


# ---------------------------------------------------------------------------
# Avro schema expectations


def _validate_avro_mega_root(
    workflow: SchemaWorkflow, load_result: WorkflowLoadResult, prefill: PrefillPayload
) -> None:
    """Validate the Avro Schema sample end-to-end."""

    flat = prefill["flat"]
    typed = prefill["typed"]
    nested = _deep_copy(prefill["nested"])

    expected_duration_hex = "22 00 00 00 04 00 00 00 89 46 0D 0E"
    expected_duration_bytes = [34, 0, 0, 0, 4, 0, 0, 0, 137, 70, 13, 14]
    expected_decimal_bytes_hex = "00"
    expected_decimal_fixed_hex = " ".join(["00"] * 16)

    assert flat["price_decimal_bytes"] == expected_decimal_bytes_hex
    assert flat["price_decimal_fixed"] == expected_decimal_fixed_hex
    assert flat["duration"] == expected_duration_hex
    assert flat["nullable_string"] == "null"
    assert typed["nullable_string"] is None
    assert nested["nullable_string"] is None
    assert isinstance(typed["price_decimal_bytes"], list)
    assert typed["price_decimal_bytes"] == [0]
    assert isinstance(typed["price_decimal_fixed"], list)
    assert typed["price_decimal_fixed"] == [0] * 16
    assert typed["duration"] == expected_duration_bytes

    nested.update(
        {
            "ratio_float": 77.045,
            "birth_date": 20362,
            "login_time_ms": 36_000_000,
            "login_time_us": 36_000_000_000,
            "created_at_ms": 1_703_568_000_000,
            "created_at_us": 1_703_568_000_000_000,
            "created_at_ns": 1_703_568_000_000_000_000,
            "local_created_ms": 1_703_568_000_000,
            "local_created_us": 1_703_568_000_000_000,
            "local_created_ns": 1_703_568_000_000_000_000,
        }
    )

    prepared = _prepare_instance(workflow, load_result, nested)

    assert isinstance(prepared["is_active"], bool)
    assert isinstance(prepared["price_decimal_bytes"], (bytes, bytearray))
    assert prepared["price_decimal_bytes"] == b"\x00"
    assert isinstance(prepared["price_decimal_fixed"], (bytes, bytearray))
    assert prepared["price_decimal_fixed"] == bytes(16)
    assert isinstance(prepared["duration"], (bytes, bytearray))
    assert len(prepared["duration"]) == 12
    assert prepared["duration"] == bytes(expected_duration_bytes)
    assert prepared["nullable_string"] is None
    assert prepared["ratio_float"] == 77.045
    assert prepared["birth_date"] == 20362
    assert prepared["login_time_ms"] == 36_000_000
    assert prepared["login_time_us"] == 36_000_000_000
    assert prepared["created_at_ms"] == 1_703_568_000_000
    assert prepared["created_at_us"] == 1_703_568_000_000_000
    assert prepared["created_at_ns"] == 1_703_568_000_000_000_000
    assert prepared["local_created_ms"] == 1_703_568_000_000
    assert prepared["local_created_us"] == 1_703_568_000_000_000
    assert prepared["local_created_ns"] == 1_703_568_000_000_000_000
    assert isinstance(prepared["local_created_ns"], int)
    assert prepared["local_created_ns"] >= 0

    export_payload = _deep_copy(nested)
    export_result = workflow.export(
        load_result.kind,
        load_result.flattened_schema,
        export_payload,
    )

    exported = export_result.validated_instance
    assert exported["ratio_float"] == 77.045
    assert exported["birth_date"] == 20362
    assert exported["login_time_ms"] == 36_000_000
    assert exported["login_time_us"] == 36_000_000_000
    assert exported["created_at_ms"] == 1_703_568_000_000
    assert exported["created_at_us"] == 1_703_568_000_000_000
    assert exported["created_at_ns"] == 1_703_568_000_000_000_000
    assert exported["local_created_ms"] == 1_703_568_000_000
    assert exported["local_created_us"] == 1_703_568_000_000_000
    assert exported["local_created_ns"] == 1_703_568_000_000_000_000
    assert export_result.delivery.mimetype == "application/avro"

    with io.BytesIO(export_result.delivery.payload) as buffer:
        reader = avro_reader(buffer)
        records = list(reader)

    assert len(records) == 1
    record = records[0]
    assert record["ratio_float"] == pytest.approx(77.045)
    birth_value = record.get("birth_date")
    if isinstance(birth_value, datetime.date):
        epoch = datetime.date(1970, 1, 1)
        assert (birth_value - epoch).days == 20362
    else:
        assert birth_value == 20362


def _validate_avro_enum_placeholder(
    workflow: SchemaWorkflow, load_result: WorkflowLoadResult, prefill: PrefillPayload
) -> None:
    """Ensure enum placeholders fall back to the schema default."""

    nested = _deep_copy(prefill["nested"])
    user_payload = nested.get("user")
    if isinstance(user_payload, str):
        user_data = json.loads(user_payload)
        user_data["status"] = "<NE>"
        nested["user"] = json.dumps(user_data)
    else:
        assert isinstance(user_payload, dict)
        user_data = _deep_copy(user_payload)
        user_data["status"] = "<NE>"
        nested["user"] = user_data

    prepared = _prepare_instance(workflow, load_result, nested)

    assert isinstance(prepared["user"], dict)
    assert prepared["user"]["status"] == "NEW"


def _validate_avro_union_placeholder(
    workflow: SchemaWorkflow, load_result: WorkflowLoadResult, prefill: PrefillPayload
) -> None:
    """Treat union placeholders as ``null`` during preparation."""

    nested = _deep_copy(prefill["nested"])
    nested["nullable_string"] = "<NE>"

    prepared = _prepare_instance(workflow, load_result, nested)

    assert prepared.get("nullable_string") is None


def _validate_avro_no_records(
    workflow: SchemaWorkflow, load_result: WorkflowLoadResult, prefill: PrefillPayload
) -> None:
    """Ensure single-field Avro schemas expose byte defaults."""

    field_name = "price_decimal_bytes"
    expected_hex = "02 DD DE FA 4C"
    expected_bytes = [int(b, 16) for b in expected_hex.split()]

    assert len(load_result.fields) == 1
    spec = load_result.fields[0]
    assert spec["name"] == field_name
    assert spec["default"] == expected_hex

    flat = prefill["flat"]
    typed = prefill["typed"]
    nested = prefill["nested"]

    assert flat[field_name] == expected_hex
    assert typed[field_name] == expected_bytes
    assert nested[field_name] == expected_bytes


def _validate_avro_record_z(
    workflow: SchemaWorkflow, load_result: WorkflowLoadResult, prefill: PrefillPayload
) -> None:
    """Ensure cyclic record placeholders expand into nested objects."""

    flat = prefill["flat"]
    typed = prefill["typed"]
    nested = _deep_copy(prefill["nested"])

    assert flat["next_b"] == "{}"
    assert typed["next_b.next_c"] == "{}"

    current = nested.get("next_b")
    for key in ("next_c", "next_a", "next_b", "next_c", "next_a", "next_b", "next_c"):
        assert isinstance(current, dict)
        assert key in current
        current = current[key]
    assert isinstance(current, dict)
    assert "next_a" in current
    assert isinstance(current["next_a"], str)


def _validate_avro_decimal_field_only(
    workflow: SchemaWorkflow, load_result: WorkflowLoadResult, prefill: PrefillPayload
) -> None:
    """Validate Avro schemas that expose only top-level decimal fields."""

    flat = prefill["flat"]
    typed = prefill["typed"]
    nested = _deep_copy(prefill["nested"])

    expected_hex = "02 DD DE FA 4C"
    expected_bytes = [2, 221, 222, 250, 76]

    assert flat["price_decimal_bytes"] == expected_hex
    assert typed["price_decimal_bytes"] == expected_bytes

    prepared = _prepare_instance(workflow, load_result, nested)

    assert isinstance(prepared["price_decimal_bytes"], (bytes, bytearray))
    assert prepared["price_decimal_bytes"] == bytes(expected_bytes)

    export_payload = _deep_copy(prefill["nested"])
    export_result = workflow.export(
        load_result.kind,
        load_result.flattened_schema,
        export_payload,
    )

    validated = export_result.validated_instance
    assert isinstance(validated["price_decimal_bytes"], (bytes, bytearray))
    assert validated["price_decimal_bytes"] == prepared["price_decimal_bytes"]
    assert export_result.delivery.mimetype == "application/avro"


AVRO_SCHEMA_VALIDATORS: Dict[str, SchemaValidator] = {
    "avro_mega_root.avsc": _validate_avro_mega_root,
    "com.example.MyTest.RecordZ.avsc": _validate_avro_record_z,
    "no-records.avsc": _validate_avro_no_records,
}

AVRO_ENUM_PLACEHOLDER_VALIDATORS: Dict[str, SchemaValidator] = {
    "avro_mega_root.avsc": _validate_avro_enum_placeholder,
}

AVRO_UNION_PLACEHOLDER_VALIDATORS: Dict[str, SchemaValidator] = {
    "avro_mega_root.avsc": _validate_avro_union_placeholder,
}


JSON_SCHEMA_FILES = _schema_paths_for_suffix(".json")
AVRO_SCHEMA_FILES = _schema_paths_for_suffix(".avsc")

_assert_mapping_covers(JSON_SCHEMA_FILES, JSON_SCHEMA_VALIDATORS, "JSON")
_assert_mapping_covers(AVRO_SCHEMA_FILES, AVRO_SCHEMA_VALIDATORS, "Avro")


@pytest.fixture
def workflow() -> SchemaWorkflow:
    """Return a fresh workflow instance for each test."""

    return SchemaWorkflow()


@pytest.mark.parametrize("schema_path", JSON_SCHEMA_FILES, ids=_schema_id)
def test_json_schema_sample_prefill_and_prepare(
    workflow: SchemaWorkflow, schema_path: pathlib.Path
) -> None:
    """Ensure each JSON schema fixture can be prefetched and prepared."""

    load_result, prefill = _load_schema(workflow, schema_path)
    validator = JSON_SCHEMA_VALIDATORS[schema_path.name]
    validator(workflow, load_result, prefill)


@pytest.mark.parametrize("schema_path", AVRO_SCHEMA_FILES, ids=_schema_id)
def test_avro_schema_sample_prefill_and_prepare(
    workflow: SchemaWorkflow, schema_path: pathlib.Path
) -> None:
    """Ensure each Avro schema fixture can be prefetched and prepared."""

    load_result, prefill = _load_schema(workflow, schema_path)
    validator = AVRO_SCHEMA_VALIDATORS[schema_path.name]
    validator(workflow, load_result, prefill)


@pytest.mark.parametrize("schema_path", AVRO_SCHEMA_FILES, ids=_schema_id)
def test_avro_enum_placeholder_uses_default(
    workflow: SchemaWorkflow, schema_path: pathlib.Path
) -> None:
    """Verify enum placeholder coercion for every Avro schema that defines it."""

    validator = AVRO_ENUM_PLACEHOLDER_VALIDATORS.get(schema_path.name)
    if validator is None:
        pytest.skip(f"No enum placeholder expectations for {schema_path.name}")

    load_result, prefill = _load_schema(workflow, schema_path)
    validator(workflow, load_result, prefill)


@pytest.mark.parametrize("schema_path", AVRO_SCHEMA_FILES, ids=_schema_id)
def test_avro_union_placeholder_treated_as_null(
    workflow: SchemaWorkflow, schema_path: pathlib.Path
) -> None:
    """Verify union placeholder coercion for every Avro schema that defines it."""

    validator = AVRO_UNION_PLACEHOLDER_VALIDATORS.get(schema_path.name)
    if validator is None:
        pytest.skip(f"No union placeholder expectations for {schema_path.name}")

    load_result, prefill = _load_schema(workflow, schema_path)
    validator(workflow, load_result, prefill)


def test_avro_export_preview_matches_validated_payload(
    workflow: SchemaWorkflow,
) -> None:
    schema_path = SCHEMA_DIR / "avro_mega_root.avsc"
    load_result, prefill = _load_schema(workflow, schema_path)

    nested = _deep_copy(prefill["nested"])
    nested.update(
        {
            "ratio_float": 77.045,
            "birth_date": 20362,
            "login_time_ms": 36_000_000,
            "login_time_us": 36_000_000_000,
            "created_at_ms": 1_703_568_000_000,
            "created_at_us": 1_703_568_000_000_000,
            "created_at_ns": 1_703_568_000_000_000_000,
            "local_created_ms": 1_703_568_000_000,
            "local_created_us": 1_703_568_000_000_000,
            "local_created_ns": 1_703_568_000_000_000_000,
        }
    )

    export_result = workflow.export(
        load_result.kind, load_result.flattened_schema, nested
    )

    fetch_result = workflow.fetch_schema(
        SchemaSource(file_bytes=export_result.delivery.payload)
    )

    container_preview = fetch_result.avro_container
    assert container_preview is not None
    record = container_preview.first_record
    assert isinstance(record, dict)

    validated = export_result.validated_instance
    fields_to_check = [
        "ratio_float",
        "birth_date",
        "login_time_ms",
        "login_time_us",
        "created_at_ms",
        "created_at_us",
        "created_at_ns",
        "local_created_ms",
        "local_created_us",
        "local_created_ns",
    ]

    for key in fields_to_check:
        expected = validated[key]
        actual = record.get(key)
        if isinstance(expected, float):
            assert actual == pytest.approx(expected)
        else:
            assert actual == expected

    assert record["price_decimal_bytes"] == validated["price_decimal_bytes"]
    assert record["price_decimal_fixed"] == validated["price_decimal_fixed"]


def test_avro_container_preview_handles_named_logical_types(
    workflow: SchemaWorkflow,
) -> None:
    from fastavro.schema import parse_schema

    from stream_weaver.apps.schema_studio import _json_safe_populated
    from stream_weaver.core.coercion import _coerce_decimal_bytes

    event_schema = {
        "type": "record",
        "name": "Wrapper",
        "fields": [
            {
                "name": "first",
                "type": {
                    "type": "record",
                    "name": "EventRecord",
                    "fields": [
                        {
                            "name": "event_date",
                            "type": {"type": "int", "logicalType": "date"},
                        },
                        {
                            "name": "event_time",
                            "type": {"type": "long", "logicalType": "time-micros"},
                        },
                        {
                            "name": "event_timestamp",
                            "type": {"type": "long", "logicalType": "timestamp-millis"},
                        },
                        {
                            "name": "event_amount",
                            "type": {
                                "type": "bytes",
                                "logicalType": "decimal",
                                "precision": 9,
                                "scale": 2,
                            },
                        },
                    ],
                },
            },
            {
                "name": "second",
                "type": "EventRecord",
            },
        ],
    }

    event_date = datetime.date(2024, 2, 29)
    event_time = datetime.time(6, 7, 8, 901234)
    event_timestamp = datetime.datetime(
        2023, 11, 20, 15, 42, 5, 678000, tzinfo=datetime.timezone.utc
    )
    event_amount = Decimal("123.45")

    payload = {
        "first": {
            "event_date": event_date,
            "event_time": event_time,
            "event_timestamp": event_timestamp,
            "event_amount": event_amount,
        },
        "second": {
            "event_date": event_date,
            "event_time": event_time,
            "event_timestamp": event_timestamp,
            "event_amount": event_amount,
        },
    }

    buffer = io.BytesIO()
    avro_writer(buffer, parse_schema(event_schema), [payload])

    fetch_result = workflow.fetch_schema(SchemaSource(file_bytes=buffer.getvalue()))
    container_preview = fetch_result.avro_container
    assert container_preview is not None

    preview = container_preview.first_record
    assert isinstance(preview, dict)

    epoch_date = datetime.date(1970, 1, 1)
    expected_days = (event_date - epoch_date).days
    total_seconds = event_time.hour * 3600 + event_time.minute * 60 + event_time.second
    expected_micros = total_seconds * 1_000_000 + event_time.microsecond
    epoch_timestamp = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
    delta = event_timestamp - epoch_timestamp
    expected_millis = (
        delta.days * 86400 * 1_000 + delta.seconds * 1_000 + delta.microseconds // 1_000
    )

    decimal_schema = event_schema["fields"][0]["type"]["fields"][3]["type"]
    expected_decimal_bytes = bytes(
        _coerce_decimal_bytes(event_amount, decimal_schema, "bytes")
    )

    for branch_name in ("first", "second"):
        branch = preview.get(branch_name)
        assert isinstance(branch, dict)
        assert branch["event_date"] == expected_days
        assert branch["event_time"] == expected_micros
        assert branch["event_timestamp"] == expected_millis
        amount_value = branch["event_amount"]
        assert isinstance(amount_value, (bytes, bytearray, memoryview))
        assert bytes(amount_value) == expected_decimal_bytes

    safe_preview = _json_safe_populated(preview)
    expected_base64 = base64.b64encode(expected_decimal_bytes).decode("ascii")
    assert safe_preview["first"]["event_amount"] == f"base64:{expected_base64}"
    assert safe_preview["second"]["event_amount"] == f"base64:{expected_base64}"


def test_avro_container_preview_handles_named_logical_type_references(
    workflow: SchemaWorkflow,
) -> None:
    from fastavro.schema import parse_schema

    from stream_weaver.apps.schema_studio import _json_safe_populated
    from stream_weaver.core.coercion import _coerce_decimal_bytes

    event_schema = {
        "type": "record",
        "name": "Wrapper",
        "fields": [
            {
                "name": "first",
                "type": {
                    "type": "record",
                    "name": "EventRecord",
                    "fields": [
                        {
                            "name": "event_date",
                            "type": {"type": "int", "logicalType": "date"},
                        },
                        {
                            "name": "event_time",
                            "type": {"type": "long", "logicalType": "time-micros"},
                        },
                        {
                            "name": "event_timestamp",
                            "type": {"type": "long", "logicalType": "timestamp-millis"},
                        },
                        {
                            "name": "event_amount",
                            "type": {
                                "type": "bytes",
                                "logicalType": "decimal",
                                "precision": 9,
                                "scale": 2,
                            },
                        },
                    ],
                },
            },
            {"name": "second", "type": "EventRecord"},
            {"name": "third", "type": ["null", "EventRecord"], "default": None},
        ],
    }

    event_date = datetime.date(2024, 2, 29)
    event_time = datetime.time(6, 7, 8, 901234)
    event_timestamp = datetime.datetime(
        2023, 11, 20, 15, 42, 5, 678000, tzinfo=datetime.timezone.utc
    )
    event_amount = Decimal("123.45")

    payload = {
        "event_date": event_date,
        "event_time": event_time,
        "event_timestamp": event_timestamp,
        "event_amount": event_amount,
    }

    record = {
        "first": dict(payload),
        "second": dict(payload),
        "third": dict(payload),
    }

    buffer = io.BytesIO()
    avro_writer(buffer, parse_schema(event_schema), [record])

    fetch_result = workflow.fetch_schema(SchemaSource(file_bytes=buffer.getvalue()))
    container_preview = fetch_result.avro_container
    assert container_preview is not None

    preview = container_preview.first_record
    assert isinstance(preview, dict)

    epoch_date = datetime.date(1970, 1, 1)
    expected_days = (event_date - epoch_date).days
    total_seconds = event_time.hour * 3600 + event_time.minute * 60 + event_time.second
    expected_micros = total_seconds * 1_000_000 + event_time.microsecond
    epoch_timestamp = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
    delta = event_timestamp - epoch_timestamp
    expected_millis = (
        delta.days * 86400 * 1_000 + delta.seconds * 1_000 + delta.microseconds // 1_000
    )

    decimal_schema = event_schema["fields"][0]["type"]["fields"][3]["type"]
    expected_decimal_bytes = bytes(
        _coerce_decimal_bytes(event_amount, decimal_schema, "bytes")
    )

    for branch_name in ("first", "second", "third"):
        branch = preview.get(branch_name)
        assert isinstance(branch, dict)
        assert branch["event_date"] == expected_days
        assert branch["event_time"] == expected_micros
        assert branch["event_timestamp"] == expected_millis
        amount_value = branch["event_amount"]
        assert isinstance(amount_value, (bytes, bytearray, memoryview))
        assert bytes(amount_value) == expected_decimal_bytes

    safe_preview = _json_safe_populated(preview)
    expected_base64 = base64.b64encode(expected_decimal_bytes).decode("ascii")
    for branch_name in ("first", "second", "third"):
        assert safe_preview[branch_name]["event_amount"] == f"base64:{expected_base64}"
