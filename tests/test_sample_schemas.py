import json
import pathlib
import subprocess
import sys
from decimal import Decimal

import pytest


ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


from stream_weaver.core.types import SchemaSource
from stream_weaver.core.workflow import SchemaWorkflow


PROJECT_ROOT = ROOT
PREFILL_SCRIPT = PROJECT_ROOT / "tests" / "js" / "prefill_fields.js"
SCHEMA_DIR = PROJECT_ROOT / "tests" / "schemas"


def _run_prefill(fields):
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
    data = json.loads(stdout[first_brace:last_brace + 1])
    assert {"flat", "typed", "nested"} <= data.keys()
    return data


@pytest.fixture
def workflow():
    return SchemaWorkflow()


def test_json_schema_sample_prefill_and_prepare(workflow):
    schema_text = (SCHEMA_DIR / "jsonschema_mega_root.json").read_text()
    load_result = workflow.load(SchemaSource(inline=schema_text))

    prefill = _run_prefill(load_result.fields)
    flat = prefill["flat"]
    typed = prefill["typed"]
    nested = prefill["nested"]

    assert flat["host"] == "example.com"
    assert flat["ip_v4"] == "192.0.2.1"
    assert flat["ip_v6"] == "2001:db8::1"
    assert flat["code_upper_snake"] == "DEFAULT_CODE"
    assert flat["nullable_string"] == ""

    assert typed["nullable_string"] is None
    assert nested["nullable_string"] is None

    if "amount_fixed_2dp" not in nested:
        nested["amount_fixed_2dp"] = nested.get("price_decimal_number", 0)

    prepared = workflow.prepare_instance(load_result.kind, load_result.flattened_schema, nested)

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


def test_avro_schema_sample_prefill_and_prepare(workflow):
    schema_text = (SCHEMA_DIR / "avro_mega_root.avsc").read_text()
    load_result = workflow.load(SchemaSource(inline=schema_text))

    prefill = _run_prefill(load_result.fields)
    flat = prefill["flat"]
    typed = prefill["typed"]
    nested = prefill["nested"]

    expected_duration_hex = "22 00 00 00 04 00 00 00 89 46 0D 0E"
    expected_duration_bytes = [34, 0, 0, 0, 4, 0, 0, 0, 137, 70, 13, 14]

    assert flat["price_decimal_bytes"] == "0.00"
    assert flat["price_decimal_fixed"] == "0.00"
    assert flat["duration"] == expected_duration_hex
    assert typed["nullable_string"] is None
    assert isinstance(typed["price_decimal_bytes"], str)
    assert typed["price_decimal_bytes"] == "0.00"
    assert typed["price_decimal_fixed"] == "0.00"
    assert typed["duration"] == expected_duration_bytes

    prepared = workflow.prepare_instance(load_result.kind, load_result.flattened_schema, nested)

    assert isinstance(prepared["is_active"], bool)
    assert isinstance(prepared["price_decimal_bytes"], (bytes, bytearray))
    assert prepared["price_decimal_bytes"] == b"\x00"
    assert isinstance(prepared["price_decimal_fixed"], (bytes, bytearray))
    assert len(prepared["price_decimal_fixed"]) == 16
    assert isinstance(prepared["duration"], (bytes, bytearray))
    assert len(prepared["duration"]) == 12
    assert prepared["duration"] == bytes(expected_duration_bytes)
    assert prepared["nullable_string"] is None
    assert isinstance(prepared["local_created_ns"], int)
    assert prepared["local_created_ns"] >= 0


def test_avro_enum_placeholder_uses_default(workflow):
    schema_text = (SCHEMA_DIR / "avro_mega_root.avsc").read_text()
    load_result = workflow.load(SchemaSource(inline=schema_text))

    prefill = _run_prefill(load_result.fields)
    nested = json.loads(json.dumps(prefill["nested"]))
    user_payload = nested.get("user")
    assert isinstance(user_payload, str)
    user_data = json.loads(user_payload)
    user_data["status"] = "<NE>"
    nested["user"] = json.dumps(user_data)

    prepared = workflow.prepare_instance(
        load_result.kind, load_result.flattened_schema, nested
    )

    assert isinstance(prepared["user"], dict)
    assert prepared["user"]["status"] == "NEW"


def test_avro_union_placeholder_treated_as_null(workflow):
    schema_text = (SCHEMA_DIR / "avro_mega_root.avsc").read_text()
    load_result = workflow.load(SchemaSource(inline=schema_text))

    prefill = _run_prefill(load_result.fields)
    nested = json.loads(json.dumps(prefill["nested"]))
    nested["nullable_string"] = "<NE>"

    prepared = workflow.prepare_instance(
        load_result.kind, load_result.flattened_schema, nested
    )

    assert prepared.get("nullable_string") is None
