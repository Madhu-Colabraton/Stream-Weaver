import pathlib
import sys

import pytest

from server.avro_schema import dedupe_named_types

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def test_conflicting_named_type_error_includes_definitions() -> None:
    schema = {
        "type": "record",
        "name": "Container",
        "fields": [
            {
                "name": "first",
                "type": {
                    "type": "record",
                    "name": "Datetime",
                    "fields": [],
                    "doc": "from-first",
                },
            },
            {
                "name": "second",
                "type": {
                    "type": "record",
                    "name": "Datetime",
                    "fields": [],
                    "doc": "from-second",
                },
            },
        ],
    }

    with pytest.raises(
        ValueError, match="Conflicting Avro named type definition: Datetime"
    ) as excinfo:
        dedupe_named_types(schema)

    message = str(excinfo.value)
    assert "Conflicting Avro named type definition: Datetime" in message
    assert '"doc": "from-first"' in message
    assert '"doc": "from-second"' in message


def test_cyclic_named_types_do_not_raise_conflict() -> None:
    schema = {
        "doc": "Record A which starts the cyclic dependency.",
        "fields": [
            {"name": "name", "type": "string"},
            {
                "name": "next_b",
                "type": [
                    "null",
                    {
                        "doc": "Record B which is part of the cyclic dependency.",
                        "fields": [
                            {"name": "description", "type": "string"},
                            {
                                "name": "next_c",
                                "type": [
                                    "null",
                                    {
                                        "doc": "Record C which closes the cyclic dependency.",
                                        "fields": [
                                            {"name": "label", "type": "string"},
                                            {
                                                "name": "next_a",
                                                "type": ["null", "RecordA"],
                                            },
                                        ],
                                        "name": "RecordC",
                                        "type": "record",
                                    },
                                ],
                            },
                        ],
                        "name": "RecordB",
                        "type": "record",
                    },
                ],
            },
        ],
        "name": "RecordA",
        "namespace": "com.example.MyTest",
        "type": "record",
    }

    try:
        result = dedupe_named_types(schema)
    except ValueError as exc:  # pragma: no cover - exercised in assertion failure
        pytest.fail(f"Unexpected conflict when deduping cyclic schema: {exc}")

    nested = result["fields"][1]["type"][1]["fields"][1]["type"][1]["fields"][1][
        "type"
    ][1]
    assert nested == "RecordA"


def test_cyclic_named_types_with_fully_qualified_references() -> None:
    schema = {
        "doc": "Record A which starts the cyclic dependency.",
        "fields": [
            {"name": "name", "type": "string"},
            {
                "name": "next_b",
                "type": [
                    "null",
                    {
                        "doc": "Record B which is part of the cyclic dependency.",
                        "fields": [
                            {"name": "description", "type": "string"},
                            {
                                "name": "next_c",
                                "type": [
                                    "null",
                                    {
                                        "doc": "Record C which closes the cyclic dependency.",
                                        "fields": [
                                            {"name": "label", "type": "string"},
                                            {
                                                "name": "next_a",
                                                "type": [
                                                    "null",
                                                    {
                                                        "doc": "Record A which starts the cyclic dependency.",
                                                        "fields": [
                                                            {
                                                                "name": "name",
                                                                "type": "string",
                                                            },
                                                            {
                                                                "name": "next_b",
                                                                "type": [
                                                                    "null",
                                                                    "com.example.MyTest.RecordB",
                                                                ],
                                                            },
                                                        ],
                                                        "name": "RecordA",
                                                        "type": "record",
                                                    },
                                                ],
                                            },
                                        ],
                                        "name": "RecordC",
                                        "type": "record",
                                    },
                                ],
                            },
                        ],
                        "name": "RecordB",
                        "type": "record",
                    },
                ],
            },
        ],
        "name": "RecordA",
        "namespace": "com.example.MyTest",
        "type": "record",
    }

    try:
        result = dedupe_named_types(schema)
    except ValueError as exc:  # pragma: no cover - exercised in assertion failure
        pytest.fail(
            "Unexpected conflict when deduping cyclic schema with fully qualified references: "
            f"{exc}"
        )

    nested = result["fields"][1]["type"][1]["fields"][1]["type"][1]["fields"][1][
        "type"
    ][1]
    assert nested == "com.example.MyTest.RecordA"
