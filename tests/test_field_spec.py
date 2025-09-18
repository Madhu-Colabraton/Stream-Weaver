from collections import OrderedDict
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from server.field_spec import build_json_field_specs


def test_json_field_specs_include_common_facets():
    schema = OrderedDict(
        [
            ("type", "object"),
            (
                "properties",
                OrderedDict(
                    [
                        (
                            "username",
                            OrderedDict(
                                [
                                    ("type", "string"),
                                    ("minLength", 3),
                                    ("maxLength", 10),
                                    ("format", "email"),
                                ]
                            ),
                        ),
                        (
                            "age",
                            OrderedDict(
                                [
                                    ("type", ["null", "integer"]),
                                    ("minimum", 0),
                                    ("maximum", 120),
                                ]
                            ),
                        ),
                        (
                            "score",
                            OrderedDict(
                                [
                                    ("type", "number"),
                                    ("exclusiveMinimum", 0),
                                    ("exclusiveMaximum", 1),
                                ]
                            ),
                        ),
                        (
                            "luckyNumber",
                            OrderedDict(
                                [
                                    ("type", "integer"),
                                    (
                                        "anyOf",
                                        [
                                            OrderedDict([("minimum", 5)]),
                                            OrderedDict([("maximum", 99)]),
                                        ],
                                    ),
                                ]
                            ),
                        ),
                    ]
                ),
            ),
            ("required", ["username", "age"]),
        ]
    )

    fields = build_json_field_specs(schema)
    by_name = {f["name"]: f for f in fields}

    username = by_name["username"]
    assert username["minLength"] == 3
    assert username["maxLength"] == 10
    assert username["format"] == "email"

    age = by_name["age"]
    assert age["minimum"] == 0
    assert age["maximum"] == 120
    assert age["nullable"] is True

    score = by_name["score"]
    assert score["exclusiveMinimum"] == 0
    assert score["exclusiveMaximum"] == 1

    lucky = by_name["luckyNumber"]
    assert lucky["minimum"] == 5
    assert lucky["maximum"] == 99
