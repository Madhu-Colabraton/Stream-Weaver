# server/validate_export.py
import traceback
from jsonschema import Draft202012Validator, Draft7Validator, exceptions as js_exc
from fastavro.schema import parse_schema
from fastavro.validation import validate as avro_validate

def validate_and_render_export(kind: str, schema, instance):
    if kind == "json":
        _validate_json_instance(schema, instance)
    else:
        _validate_avro_instance(schema, instance)

def _validate_json_instance(schema, instance):
    try:
        Draft202012Validator(schema).validate(instance)
        return
    except js_exc.SchemaError:
        Draft7Validator(schema).validate(instance)
        return
    except js_exc.ValidationError as e:
        path = "/".join(str(p) for p in e.path)
        where = path or "$"
        raise ValueError(f"JSON validation error at '{where}': {e.message}")

def _validate_avro_instance(schema, instance):
    try:
        parsed = parse_schema(schema)
    except Exception:
        import traceback
        raise ValueError(
            "Avro validation error: parse_schema failed\n" + traceback.format_exc()
        )
    try:
        # 👇 Correct argument order: datum first, then schema
        avro_validate(instance, parsed)
    except Exception:
        import traceback
        raise ValueError(
            "Avro validation error: validate() failed\n" + traceback.format_exc()
        )
