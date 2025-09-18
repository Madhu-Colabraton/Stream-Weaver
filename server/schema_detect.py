from collections import OrderedDict

JSON_HINT_KEYS = {
    "$schema", "properties", "required", "definitions", "$ref",
    "allOf", "anyOf", "oneOf", "if", "then", "else", "patternProperties"
}

def detect_schema_kind_or_fail(data: OrderedDict) -> str:
    """
    Start assuming JSON Schema, but only if *real* JSON-Schema signals are present.
    Avoid treating plain 'type' as JSON-Schema (Avro has 'type' too).
    """
    jsonish = _looks_like_json_schema(data)
    avroish  = _looks_like_avro(data)

    if jsonish and not avroish:
        return "json"
    if avroish and not jsonish:
        return "avro"
    if jsonish and avroish:
        sa = _strict_avro(data)
        sj = _strict_json_schema(data)
        if sa and not sj:
            return "avro"
        if sj and not sa:
            return "json"
        if sa:
            return "avro"
        raise ValueError("Mixed schema detected: contains both JSON Schema and Avro indicators.")

    if _strict_json_schema(data):
        return "json"
    if _strict_avro(data):
        return "avro"

    raise ValueError("Unrecognized schema: does not conform to JSON Schema or Avro.")

def _looks_like_json_schema(obj) -> bool:
    if not isinstance(obj, dict):
        return False
    if any(k in obj for k in JSON_HINT_KEYS):
        return True
    return (obj.get("type") == "object" and "properties" in obj)

def _looks_like_avro(obj) -> bool:
    return isinstance(obj, dict) and (obj.get("type") == "record" and isinstance(obj.get("fields"), list))

def _strict_json_schema(obj) -> bool:
    if not isinstance(obj, dict):
        return False
    if "$schema" in obj:
        return True
    if obj.get("type") == "object" and "properties" in obj:
        return True
    if any(k in obj for k in ("$ref", "allOf", "anyOf", "oneOf", "patternProperties")):
        return True
    return False

def _strict_avro(obj) -> bool:
    if not isinstance(obj, dict):
        return False
    if obj.get("type") != "record" or not isinstance(obj.get("fields"), list):
        return False
    for f in obj["fields"]:
        if not isinstance(f, dict) or "name" not in f or "type" not in f:
            return False
    return True

