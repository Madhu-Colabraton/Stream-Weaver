from pathlib import Path
from io import BytesIO
import json
import zipfile

from flask import Flask, request, jsonify, render_template, send_file
from collections import OrderedDict

# ----- third-party -----
from fastavro import writer as avro_writer, reader as avro_reader
from fastavro.schema import parse_schema

# ----- project modules -----
from server.utils import fetch_text_limit
from server.schema_detect import detect_schema_kind_or_fail
from server.schema_ref import flatten_refs_or_fail
from server.schema_normalize import normalize_to_ordered_ast
from server.field_spec import build_json_field_specs, build_avro_field_specs
from server.validate_export import validate_and_render_export

# -------------------- app config --------------------
BASE_DIR = Path(__file__).resolve().parent
app = Flask(
    __name__,
    static_folder=str(BASE_DIR / "static"),
    template_folder=str(BASE_DIR / "templates"),
    static_url_path="/static",
)

MAX_BYTES = 300 * 1024  # 300 KB schema cap


@app.get("/")
def index():
    return render_template("index.html")


@app.post("/api/load")
def api_load():
    """
    Accept either:
      - multipart/form-data with 'file' (<=300KB)
      - JSON body: {"url": "https://..."}
    Then: fetch -> parse (ordered) -> detect -> flatten (≤3 passes) -> AST -> ordered field specs
    """
    try:
        raw = None

        # file upload
        if request.content_type and "multipart/form-data" in request.content_type:
            f = request.files.get("file")
            if not f or f.filename == "":
                return jsonify(error="No file provided."), 400
            data_bytes = f.read()
            if len(data_bytes) > MAX_BYTES:
                return jsonify(error="Schema size exceeds 300KB limit."), 413
            raw = data_bytes.decode("utf-8", errors="strict")

        else:
            # url fetch
            payload = request.get_json(force=True, silent=True) or {}
            url = (payload.get("url") or "").strip()
            if not url:
                return jsonify(error="Provide a file or a URL."), 400
            raw = fetch_text_limit(url, max_bytes=MAX_BYTES)

        # parse with ordering preserved
        try:
            doc = json.loads(raw, object_pairs_hook=OrderedDict)
        except json.JSONDecodeError as e:
            return jsonify(error=f"Schema is not valid JSON: {e}"), 400

        # detect json vs avro, then flatten $ref / named types
        kind = detect_schema_kind_or_fail(doc)          # 'json' | 'avro'
        flat = flatten_refs_or_fail(doc, kind)

        # build ordered AST + ordered field specs
        ast = normalize_to_ordered_ast(flat, kind)
        if kind == "json":
            fields = build_json_field_specs(flat)
        else:
            fields = build_avro_field_specs(flat)

        return jsonify({
            "kind": kind,
            "ast": ast,
            "flattened_schema": flat,
            "fields": fields
        }), 200

    except Exception as e:
        # These are load-time issues (file/url/schema). Show message only; no debug zip.
        return jsonify(error=f"{type(e).__name__}: {e}"), 400


@app.post("/api/export")
def api_export():
    """
    Success:
      - kind=json  -> export.json (application/json)
      - kind=avro  -> export.avro (application/avro)  [OCF with schema + record]

    On field-related validation failure:
      - 400 JSON: {error: "..."} (NO debug zip, focus stays client-side)

    On unexpected/non-field failures (e.g., writer/IO):
      - return export_debug.zip (application/zip) with inputs + error context.
    """
    try:
        payload = request.get_json(force=True, silent=False)
        kind = payload.get("kind")
        schema = payload.get("flattened_schema")
        instance = payload.get("instance")

        if kind not in ("json", "avro"):
            return jsonify(error="Invalid 'kind'. Must be 'json' or 'avro'."), 400

        # Defensive server-side coercion (belt & suspenders)
        instance = _coerce_instance_by_fields(kind, schema, instance)

        # Field/data validation (treat failures as field errors → JSON 400)
        try:
            instance = validate_and_render_export(kind, schema, instance)
        except Exception as e:
            # Field-level error: just return 400 JSON (no debug zip)
            msg = str(e) or "Validation failed"
            return jsonify(error=msg), 400

        # Success path
        if kind == "json":
            buf = BytesIO()
            buf.write(json.dumps(instance, indent=2, ensure_ascii=False).encode("utf-8"))
            buf.seek(0)
            return send_file(buf, mimetype="application/json",
                             as_attachment=True, download_name="export.json")

        # kind == "avro" → write a standard Avro OCF (.avro)
        try:
            parsed = parse_schema(schema)
            buf = BytesIO()
            avro_writer(buf, parsed, [instance])  # writer does not validate; already validated above
            buf.seek(0)
            return send_file(buf, mimetype="application/avro",
                             as_attachment=True, download_name="export.avro")
        except Exception as werr:
            # Non-field failure (e.g., writer/IO) → provide debug zip
            return _build_debug_zip_response(kind, schema, instance, f"Writer error: {type(werr).__name__}: {werr}")

    except Exception as e:
        # Unexpected error building response → provide debug zip
        return _build_debug_zip_response(
            payload.get("kind") if isinstance(payload, dict) else "json",
            payload.get("flattened_schema") if isinstance(payload, dict) else {},
            payload.get("instance") if isinstance(payload, dict) else {},
            f"{type(e).__name__}: {e}"
        )


# -------------------- helpers --------------------
def _coerce_instance_by_fields(kind, schema, instance):
    """
    Defensive server-side type coercion using our ordered field specs.
    Keeps enums as strings; turns ints/longs/floats/bools into real types; arrays/maps minimal.
    """
    fields = build_json_field_specs(schema) if kind == "json" else build_avro_field_specs(schema)
    by_name = {f["name"]: f for f in fields}

    out = {}
    for k, v in instance.items():
        spec = by_name.get(k)
        out[k] = _coerce_value(v, spec)
    return out

def _coerce_value(value, spec):
    if not spec:
        return value
    t = str(spec.get("type", "")).lower()
    allow_null = bool(spec.get("nullable")) or t == "null"

    if value is None:
        if allow_null:
            return None
        value = ""

    if isinstance(value, str):
        stripped = value.strip()
        if allow_null and (stripped == "" or stripped.lower() == "null"):
            return None
        value = stripped

    if t == "null":
        return None

    # aliases for containers
    if t == "list":
        t = "array"
    if t in ("dictionary", "dict"):
        t = "map"

    if spec.get("enum"):
        return str(value)

    # NEW: Avro fixed -> bytes of exact size
    if t == "fixed" and isinstance(spec.get("size"), int) and spec["size"] > 0:
        s = "" if value is None else str(value)
        # ensure exact length; pad or trim deterministically
        if len(s) < spec["size"]:
            s = s + ("x" * (spec["size"] - len(s)))
        elif len(s) > spec["size"]:
            s = s[:spec["size"]]
        # convert to bytes (latin-1 preserves byte values 0-255)
        return s.encode("latin1", errors="ignore")

    if t in ("integer", "int", "long"):
        try: return int(value)
        except Exception: return 0
    if t in ("number", "float", "double", "decimal"):
        try: return float(value)
        except Exception: return 0.0
    if t in ("boolean",):
        if isinstance(value, bool): return value
        return str(value).lower() == "true"
    if t in ("array",):
        return value if isinstance(value, list) else []
    if t in ("object", "map"):
        return value if isinstance(value, dict) else {}
    s = str(value)
    return s if s != "" else (spec.get("name") or "val")

def _build_debug_zip_response(kind, schema, instance, error_text: str):
    """
    Return export_debug.zip with:
      - schema.avsc
      - instance.json
      - error.txt (full message)
    Only used for non-field failures.
    """
    zbuf = BytesIO()
    with zipfile.ZipFile(zbuf, "w", compression=zipfile.ZIP_DEFLATED) as z:
        z.writestr("schema.avsc", json.dumps(schema, indent=2, ensure_ascii=False))
        z.writestr("instance.json", json.dumps(instance, indent=2, ensure_ascii=False))
        z.writestr("error.txt", error_text)

    zbuf.seek(0)
    resp = send_file(zbuf, mimetype="application/zip",
                     as_attachment=True, download_name="export_debug.zip")
    resp.headers["X-Validation-Error"] = (error_text.splitlines()[0])[:512]
    return resp


if __name__ == "__main__":
    app.run(debug=True, use_reloader=False)

