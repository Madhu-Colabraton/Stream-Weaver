"""Utilities for building debug payloads."""

from __future__ import annotations

import json
import zipfile
from io import BytesIO
from typing import Any, Dict, Tuple


def build_debug_zip_bytes(
    kind: str, schema: Dict[str, Any], instance: Dict[str, Any], error_text: str
) -> Tuple[bytes, str]:
    """Return a zip archive containing schema, instance, and error text."""

    buf = BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(
            "schema.avsc", json.dumps(schema, indent=2, ensure_ascii=False)
        )
        archive.writestr(
            "instance.json", json.dumps(instance, indent=2, ensure_ascii=False)
        )
        archive.writestr("error.txt", error_text)

    buf.seek(0)
    first_line = (error_text.splitlines() or [error_text])[0][:512]
    return buf.getvalue(), first_line
