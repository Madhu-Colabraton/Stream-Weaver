#!/usr/bin/env python3
"""Concatenate modular JS sources into the legacy static/app.js bundle."""

from __future__ import annotations

import json
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
MANIFEST_PATH = REPO_ROOT / "static" / "js" / "src" / "manifest.json"
OUTPUT_PATH = REPO_ROOT / "static" / "app.js"


def main() -> None:
    manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    output_lines = []

    for relative in manifest:
        chunk_path = MANIFEST_PATH.parent / relative
        if not chunk_path.exists():
            raise FileNotFoundError(f"Missing bundle segment: {chunk_path}")
        chunk = chunk_path.read_text(encoding="utf-8")
        if chunk and not chunk.endswith("\n"):
            chunk += "\n"
        output_lines.append(chunk)

    OUTPUT_PATH.write_text("".join(output_lines), encoding="utf-8")


if __name__ == "__main__":
    main()
