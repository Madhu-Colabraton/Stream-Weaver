from __future__ import annotations

import subprocess
import sys
from pathlib import Path


def _bundle_static_assets() -> None:
    repo_root = Path(__file__).resolve().parent.parent
    bundler = repo_root / "build" / "js_bundle.py"
    if not bundler.exists():
        return

    subprocess.run([sys.executable, str(bundler)], check=True)


def pytest_configure(config):  # type: ignore[override]
    _bundle_static_assets()
