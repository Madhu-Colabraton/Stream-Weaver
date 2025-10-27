from __future__ import annotations

from pathlib import Path

import importlib


class _DummyBlueprint:
    def __init__(self, name: str) -> None:
        self.name = name

    def register(self, app, options):  # pragma: no cover - simple stub
        return None


def test_create_app_builds_frontend_bundle(monkeypatch):
    module = importlib.import_module("stream_weaver")
    bundle_path = Path(module.BASE_DIR, "static", "app.js")

    if bundle_path.exists():
        bundle_path.unlink()

    monkeypatch.setattr(module, "_BUNDLE_BUILT", False, raising=False)
    monkeypatch.setattr(
        "stream_weaver.apps.load_blueprint", lambda name: _DummyBlueprint(name)
    )

    module.create_app(enable={"landing"})

    assert bundle_path.exists(), "create_app should build the front-end bundle"
