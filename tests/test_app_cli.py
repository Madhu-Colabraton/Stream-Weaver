import importlib.machinery
import runpy
import sys
import types
from pathlib import Path

import pytest

if "confluent_kafka" not in sys.modules:
    confluent_stub = types.ModuleType("confluent_kafka")
    confluent_stub.__spec__ = importlib.machinery.ModuleSpec(
        "confluent_kafka", loader=None, is_package=True
    )
    confluent_stub.__path__ = []
    schema_registry_stub = types.ModuleType("confluent_kafka.schema_registry")
    schema_registry_stub.__spec__ = importlib.machinery.ModuleSpec(
        "confluent_kafka.schema_registry", loader=None, is_package=True
    )
    schema_registry_stub.__path__ = []
    schema_registry_stub.SchemaRegistryClient = type(
        "SchemaRegistryClient",
        (),
        {},
    )
    error_stub = types.ModuleType("confluent_kafka.schema_registry.error")
    error_stub.__spec__ = importlib.machinery.ModuleSpec(
        "confluent_kafka.schema_registry.error", loader=None
    )
    error_stub.SchemaRegistryError = type("SchemaRegistryError", (Exception,), {})
    confluent_stub.schema_registry = schema_registry_stub
    sys.modules["confluent_kafka"] = confluent_stub
    sys.modules["confluent_kafka.schema_registry"] = schema_registry_stub
    sys.modules["confluent_kafka.schema_registry.error"] = error_stub

import stream_weaver


class DummyApp:
    def __init__(self) -> None:
        self.config = {}
        self.run_calls = []

    def run(self, **kwargs):
        self.run_calls.append(kwargs)


def test_cli_passes_schema_cache_dir(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    recorded_configs = []

    def fake_create_app(config=None, *, enable=None):
        recorded_configs.append(config)
        return DummyApp()

    monkeypatch.setattr(stream_weaver, "create_app", fake_create_app)

    script = Path(__file__).resolve().parents[1] / "app.py"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            str(script),
            "--schema-cache-dir",
            str(tmp_path),
            "--port",
            "4321",
        ],
    )

    runpy.run_path(str(script), run_name="__main__")

    assert len(recorded_configs) >= 2
    assert recorded_configs[1] == {"SCHEMA_CACHE_DIR": str(tmp_path)}
