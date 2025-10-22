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
    created_apps = []

    def fake_create_app(config=None, *, enable=None):
        recorded_configs.append(config)
        app = DummyApp()
        created_apps.append(app)
        return app

    monkeypatch.setattr(stream_weaver, "create_app", fake_create_app)
    monkeypatch.setattr("time.sleep", lambda *_: None)

    script = Path(__file__).resolve().parents[1] / "app.py"
    client_properties = tmp_path / "client.properties"
    client_properties.write_text("test=true")
    monkeypatch.setattr(
        sys,
        "argv",
        [
            str(script),
            "--schema-cache-dir",
            str(tmp_path),
            "--client-properties",
            str(client_properties),
            "--port",
            "4321",
        ],
    )

    runpy.run_path(str(script), run_name="__main__")

    assert recorded_configs == [{"SCHEMA_CACHE_DIR": str(tmp_path)}]
    assert created_apps
    assert created_apps[0].config["HTTP_DEBUG_ENABLED"] is False
    assert created_apps[0].run_calls == [
        {"debug": True, "use_reloader": False, "port": 4321}
    ]


def test_cli_rebinds_workflow_session_store(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from importlib import import_module

    kafka_producer = import_module("stream_weaver.apps.kafka_producer")
    kafka_consumer = import_module("stream_weaver.apps.kafka_consumer")
    kafka_registry_schema_viewer = import_module(
        "stream_weaver.apps.kafka_registry_schema_viewer"
    )
    registry_module = import_module("stream_weaver.apps.registry")

    original_store = registry_module.SESSION_STORE

    # Import blueprints before running the CLI to ensure their globals are bound.
    original_cache_dir = original_store.schema_cache_dir
    assert kafka_producer.workflow.session_store.schema_cache_dir == original_cache_dir
    assert kafka_consumer.workflow.session_store.schema_cache_dir == original_cache_dir
    assert (
        kafka_registry_schema_viewer.workflow.session_store.schema_cache_dir
        == original_cache_dir
    )

    script = Path(__file__).resolve().parents[1] / "app.py"
    client_properties = tmp_path / "client.properties"
    client_properties.write_text("test=true")
    argv = [
        str(script),
        "--schema-cache-dir",
        str(tmp_path / "schemas"),
        "--client-properties",
        str(client_properties),
    ]

    new_store = None

    def fake_run(self, **kwargs):
        # Prevent the development server from blocking the test run.
        return None

    monkeypatch.setattr("flask.app.Flask.run", fake_run)
    monkeypatch.setattr("time.sleep", lambda *_: None)
    monkeypatch.setattr(sys, "argv", argv)

    try:
        runpy.run_path(str(script), run_name="__main__")
        new_store = registry_module.SESSION_STORE

        expected_dir = (tmp_path / "schemas").resolve()
        assert kafka_producer.workflow.session_store.schema_cache_dir == expected_dir
        assert kafka_consumer.workflow.session_store.schema_cache_dir == expected_dir
        assert (
            kafka_registry_schema_viewer.workflow.session_store.schema_cache_dir
            == expected_dir
        )
        assert kafka_producer.SESSION_STORE is new_store
        assert kafka_consumer.SESSION_STORE is new_store
        assert kafka_registry_schema_viewer.SESSION_STORE is new_store
    finally:
        registry_module.SESSION_STORE = original_store
        kafka_producer.bind_session_store(original_store)
        kafka_consumer.bind_session_store(original_store)
        kafka_registry_schema_viewer.bind_session_store(original_store)
        if new_store is not None and new_store is not original_store:
            new_store.shutdown()


def test_cli_requires_client_properties(monkeypatch: pytest.MonkeyPatch) -> None:
    script = Path(__file__).resolve().parents[1] / "app.py"
    monkeypatch.setattr(sys, "argv", [str(script)])

    with pytest.raises(SystemExit) as excinfo:
        runpy.run_path(str(script), run_name="__main__")

    assert excinfo.value.code != 0
