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
    confluent_stub.Producer = type("Producer", (), {})

    admin_stub = types.ModuleType("confluent_kafka.admin")
    admin_stub.__spec__ = importlib.machinery.ModuleSpec(
        "confluent_kafka.admin", loader=None, is_package=True
    )
    admin_stub.__path__ = []

    class DummyAdminClient:
        def __init__(self, *_args, **_kwargs):
            pass

        def list_topics(self, timeout=None):  # pragma: no cover - test stub
            return None

    class DummyClusterMetadata:
        pass

    admin_stub.AdminClient = DummyAdminClient
    admin_stub.ClusterMetadata = DummyClusterMetadata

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
    confluent_stub.admin = admin_stub
    sys.modules["confluent_kafka"] = confluent_stub
    sys.modules["confluent_kafka.admin"] = admin_stub
    sys.modules["confluent_kafka.schema_registry"] = schema_registry_stub
    sys.modules["confluent_kafka.schema_registry.error"] = error_stub

import stream_weaver


class DummyApp:
    def __init__(self) -> None:
        self.config = {}
        self.run_calls = []

    def run(self, **kwargs):
        self.run_calls.append(kwargs)


def test_cli_initializes_backend_with_cache_dir(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    created_apps = []
    initializer_calls = []

    def fake_create_app(config=None, *, enable=None):
        app = DummyApp()
        created_apps.append(app)
        return app

    monkeypatch.setattr(stream_weaver, "create_app", fake_create_app)
    monkeypatch.setattr(
        "stream_weaver.core.sw_server_core.setup_global_shutdown_handler",
        lambda: None,
    )
    monkeypatch.setattr(
        "stream_weaver.core.sw_server_core.initialize_backend",
        lambda props, cache: initializer_calls.append((props, cache)),
    )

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

    assert initializer_calls == [
        (str(client_properties.resolve()), str(tmp_path.resolve()))
    ]
    assert created_apps
    assert created_apps[0].config["HTTP_DEBUG_ENABLED"] is False
    assert created_apps[0].run_calls == [
        {"debug": True, "use_reloader": False, "port": 4321}
    ]


def test_cli_initialization_failure(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    script = Path(__file__).resolve().parents[1] / "app.py"
    client_properties = tmp_path / "client.properties"
    client_properties.write_text("test=true")

    def crash_initializer(*_):
        raise RuntimeError("boom")

    monkeypatch.setattr(
        "stream_weaver.core.sw_server_core.setup_global_shutdown_handler",
        lambda: None,
    )
    monkeypatch.setattr(
        "stream_weaver.core.sw_server_core.initialize_backend",
        crash_initializer,
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            str(script),
            "--client-properties",
            str(client_properties),
        ],
    )

    with pytest.raises(SystemExit) as excinfo:
        runpy.run_path(str(script), run_name="__main__")

    assert excinfo.value.code != 0


def test_cli_requires_client_properties(monkeypatch: pytest.MonkeyPatch) -> None:
    script = Path(__file__).resolve().parents[1] / "app.py"
    monkeypatch.setattr(sys, "argv", [str(script)])

    with pytest.raises(SystemExit) as excinfo:
        runpy.run_path(str(script), run_name="__main__")

    assert excinfo.value.code != 0
