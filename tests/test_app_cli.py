import runpy
import sys
from pathlib import Path

import pytest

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
