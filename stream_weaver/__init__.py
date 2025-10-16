"""Factory for assembling the Stream-Weaver Flask application."""

from __future__ import annotations

import atexit
import sys
from pathlib import Path
from typing import Iterable, Optional

from flask import Flask, current_app

from .apps import BLUEPRINT_NAMES, load_blueprint
from .apps import registry as registry_module

BASE_DIR = Path(__file__).resolve().parent.parent


def create_app(
    config: Optional[dict] = None, *, enable: Optional[Iterable[str]] = None
) -> Flask:
    app = Flask(
        __name__,
        static_folder=str(BASE_DIR / "static"),
        template_folder=str(BASE_DIR / "templates"),
        static_url_path="/static",
    )

    app.config.setdefault("HTTP_DEBUG_ENABLED", False)
    if config:
        app.config.update(config)
    app.config["HTTP_DEBUG_ENABLED"] = bool(app.config.get("HTTP_DEBUG_ENABLED"))

    if registry_module._SCHEMA_REGISTRY_CLIENT_CLS is None:
        raise RuntimeError(registry_module._CONFLUENT_MISSING_MESSAGE)

    schema_cache_dir = app.config.get("SCHEMA_CACHE_DIR")
    store = registry_module.SESSION_STORE
    if schema_cache_dir is not None:
        desired_path = Path(schema_cache_dir)
        if store.schema_cache_dir != desired_path.resolve():
            store = registry_module.SchemaRegistrySessionStore(
                schema_cache_dir=desired_path
            )
            registry_module.SESSION_STORE = store
            atexit.register(store.shutdown)

    store.prepare_runtime()

    _rebind_session_store(store)

    @app.context_processor
    def inject_http_debug_flag():
        return {
            "http_debug_enabled": bool(current_app.config.get("HTTP_DEBUG_ENABLED"))
        }

    # Always expose the landing page so users can discover enabled apps.
    app.register_blueprint(load_blueprint("landing"))

    available = {
        name: module_name
        for name, module_name in BLUEPRINT_NAMES.items()
        if name != "landing"
    }

    enabled = set(enable) if enable else set(available.keys())
    for name, module_name in available.items():
        if name not in enabled:
            continue
        app.register_blueprint(load_blueprint(module_name))

    return app


__all__ = ["create_app"]


def _rebind_session_store(
    store: registry_module.SchemaRegistrySessionProtocol,
) -> None:
    module_names = (
        "stream_weaver.apps.kafka_producer",
        "stream_weaver.apps.kafka_consumer",
        "stream_weaver.apps.kafka_registry_schema_viewer",
    )

    for module_name in module_names:
        module = sys.modules.get(module_name)
        if module is None:
            continue
        rebind = getattr(module, "bind_session_store", None)
        if callable(rebind):
            rebind(store)
