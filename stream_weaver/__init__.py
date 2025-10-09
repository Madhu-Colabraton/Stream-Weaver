"""Factory for assembling the Stream-Weaver Flask application."""

from __future__ import annotations

from pathlib import Path
from typing import Iterable, Optional

from flask import Flask, current_app

BASE_DIR = Path(__file__).resolve().parent.parent


def create_app(
    config: Optional[dict] = None, *, enable: Optional[Iterable[str]] = None
) -> Flask:
    from .apps import (
        kafka_consumer,
        kafka_producer,
        kafka_registry_schema_viewer,
        landing,
        schema_studio,
    )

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

    @app.context_processor
    def inject_http_debug_flag():
        return {
            "http_debug_enabled": bool(current_app.config.get("HTTP_DEBUG_ENABLED"))
        }

    # Always expose the landing page so users can discover enabled apps.
    app.register_blueprint(landing)

    blueprints = {
        "schema_studio": schema_studio,
        "kafka_registry_schema_viewer": kafka_registry_schema_viewer,
        "kafka_producer": kafka_producer,
        "kafka_consumer": kafka_consumer,
    }

    enabled = set(enable) if enable else set(blueprints.keys())
    for name, blueprint in blueprints.items():
        if name in enabled:
            app.register_blueprint(blueprint)

    return app


__all__ = ["create_app"]
