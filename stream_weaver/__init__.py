"""Factory for assembling the Stream-Weaver Flask application."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Iterable, Optional

from flask import Flask, current_app

from .apps import BLUEPRINT_NAMES, load_blueprint

BASE_DIR = Path(__file__).resolve().parent.parent
_BUNDLE_BUILT = False
_LOGGER = logging.getLogger(__name__)


def _ensure_frontend_bundle() -> None:
    """Compile the aggregated front-end bundle if it is missing."""

    global _BUNDLE_BUILT

    if _BUNDLE_BUILT:
        return

    try:
        from build.js_bundle import build_bundle
    except Exception as exc:  # pragma: no cover - defensive fallback
        _LOGGER.warning("Unable to import front-end bundler: %s", exc)
        _BUNDLE_BUILT = True
        return

    try:
        build_bundle()
    except Exception as exc:  # pragma: no cover - defensive fallback
        _LOGGER.warning("Failed to build front-end bundle: %s", exc)
    else:
        _BUNDLE_BUILT = True


def create_app(
    config: Optional[dict] = None, *, enable: Optional[Iterable[str]] = None
) -> Flask:
    _ensure_frontend_bundle()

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
