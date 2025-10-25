"""WSGI entry point for Stream-Weaver."""

from __future__ import annotations

from stream_weaver import create_app


def main() -> None:
    import argparse
    import pathlib

    from stream_weaver.core.sw_server_core import (
        initialize_backend,
        setup_global_shutdown_handler,
    )

    parser = argparse.ArgumentParser(description="Run the Stream-Weaver server.")
    parser.add_argument(
        "--port",
        "-p",
        type=int,
        default=5000,
        help="Port to bind the development server (default: 5000).",
    )
    parser.add_argument(
        "--http-debug",
        action="store_true",
        help="Enable the HTTP debug pane across all applications.",
    )
    parser.add_argument(
        "--schema-cache-dir",
        type=str,
        help="Directory used to cache downloaded schemas.",
    )
    parser.add_argument(
        "--client-properties",
        "-c",
        required=True,
        type=pathlib.Path,
        help="Path to the client properties file required for startup.",
    )
    options = parser.parse_args()

    schema_cache_dir = None
    if options.schema_cache_dir:
        schema_cache_dir = pathlib.Path(options.schema_cache_dir).expanduser().resolve()

    setup_global_shutdown_handler()

    try:
        initialize_backend(
            str(options.client_properties.expanduser().resolve()),
            str(schema_cache_dir) if schema_cache_dir is not None else "",
        )
    except Exception as exc:  # pragma: no cover - defensive fail-fast
        parser.error(str(exc))

    app = create_app()
    app.config["HTTP_DEBUG_ENABLED"] = bool(options.http_debug)
    app.run(debug=True, use_reloader=False, port=options.port)


if __name__ != "__main__":
    app = create_app()
else:
    main()
