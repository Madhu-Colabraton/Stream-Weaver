"""WSGI entry point for Stream-Weaver."""

from __future__ import annotations

from stream_weaver import create_app


def main() -> None:
    import argparse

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
    options = parser.parse_args()

    config = {}
    if options.schema_cache_dir:
        config["SCHEMA_CACHE_DIR"] = options.schema_cache_dir

    app = create_app(config=config or None)
    app.config["HTTP_DEBUG_ENABLED"] = bool(options.http_debug)
    app.run(debug=True, use_reloader=False, port=options.port)


if __name__ != "__main__":
    app = create_app()
else:
    main()
