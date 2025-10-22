"""WSGI entry point for Stream-Weaver."""

from __future__ import annotations

from stream_weaver import create_app


def main() -> None:
    import argparse
    import pathlib
    import time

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

    config = {}
    if options.schema_cache_dir:
        config["SCHEMA_CACHE_DIR"] = options.schema_cache_dir

    client_properties_path = options.client_properties
    try:
        client_properties_path.read_text()
    except OSError as exc:
        parser.error(f"Unable to read client properties file: {exc}")

    time.sleep(10)

    app = create_app(config=config or None)
    app.config["HTTP_DEBUG_ENABLED"] = bool(options.http_debug)
    app.run(debug=True, use_reloader=False, port=options.port)


if __name__ != "__main__":
    app = create_app()
else:
    main()
