"""WSGI entry point for Stream-Weaver."""
from __future__ import annotations

from stream_weaver import create_app

app = create_app()


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Run the Stream-Weaver server.")
    parser.add_argument(
        "--port",
        "-p",
        type=int,
        default=5000,
        help="Port to bind the development server (default: 5000).",
    )
    options = parser.parse_args()

    app.run(debug=True, use_reloader=False, port=options.port)
