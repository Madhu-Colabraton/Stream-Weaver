"""WSGI entry point for Stream-Weaver."""
from __future__ import annotations

from stream_weaver import create_app

app = create_app()


if __name__ == "__main__":
    app.run(debug=True, use_reloader=False)
