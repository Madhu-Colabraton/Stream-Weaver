"""WSGI entry point for Stream-Weaver."""

from __future__ import annotations
from build.js_bundle import build_bundle
from stream_weaver import create_app
from stream_weaver.core.sw_server_core import (
    initialize_backend,
    setup_global_shutdown_handler,
)
import argparse
import pathlib
import time
import sys

def parse_args():
    parser = argparse.ArgumentParser(
        description="Stream-weaver command line parser utility"
    )
    parser.add_argument(
        "-d",
        "--debug",
        dest="debug",
        action="store_true",
        default=True,
        help="Enable debug mode",
    )
    parser.add_argument(
        "--no-debug",
        dest="debug",
        action="store_false",
        help="Disable debug mode",
    )
    parser.add_argument(
        "-g", "--http-debug", action="store_true", help="Enable HTTP debug logs"
    )
    parser.add_argument(
        "-p",
        "--port",
        metavar="PORT",
        default=5000,
        type=int,
        help="Port to bind the development server (default: 5000).",
    )
    parser.add_argument(
        "-c",
        "--cache-dir",
        "--schema-cache-dir",
        dest="cache_dir",
        metavar="CACHE_DIR",
        help="Path to cache directory",
    )
    parser.add_argument(
        "-P",
        "--client-properties",
        metavar="CLIENT_PROPERTIES",
        help="Path to client properties file",
        required=True,
    )
    args = parser.parse_args()
    return args

def check_required_modules():
    required_modules = [
        'confluent_kafka',
        'flask',
        'json',
        'dataclasses',
        'typing',
        'os',
        'glob',
        'signal',
        'sys',
        'atexit',
        'argparse',
        're',
        'time',
        'collections'
    ]
    missing_modules = []
   
    for module in required_modules:
        try:
            __import__(module)
        except ImportError:
            missing_modules.append(module)
    if missing_modules:
        print(f"❌ Missing required modules: {missing_modules}")
        print("Please install with: pip install " + " ".join(missing_modules))
        sys.exit(2)
    return

def main() -> None:

    args = parse_args()
    check_required_modules()
    http_debug = args.http_debug
    debug_mode = args.debug
    port = args.port

    try:
        print(f"Initializing Backend .......... ")
        start = time.perf_counter()
        build_bundle()
        setup_global_shutdown_handler()
        initialize_backend(args.client_properties, args.cache_dir)
        end = time.perf_counter()
        print(f"✅ Backend initialized successfully ... in {end - start:.6f} seconds")
    except Exception as e:
        print(f"❌ Backend initialization failed: {e}")
        sys.exit(2)

    try:
        # Start Flask or your application ...... here .....
        print("🚀 Application running. Press CTRL-C to shutdown gracefully.")

        app = create_app()
        app.config["HTTP_DEBUG_ENABLED"] = http_debug
        app.run(debug=debug_mode, use_reloader=False, port=port)

    except KeyboardInterrupt:
        print("\n KeyboardInterrupt received")
    finally:
        print("\n Application exiting....")

if __name__ != "__main__":
    app = create_app()
else:
    main()
