"""Entrypoint for the packaged `etl-control-plane` command.

    etl-control-plane                      # serve on :8000
    etl-control-plane --openapi > api.json # dump the schema for client generation

The dump path exists because the UI's client types are generated from OpenAPI
(blueprint §13). Generating them from a running server would make a build step
depend on a deployment being up.
"""

from __future__ import annotations

import argparse
import json
import sys
from typing import Optional, Sequence

from control_plane.app import Settings, build_services, create_app
from control_plane.routers import all_routers


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="etl-control-plane", description="Control-plane API")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument(
        "--openapi", action="store_true", help="print the OpenAPI schema and exit"
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    arguments = build_parser().parse_args(argv)
    settings = Settings.from_environment()
    app = create_app(settings, all_routers(build_services(settings)))

    if arguments.openapi:
        json.dump(app.openapi(), sys.stdout, indent=2, sort_keys=True)
        sys.stdout.write("\n")
        return 0

    import uvicorn  # pragma: no cover - process entrypoint

    uvicorn.run(app, host=arguments.host, port=arguments.port)  # pragma: no cover
    return 0  # pragma: no cover


if __name__ == "__main__":
    sys.exit(main())
