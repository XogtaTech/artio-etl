"""Entrypoint for the packaged `etl-engine` command (blueprint row 24).

    etl-engine validate --file pipelines/customer.json
    etl-engine plan     --file pipelines/customer.json
    etl-engine dry-run  --file pipelines/customer.json --fixtures fixtures/customer
    etl-engine run      --pipeline pipelines/customer.json --ref main \
                        --parameters-file /run/artio-orchestra/parameters.json

One generic application runs every pipeline (docs/SPEC.md §6): fetch → validate
→ plan → execute → manifest. No per-pipeline code exists anywhere, which is the
whole point — a new pipeline is a JSON document, not a deployment.

This module stays a launcher. Argument parsing and command composition live in
`cli`, so `python -m etl_engine.main` and the installed console script behave
identically and both are importable in tests without a subprocess.
"""

from __future__ import annotations

import sys
from typing import Optional, Sequence

from etl_engine.cli import main as run_cli


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Run a command and return its exit code."""
    return run_cli(argv)


if __name__ == "__main__":
    sys.exit(main())
