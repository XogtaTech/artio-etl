"""Constants and fixtures shared across the router tests."""

from __future__ import annotations

import json
from pathlib import Path

REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
EXAMPLES = REPOSITORY_ROOT / "examples"
ENGINE_TOKEN = "engine-token-for-tests"


def load_example(name: str = "customer_dim_load") -> dict:
    return json.loads((EXAMPLES / "{}.pipeline.json".format(name)).read_text())
