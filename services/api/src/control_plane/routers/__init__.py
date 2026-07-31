"""HTTP routers, one module per resource (blueprint §13).

`all_routers` is what `create_app` mounts under `/v1`. Keeping the list here
rather than in the factory means a router is added in one place, and a test can
still build an app with a subset by passing routers itself.

Connections, discovery, pipelines and runs land in row 26.
"""

from typing import List

from fastapi import APIRouter


def all_routers() -> List[APIRouter]:
    return []


__all__ = ["all_routers"]
