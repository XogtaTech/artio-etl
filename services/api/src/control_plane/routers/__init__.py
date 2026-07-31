"""HTTP routers, one module per resource (blueprint §13).

`all_routers` is what `create_app` mounts under `/v1`. Each router is built
against a `Services` container rather than reaching for module state, so a test
composes an app with its own stores and no global to reset between cases.
"""

from typing import List, Optional

from fastapi import APIRouter

from control_plane.routers import connections, discoveries, pipelines, runs
from control_plane.stores import Services


def all_routers(services: Optional[Services] = None) -> List[APIRouter]:
    services = services or Services()
    return [
        connections.build(services),
        discoveries.build(services),
        pipelines.build(services),
        runs.build(services),
    ]


__all__ = ["all_routers"]
