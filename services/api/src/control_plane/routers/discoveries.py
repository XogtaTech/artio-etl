"""Schema discovery: resolve the columns a source block would produce.

Asynchronous by necessity (blueprint §13): discovery starts a Spark driver, and
driver startup exceeds any reasonable request budget. So a POST enqueues and
returns 202 with an id, and the editor polls.

The runner is a port. With none configured, a job fails immediately saying so —
an endpoint that returned invented columns would be far worse than one that
admits it cannot answer, because those columns would be committed into a
pipeline as if they were real.
"""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, Response, status

from control_plane.models import DiscoveredColumn, DiscoveryIn, DiscoveryOut
from control_plane.stores import DiscoveryJob, Services


def to_out(job: DiscoveryJob) -> DiscoveryOut:
    return DiscoveryOut(
        id=job.id,
        status=job.status,
        connection=job.connection,
        columns=(
            [DiscoveredColumn(**column) for column in job.columns] if job.columns is not None else None
        ),
        error=job.error,
    )


def build(services: Services) -> APIRouter:
    router = APIRouter(prefix="/discoveries", tags=["discovery"])

    @router.post(
        "",
        response_model=DiscoveryOut,
        status_code=status.HTTP_202_ACCEPTED,
        summary="Enqueue a schema discovery",
    )
    def enqueue(payload: DiscoveryIn, response: Response) -> DiscoveryOut:
        if services.connections.get(payload.connection) is None:
            raise HTTPException(
                status.HTTP_404_NOT_FOUND,
                detail="No connection {!r}.".format(payload.connection),
            )
        job = services.discoveries.enqueue(payload.connection, payload.source)
        # Where to poll, whether the runner finished inline or not.
        response.headers["Location"] = "/v1/discoveries/{}".format(job.id)
        return to_out(job)

    @router.get("/{job_id}", response_model=DiscoveryOut, summary="Read a discovery's state")
    def read(job_id: str) -> DiscoveryOut:
        job = services.discoveries.get(job_id)
        if job is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, detail="No discovery {!r}.".format(job_id))
        return to_out(job)

    return router
