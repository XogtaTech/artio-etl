"""Connections: named targets a pipeline refers to, and the secrets behind them.

The credential path is one-way. Properties go in on create and on rotation and
are handed to the secret store; a response carries the property *names* and a
redacted target, never a value and never anything that resolves to one. That is
what lets the pipeline repository stay free of credentials — a pipeline names a
connection and nothing more.
"""

from __future__ import annotations

from typing import List

from fastapi import APIRouter, HTTPException, Response, status

from control_plane.models import ConnectionIn, ConnectionOut, ConnectionUpdate
from control_plane.stores import ConnectionRecord, Services


def to_out(services: Services, record: ConnectionRecord) -> ConnectionOut:
    names = services.connections.property_names(record.name)
    return ConnectionOut(
        name=record.name,
        kind=record.kind,
        description=record.description,
        target=record.target,
        driver=record.driver,
        propertyNames=list(names),
        hasCredentials=bool(names),
    )


def build(services: Services) -> APIRouter:
    router = APIRouter(prefix="/connections", tags=["connections"])

    @router.get("", response_model=List[ConnectionOut], summary="List connections")
    def list_connections() -> List[ConnectionOut]:
        return [to_out(services, record) for record in services.connections.list()]

    @router.post(
        "",
        response_model=ConnectionOut,
        status_code=status.HTTP_201_CREATED,
        summary="Create a connection and store its secret",
    )
    def create_connection(payload: ConnectionIn) -> ConnectionOut:
        if services.connections.get(payload.name) is not None:
            raise HTTPException(
                status.HTTP_409_CONFLICT,
                detail="Connection {!r} already exists.".format(payload.name),
            )
        record = services.connections.create(
            ConnectionRecord(
                name=payload.name,
                kind=payload.kind,
                url=payload.url,
                driver=payload.driver,
                description=payload.description,
            ),
            payload.properties,
        )
        return to_out(services, record)

    @router.get("/{name}", response_model=ConnectionOut, summary="Read one connection")
    def read_connection(name: str) -> ConnectionOut:
        record = services.connections.get(name)
        if record is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, detail="No connection {!r}.".format(name))
        return to_out(services, record)

    @router.put(
        "/{name}",
        response_model=ConnectionOut,
        summary="Update metadata, rotate the secret, or both",
    )
    def update_connection(name: str, payload: ConnectionUpdate) -> ConnectionOut:
        if services.connections.get(name) is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, detail="No connection {!r}.".format(name))
        changes = payload.model_dump(exclude_none=True, exclude={"properties"})
        record = services.connections.update(name, changes, payload.properties)
        return to_out(services, record)

    @router.delete(
        "/{name}",
        status_code=status.HTTP_204_NO_CONTENT,
        summary="Delete a connection no pipeline references",
    )
    def delete_connection(name: str) -> Response:
        if services.connections.get(name) is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, detail="No connection {!r}.".format(name))

        # A pipeline that names a deleted connection fails at run time with a
        # connection error, long after the delete looked successful — so the
        # references are checked here instead.
        referents = sorted(
            record.path
            for record in services.pipelines.list("main")
            for block in record.document.get("pipeline", {}).get("blocks", ())
            if block.get("source", {}).get("connection") == name
        )
        if referents:
            raise HTTPException(
                status.HTTP_409_CONFLICT,
                detail="Connection {!r} is still used by: {}.".format(name, ", ".join(referents)),
            )

        services.connections.delete(name)
        return Response(status_code=status.HTTP_204_NO_CONTENT)

    return router
