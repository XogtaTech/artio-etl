"""Runs: serve manifests to the UI, and ingest them from the engine.

Reads are open to the UI; the write is not. Run history is the record of what
touched production, so ingestion requires the engine's token and is refused
outright when none is configured — an open write endpoint is not a sensible
default, and a silently-open one is worse.

An ingested manifest is validated against `schemas/run-manifest.schema.json`,
the same file the engine builds against. A manifest the API cannot serve back
faithfully should never have been accepted.
"""

from __future__ import annotations

import json
from functools import lru_cache
from pathlib import Path
from typing import Any, Dict, Optional

from fastapi import APIRouter, Header, HTTPException, Query, status

from control_plane.models import RunPage
from control_plane.stores import Services

REPOSITORY_ROOT = Path(__file__).resolve().parents[5]
MANIFEST_SCHEMA = REPOSITORY_ROOT / "schemas/run-manifest.schema.json"


@lru_cache(maxsize=1)
def manifest_validator():
    """Compiled once; the schema does not change while the process runs."""
    from jsonschema import Draft202012Validator

    return Draft202012Validator(json.loads(MANIFEST_SCHEMA.read_text(encoding="utf-8")))


def manifest_errors(manifest: Dict[str, Any]) -> list:
    return [
        {"path": "/" + "/".join(str(part) for part in error.absolute_path), "message": error.message}
        for error in manifest_validator().iter_errors(manifest)
    ]


def build(services: Services) -> APIRouter:
    router = APIRouter(prefix="/runs", tags=["runs"])

    @router.get("", response_model=RunPage, summary="Filter and page run manifests")
    def list_runs(
        pipeline: Optional[str] = Query(default=None),
        status_filter: Optional[str] = Query(default=None, alias="status"),
        limit: int = Query(default=20, ge=1, le=100),
        cursor: Optional[str] = Query(default=None),
    ) -> RunPage:
        runs, next_cursor = services.runs.page(pipeline, status_filter, limit, cursor)
        return RunPage(runs=runs, nextCursor=next_cursor)

    @router.get("/{run_id}", summary="Fetch one run manifest")
    def read_run(run_id: str) -> Dict[str, Any]:
        manifest = services.runs.get(run_id)
        if manifest is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, detail="No run {!r}.".format(run_id))
        return manifest

    @router.post(
        "",
        status_code=status.HTTP_201_CREATED,
        summary="Ingest a run manifest (engine only)",
        responses={
            401: {"description": "Missing or wrong engine token"},
            503: {"description": "Ingestion is not configured"},
            422: {"description": "Not a valid run manifest"},
        },
    )
    def ingest_run(
        manifest: Dict[str, Any],
        authorization: Optional[str] = Header(default=None),
    ) -> Dict[str, Any]:
        if not services.engine_token:
            raise HTTPException(
                status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Manifest ingestion is not configured; set the engine token.",
            )
        presented = (authorization or "").removeprefix("Bearer ").strip()
        if presented != services.engine_token:
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, detail="Engine authentication failed.")

        errors = manifest_errors(manifest)
        if errors:
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail={"message": "Not a valid run manifest.", "errors": errors},
            )

        # Ingestion is idempotent on run ID: the engine emits a `running`
        # manifest and then a final one for the same run, and a crash may repeat
        # either.
        return services.runs.put(manifest)

    return router
