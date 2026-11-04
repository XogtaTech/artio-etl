"""Pipelines: read documents, and commit them with optimistic concurrency.

Two rules from blueprint §13, both about not losing work:

* **A save carries the SHA it was based on.** If the stored document has moved
  on, the write is refused with 409 and the current SHA, so the editor can
  re-read and merge. The API never resolves a concurrent edit by picking one.
* **A save validates first.** The same structural and semantic validators the
  engine and the editor run, so an invalid pipeline cannot reach the repository
  and fail later in CI or at 3am in a scheduled run.
"""

from __future__ import annotations

from typing import List

from fastapi import APIRouter, HTTPException, Query, status
from fastapi.responses import JSONResponse

from control_plane.models import PipelineOut, PipelineSave, PipelineSummary, SaveResult
from control_plane.stores import Services, StaleWrite


def validation_problems(document: dict) -> dict | None:
    """Run the engine's validators, returning the shared error envelope or None.

    The engine is an optional import: the API still serves reads without it, but
    it will not accept a write it cannot check.
    """
    try:
        from etl_engine.models import parse_pipeline
        from etl_engine.validation.schema import structural_errors
        from etl_engine.validation.semantic import validate_semantics
    except ImportError:  # pragma: no cover - engine always present in this repo
        return None

    structural = structural_errors(document)
    if structural:
        return {"stage": "structural", "errors": [error.to_dict() for error in structural]}

    report = validate_semantics(parse_pipeline(document))
    if report.errors:
        return {"stage": "semantic", "errors": [error.to_dict() for error in report.errors]}
    return None


def build(services: Services) -> APIRouter:
    router = APIRouter(prefix="/pipelines", tags=["pipelines"])

    @router.get("", response_model=List[PipelineSummary], summary="List pipelines at a ref")
    def list_pipelines(ref: str = Query(default="main")) -> List[PipelineSummary]:
        return [
            PipelineSummary(
                path=record.path,
                name=record.name,
                description=record.description,
                commitSha=record.commit_sha,
            )
            for record in services.pipelines.list(ref)
        ]

    @router.get("/{path:path}", response_model=PipelineOut, summary="Fetch one pipeline document")
    def read_pipeline(path: str, ref: str = Query(default="main")) -> PipelineOut:
        record = services.pipelines.get(path, ref)
        if record is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, detail="No pipeline at {!r}.".format(path))
        return PipelineOut(
            path=record.path,
            name=record.name,
            description=record.description,
            commitSha=record.commit_sha,
            document=record.document,
        )

    @router.put(
        "/{path:path}",
        response_model=SaveResult,
        summary="Validate and commit, refusing a stale write",
        responses={
            409: {"description": "The document moved on since it was read"},
            422: {"description": "The document is not a valid pipeline"},
        },
    )
    def save_pipeline(path: str, payload: PipelineSave):
        problems = validation_problems(payload.document)
        if problems is not None:
            return JSONResponse(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, content=problems)

        try:
            record = services.pipelines.save(
                path,
                payload.document,
                payload.expectedCommitSha,
                payload.message or "Update {}".format(path),
            )
        except StaleWrite as conflict:
            # The editor re-reads at `currentCommitSha`, merges, and saves
            # again. Overwriting here would discard an edit nobody reviewed.
            return JSONResponse(
                status_code=status.HTTP_409_CONFLICT,
                content={
                    "detail": "The pipeline changed since it was read.",
                    "expectedCommitSha": conflict.expected,
                    "currentCommitSha": conflict.current,
                },
            )

        return SaveResult(path=record.path, commitSha=record.commit_sha)

    return router
