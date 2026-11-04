"""FastAPI application factory (blueprint row 25, §13).

The API mediates everything around a run and executes none of it: connections
and their secrets, schema discovery, pipeline reads and saves, and the run
manifests the engine emits. Scheduling belongs to Raaga; execution belongs to
the engine.

Two decisions are visible in this file:

* **The app is built by a factory, not created at import.** Settings arrive as
  an argument, so a test builds an app with fixtures wired in without
  monkeypatching module state, and a deployment builds one from the environment.
* **OpenAPI is a published artifact.** The UI's client types are generated from
  it (§13), so the schema is versioned, served, and dumpable from the command
  line — not an incidental by-product of the running server.

Routers for connections, discovery, pipelines and runs arrive in row 26; this
module owns the shape they plug into.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional

from fastapi import APIRouter, FastAPI
from fastapi.responses import JSONResponse

API_PREFIX = "/v1"
API_VERSION = "1.0"
TITLE = "ETL control plane"

DESCRIPTION = (
    "Connections, schema discovery, pipeline documents and run manifests for the "
    "pipeline editor. Pipelines are executed by the engine, not here."
)


@dataclass(frozen=True)
class Settings:
    """Deployment configuration, supplied by the caller that builds the app."""

    #: Origins allowed to call the API from a browser. Empty means same-origin
    #: only, which is the correct default for a deployment that serves the UI
    #: from the same host.
    cors_origins: tuple = ()
    #: Repository the pipeline documents live in, for the pipelines router.
    bitbucket_workspace: Optional[str] = None
    bitbucket_repository: Optional[str] = None
    #: Set by tests and local development; never in a deployment.
    docs_enabled: bool = True
    #: Directory of pipeline documents the in-memory repository is seeded from.
    #: A deployment points the repository at Bitbucket instead.
    pipelines_directory: Optional[str] = None
    #: Shared secret the engine presents when posting a run manifest. Ingestion
    #: is refused while it is unset.
    engine_token: Optional[str] = None

    @staticmethod
    def from_environment(environ: Optional[Dict[str, str]] = None) -> "Settings":
        import os

        environ = environ if environ is not None else dict(os.environ)
        origins = environ.get("CONTROL_PLANE_CORS_ORIGINS", "")
        return Settings(
            cors_origins=tuple(part.strip() for part in origins.split(",") if part.strip()),
            bitbucket_workspace=environ.get("BITBUCKET_WORKSPACE"),
            bitbucket_repository=environ.get("BITBUCKET_REPOSITORY"),
            docs_enabled=environ.get("CONTROL_PLANE_DOCS", "1") != "0",
            pipelines_directory=environ.get("CONTROL_PLANE_PIPELINES"),
            engine_token=environ.get("CONTROL_PLANE_ENGINE_TOKEN"),
        )


def build_services(settings: Settings):
    """Assemble the stores the routers depend on.

    Development runs against the pipelines directory and in-memory stores; a
    deployment substitutes a Bitbucket repository and a vault-backed secret
    store without a router changing.
    """
    from pathlib import Path

    from control_plane.stores import InMemoryPipelineRepository, Services

    directory = settings.pipelines_directory or str(
        Path(__file__).resolve().parents[4] / "examples"
    )
    repository = (
        InMemoryPipelineRepository.from_directory(Path(directory))
        if Path(directory).is_dir()
        else InMemoryPipelineRepository()
    )
    return Services(pipelines=repository, engine_token=settings.engine_token)


def health_router() -> APIRouter:
    """Liveness and readiness, outside the versioned prefix.

    A probe endpoint is not part of the API contract the UI codes against, so it
    does not live under `/v1` and does not move when the contract versions.
    """
    router = APIRouter(tags=["health"])

    @router.get("/health", summary="Liveness probe")
    def health() -> Dict[str, str]:
        return {"status": "ok", "apiVersion": API_VERSION}

    return router


def create_app(
    settings: Optional[Settings] = None,
    routers: Optional[List[APIRouter]] = None,
) -> FastAPI:
    """Build the application. Routers are injected so tests compose subsets."""
    settings = settings or Settings()
    app = FastAPI(
        title=TITLE,
        description=DESCRIPTION,
        version=API_VERSION,
        docs_url="/docs" if settings.docs_enabled else None,
        redoc_url=None,
        openapi_url="/openapi.json",
    )
    app.state.settings = settings

    if settings.cors_origins:
        from fastapi.middleware.cors import CORSMiddleware

        app.add_middleware(
            CORSMiddleware,
            allow_origins=list(settings.cors_origins),
            allow_credentials=True,
            allow_methods=["GET", "POST", "PUT", "DELETE"],
            allow_headers=["*"],
        )

    app.include_router(health_router())
    for router in routers or []:
        app.include_router(router, prefix=API_PREFIX)

    _install_error_handlers(app)
    return app


def _install_error_handlers(app: FastAPI) -> None:
    """Report engine validation failures in the envelope the UI already knows.

    The editor highlights a field from `path` and keys behaviour off `code`
    (blueprint §2). An API that invented its own error shape would force the UI
    to understand two.
    """
    try:
        from etl_engine.errors import PipelineValidationError
    except ImportError:  # pragma: no cover - the engine is optional at runtime
        return

    @app.exception_handler(PipelineValidationError)
    def _validation_failed(request, failure: PipelineValidationError):
        return JSONResponse(status_code=422, content=failure.to_dict())


def main() -> None:  # pragma: no cover - process entrypoint
    import uvicorn

    uvicorn.run(create_app(Settings.from_environment()), host="0.0.0.0", port=8000)
