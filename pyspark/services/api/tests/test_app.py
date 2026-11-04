"""Row 25 check: the application is buildable, probeable and publishes OpenAPI.

The schema is a build input for the UI's generated client, so these assertions
are about the contract's shape — a version, a stable path prefix, a probe that
does not move when the contract versions — rather than about any one endpoint.
"""

import json

import pytest
from fastapi import APIRouter
from fastapi.testclient import TestClient

from control_plane import API_PREFIX, API_VERSION, Settings, create_app
from control_plane.main import main
from control_plane.routers import all_routers


@pytest.fixture
def client():
    with TestClient(create_app(Settings(), all_routers())) as test_client:
        yield test_client


# --- health -----------------------------------------------------------------

def test_health_reports_ok(client) -> None:
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok", "apiVersion": API_VERSION}


def test_health_sits_outside_the_versioned_prefix(client) -> None:
    # A probe is not part of the contract the UI codes against, so it must not
    # move when that contract versions.
    assert client.get("{}/health".format(API_PREFIX)).status_code == 404


# --- openapi ----------------------------------------------------------------

def test_openapi_is_served(client) -> None:
    schema = client.get("/openapi.json").json()

    assert schema["info"]["version"] == API_VERSION
    assert "/health" in schema["paths"]


def test_openapi_can_be_dumped_without_a_server(capsys) -> None:
    # The UI generates its client from this; a build step must not depend on a
    # deployment being up.
    assert main(["--openapi"]) == 0

    schema = json.loads(capsys.readouterr().out)
    assert schema["info"]["title"] == "ETL control plane"


def test_docs_can_be_switched_off() -> None:
    with TestClient(create_app(Settings(docs_enabled=False))) as client:
        assert client.get("/docs").status_code == 404


# --- composition ------------------------------------------------------------

def test_routers_are_mounted_under_the_version_prefix() -> None:
    router = APIRouter()

    @router.get("/things")
    def things():
        return []

    with TestClient(create_app(Settings(), [router])) as client:
        assert client.get("{}/things".format(API_PREFIX)).status_code == 200
        assert client.get("/things").status_code == 404


def test_settings_are_read_from_the_environment() -> None:
    settings = Settings.from_environment({
        "CONTROL_PLANE_CORS_ORIGINS": "https://editor.example.com, https://other.example.com",
        "BITBUCKET_WORKSPACE": "xogtatech",
        "BITBUCKET_REPOSITORY": "pipelines",
        "CONTROL_PLANE_DOCS": "0",
    })

    assert settings.cors_origins == ("https://editor.example.com", "https://other.example.com")
    assert settings.bitbucket_workspace == "xogtatech"
    assert settings.docs_enabled is False


def test_no_cors_headers_without_configured_origins() -> None:
    # Same-origin only is the right default for a deployment that serves the UI
    # from the same host; a wildcard would be a decision nobody made.
    with TestClient(create_app(Settings())) as client:
        response = client.get("/health", headers={"Origin": "https://elsewhere.example.com"})

    assert "access-control-allow-origin" not in response.headers


def test_configured_origins_are_allowed() -> None:
    settings = Settings(cors_origins=("https://editor.example.com",))

    with TestClient(create_app(settings)) as client:
        response = client.get("/health", headers={"Origin": "https://editor.example.com"})

    assert response.headers["access-control-allow-origin"] == "https://editor.example.com"


# --- error envelope ---------------------------------------------------------

def test_engine_validation_failures_use_the_shared_envelope() -> None:
    # The editor highlights a field from `path` and keys off `code`; a second
    # error shape would make the UI understand two.
    from etl_engine.errors import ErrorCode, SemanticValidationError, ValidationError

    router = APIRouter()

    @router.get("/boom")
    def boom():
        raise SemanticValidationError([
            ValidationError(
                ErrorCode.JOIN_REFERENCE_NOT_FOUND,
                "/pipeline/joins/0/right",
                "Join 'df_cust_acct' references unknown dataframe 'df_accounts'.",
                {"reference": "df_accounts"},
            )
        ])

    with TestClient(create_app(Settings(), [router]), raise_server_exceptions=False) as client:
        response = client.get("{}/boom".format(API_PREFIX))

    assert response.status_code == 422
    payload = response.json()
    assert payload["stage"] == "semantic"
    assert payload["errors"][0]["code"] == "JOIN_REFERENCE_NOT_FOUND"
    assert payload["errors"][0]["path"] == "/pipeline/joins/0/right"
