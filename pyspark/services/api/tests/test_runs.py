"""Row 26 · runs: open to read, authenticated to write, validated on arrival."""

import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from control_plane import Settings, create_app
from control_plane.routers import all_routers
from control_plane.stores import Services

from helpers import ENGINE_TOKEN

REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
SCHEMA = json.loads((REPOSITORY_ROOT / "schemas/run-manifest.schema.json").read_text())

AUTH = {"Authorization": "Bearer {}".format(ENGINE_TOKEN)}


def manifest(run_id: str, status: str = "succeeded", pipeline: str = "customer_dim_load") -> dict:
    finished = status in {"succeeded", "failed", "cancelled"}
    return {
        "manifestVersion": "1.0",
        "runId": run_id,
        "pipeline": {"name": pipeline, "commitSha": "abc123def4567890"},
        "mode": "run",
        "status": status,
        "startedAt": "2026-07-30T10:00:00Z",
        "finishedAt": "2026-07-30T10:01:02Z" if finished else None,
        "parameters": {},
        "stages": [],
        "targets": [],
        "error": (
            {"code": "TARGET_WRITE_FAILED", "stage": "runtime", "message": "catalog down", "retryable": False}
            if status == "failed"
            else None
        ),
    }


def ingest(client, *manifests) -> None:
    for payload in manifests:
        response = client.post("/v1/runs", json=payload, headers=AUTH)
        assert response.status_code == 201, response.text


# --- ingestion --------------------------------------------------------------

def test_the_engine_can_post_a_manifest(client) -> None:
    ingest(client, manifest("01924f1e-6d7b-7c3a-9f21-000000000001"))

    assert client.get("/v1/runs/01924f1e-6d7b-7c3a-9f21-000000000001").status_code == 200


def test_ingestion_requires_the_engine_token(client) -> None:
    response = client.post("/v1/runs", json=manifest("01924f1e-6d7b-7c3a-9f21-000000000002"))

    assert response.status_code == 401


def test_a_wrong_token_is_refused(client) -> None:
    response = client.post(
        "/v1/runs",
        json=manifest("01924f1e-6d7b-7c3a-9f21-000000000003"),
        headers={"Authorization": "Bearer wrong"},
    )

    assert response.status_code == 401


def test_ingestion_is_closed_when_no_token_is_configured() -> None:
    # Run history records what touched production; an open write endpoint is
    # not a sensible default, and a silently open one is worse.
    with TestClient(create_app(Settings(), all_routers(Services()))) as client:
        response = client.post("/v1/runs", json=manifest("01924f1e-6d7b-7c3a-9f21-000000000004"))

    assert response.status_code == 503


def test_a_manifest_that_does_not_match_the_schema_is_refused(client) -> None:
    broken = manifest("01924f1e-6d7b-7c3a-9f21-000000000005")
    broken["status"] = "failed"  # a failed run must carry an error
    broken["error"] = None

    response = client.post("/v1/runs", json=broken, headers=AUTH)

    assert response.status_code == 422
    assert response.json()["detail"]["errors"]


def test_a_random_uuid_run_id_is_refused(client) -> None:
    # IDs must sort by creation time; a v4 would page out of order.
    response = client.post(
        "/v1/runs",
        json=manifest("9f1e6d7b-4c3a-4f21-9b1f-2c3d4e5f6071"),
        headers=AUTH,
    )

    assert response.status_code == 422


def test_ingestion_is_idempotent_on_run_id(client) -> None:
    # The engine emits a `running` manifest and then a final one for the same
    # run, and a crash may repeat either.
    running = manifest("01924f1e-6d7b-7c3a-9f21-000000000006", status="running")
    running["finishedAt"] = None
    ingest(client, running)
    ingest(client, manifest("01924f1e-6d7b-7c3a-9f21-000000000006"))

    page = client.get("/v1/runs").json()
    assert len(page["runs"]) == 1
    assert page["runs"][0]["status"] == "succeeded"


# --- reading ----------------------------------------------------------------

def test_runs_are_listed_newest_first(client) -> None:
    ingest(
        client,
        manifest("01924f1e-6d7b-7c3a-9f21-000000000001"),
        manifest("01924f1e-6d7b-7c3a-9f21-000000000003"),
        manifest("01924f1e-6d7b-7c3a-9f21-000000000002"),
    )

    ids = [run["runId"] for run in client.get("/v1/runs").json()["runs"]]

    assert ids == sorted(ids, reverse=True)


def test_filters_narrow_by_pipeline_and_status(client) -> None:
    ingest(
        client,
        manifest("01924f1e-6d7b-7c3a-9f21-000000000001", pipeline="customer_dim_load"),
        manifest("01924f1e-6d7b-7c3a-9f21-000000000002", pipeline="orders_cdc_load", status="failed"),
    )

    by_pipeline = client.get("/v1/runs", params={"pipeline": "orders_cdc_load"}).json()["runs"]
    by_status = client.get("/v1/runs", params={"status": "failed"}).json()["runs"]

    assert [run["pipeline"]["name"] for run in by_pipeline] == ["orders_cdc_load"]
    assert [run["status"] for run in by_status] == ["failed"]


def test_paging_uses_a_cursor(client) -> None:
    ingest(*[client] + [manifest("01924f1e-6d7b-7c3a-9f21-00000000000{}".format(index)) for index in range(1, 6)])

    first = client.get("/v1/runs", params={"limit": 2}).json()
    second = client.get("/v1/runs", params={"limit": 2, "cursor": first["nextCursor"]}).json()

    assert len(first["runs"]) == 2
    assert first["nextCursor"] == first["runs"][-1]["runId"]
    # A cursor over sortable IDs cannot skip or repeat a row when a run is
    # ingested mid-page, the way an offset would.
    assert {run["runId"] for run in first["runs"]}.isdisjoint({run["runId"] for run in second["runs"]})


def test_the_last_page_has_no_cursor(client) -> None:
    ingest(client, manifest("01924f1e-6d7b-7c3a-9f21-000000000001"))

    assert client.get("/v1/runs", params={"limit": 20}).json()["nextCursor"] is None


def test_unknown_runs_are_404(client) -> None:
    assert client.get("/v1/runs/01924f1e-6d7b-7c3a-9f21-0000000000ff").status_code == 404


def test_a_served_manifest_still_matches_the_schema(client) -> None:
    from jsonschema import Draft202012Validator

    ingest(client, manifest("01924f1e-6d7b-7c3a-9f21-000000000001", status="failed"))

    served = client.get("/v1/runs/01924f1e-6d7b-7c3a-9f21-000000000001").json()

    assert not list(Draft202012Validator(SCHEMA).iter_errors(served))


@pytest.mark.parametrize("limit", [0, 101])
def test_absurd_page_sizes_are_refused(client, limit) -> None:
    assert client.get("/v1/runs", params={"limit": limit}).status_code == 422
