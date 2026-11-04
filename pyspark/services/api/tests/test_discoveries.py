"""Row 26 · discovery: asynchronous, and honest when it cannot answer."""

from fastapi.testclient import TestClient

from control_plane import Settings, create_app
from control_plane.routers import all_routers
from control_plane.stores import ConnectionRecord, DiscoveryJob, DiscoveryStore, Services

SOURCE = {"kind": "jdbc", "connection": "oracle_crm", "mode": "table", "table": "crm.customers"}


class FakeRunner:
    """A runner that answers inline, standing in for the Spark driver."""

    def __init__(self, columns) -> None:
        self.columns = columns
        self.seen = []

    def run(self, job: DiscoveryJob) -> DiscoveryJob:
        self.seen.append(job.source)
        job.status = "succeeded"
        job.columns = self.columns
        return job


def client_with(runner) -> TestClient:
    services = Services(discoveries=DiscoveryStore(runner))
    services.connections.create(
        ConnectionRecord(name="oracle_crm", kind="jdbc", url="jdbc:oracle:thin:@host:1521/CRM"), {}
    )
    return TestClient(create_app(Settings(), all_routers(services)))


def test_enqueue_is_accepted_and_points_at_the_job(client, connection) -> None:
    response = client.post("/v1/discoveries", json={"connection": "oracle_crm", "source": SOURCE})

    assert response.status_code == 202
    assert response.headers["Location"] == "/v1/discoveries/{}".format(response.json()["id"])


def test_without_a_runner_the_job_fails_with_a_reason(client, connection) -> None:
    # Returning invented columns would be far worse: they would be committed
    # into a pipeline as if they were real.
    job = client.post("/v1/discoveries", json={"connection": "oracle_crm", "source": SOURCE}).json()

    assert job["status"] == "failed"
    assert job["columns"] is None
    assert job["error"]["code"] == "DISCOVERY_UNAVAILABLE"


def test_a_configured_runner_returns_columns() -> None:
    runner = FakeRunner([{"name": "cust_id", "type": "bigint"}, {"name": "email", "type": "string"}])

    with client_with(runner) as client:
        job = client.post("/v1/discoveries", json={"connection": "oracle_crm", "source": SOURCE}).json()
        polled = client.get("/v1/discoveries/{}".format(job["id"])).json()

    assert polled["status"] == "succeeded"
    assert [column["name"] for column in polled["columns"]] == ["cust_id", "email"]
    assert runner.seen == [SOURCE]


def test_discovery_against_an_unknown_connection_is_404(client) -> None:
    response = client.post("/v1/discoveries", json={"connection": "absent", "source": SOURCE})

    assert response.status_code == 404


def test_unknown_jobs_are_404(client) -> None:
    assert client.get("/v1/discoveries/dsc_999999").status_code == 404


def test_each_job_gets_its_own_id(client, connection) -> None:
    first = client.post("/v1/discoveries", json={"connection": "oracle_crm", "source": SOURCE}).json()
    second = client.post("/v1/discoveries", json={"connection": "oracle_crm", "source": SOURCE}).json()

    assert first["id"] != second["id"]
