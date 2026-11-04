"""Row 26 · connections: the credential path is one-way.

The assertions that matter here are the negative ones — what a response must
never contain. A connection listing is the most likely place for a password to
escape, because it is the one endpoint that has seen one.
"""

import json


def test_create_returns_a_redacted_view(client, connection) -> None:
    assert connection["name"] == "oracle_crm"
    assert connection["target"] == "jdbc:oracle:thin:@crm-prod.example.com:1521/CRM"
    assert connection["hasCredentials"] is True
    assert sorted(connection["propertyNames"]) == ["password", "user"]


def test_no_response_ever_carries_a_secret(client, connection) -> None:
    listed = client.get("/v1/connections")
    read = client.get("/v1/connections/oracle_crm")

    for response in (listed, read):
        body = json.dumps(response.json())
        assert "hunter2" not in body
        assert "etl_reader" not in body


def test_inline_credentials_in_a_url_are_stripped(client) -> None:
    # A URL is a routine place to find a password; the response shows the target
    # without it.
    client.post(
        "/v1/connections",
        json={
            "name": "warehouse",
            "kind": "jdbc",
            "url": "jdbc:postgresql://admin:s3cret@db.example.com:5432/warehouse?sslmode=require",
            "properties": {},
        },
    )

    body = client.get("/v1/connections/warehouse").json()

    assert "s3cret" not in json.dumps(body)
    assert body["target"] == "jdbc:postgresql://db.example.com:5432/warehouse"


def test_a_file_connection_keeps_its_base_location(client) -> None:
    client.post(
        "/v1/connections",
        json={"name": "lake", "kind": "file", "url": "s3a://raaga-lake/landing", "properties": {}},
    )

    assert client.get("/v1/connections/lake").json()["target"] == "s3a://raaga-lake/landing"


def test_duplicate_names_are_refused(client, connection) -> None:
    response = client.post(
        "/v1/connections",
        json={"name": "oracle_crm", "kind": "jdbc", "url": "jdbc:x://y", "properties": {}},
    )

    assert response.status_code == 409


def test_a_name_that_a_pipeline_could_not_reference_is_refused(client) -> None:
    response = client.post(
        "/v1/connections",
        json={"name": "Oracle CRM", "kind": "jdbc", "url": "jdbc:x://y", "properties": {}},
    )

    assert response.status_code == 422


def test_rotation_replaces_the_whole_property_set(client, connection) -> None:
    # Merging would leave a retired credential in place.
    response = client.put(
        "/v1/connections/oracle_crm",
        json={"properties": {"user": "etl_reader_v2"}},
    )

    assert response.status_code == 200
    assert response.json()["propertyNames"] == ["user"]


def test_metadata_updates_leave_the_secret_alone(client, connection) -> None:
    response = client.put("/v1/connections/oracle_crm", json={"description": "moved to replica 2"})

    assert response.json()["description"] == "moved to replica 2"
    assert sorted(response.json()["propertyNames"]) == ["password", "user"]


def test_delete_is_refused_while_a_pipeline_references_it(client) -> None:
    # The shipped example reads from `oracle_crm`; deleting it would turn a
    # working pipeline into a run-time connection failure.
    client.post(
        "/v1/connections",
        json={"name": "oracle_crm", "kind": "jdbc", "url": "jdbc:x://y", "properties": {}},
    )

    response = client.delete("/v1/connections/oracle_crm")

    assert response.status_code == 409
    assert "customer_dim_load" in response.json()["detail"]


def test_an_unreferenced_connection_deletes(client) -> None:
    client.post(
        "/v1/connections",
        json={"name": "spare", "kind": "file", "url": "s3a://spare/", "properties": {"token": "x"}},
    )

    assert client.delete("/v1/connections/spare").status_code == 204
    assert client.get("/v1/connections/spare").status_code == 404


def test_unknown_connections_are_404(client) -> None:
    assert client.get("/v1/connections/absent").status_code == 404
    assert client.put("/v1/connections/absent", json={"description": "x"}).status_code == 404
    assert client.delete("/v1/connections/absent").status_code == 404
