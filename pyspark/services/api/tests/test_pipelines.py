"""Row 26 · pipelines: optimistic concurrency and validate-before-commit.

Both rules exist to prevent a specific loss: a concurrent edit disappearing
without anyone seeing it, and an invalid document reaching the repository where
it fails much later and further from the person who wrote it.
"""

from helpers import load_example


def read(client, path="customer_dim_load.pipeline.json"):
    response = client.get("/v1/pipelines/{}".format(path))
    assert response.status_code == 200, response.text
    return response.json()


def test_list_returns_the_seeded_pipelines(client) -> None:
    listing = client.get("/v1/pipelines").json()

    assert {entry["name"] for entry in listing} == {
        "customer_dim_load", "orders_cdc_load", "revenue_by_region_rollup",
        "zone_to_zone_load",
    }
    assert all(entry["commitSha"] for entry in listing)


def test_a_document_round_trips(client) -> None:
    fetched = read(client)

    assert fetched["document"] == load_example()
    assert fetched["name"] == "customer_dim_load"


def test_unknown_paths_are_404(client) -> None:
    assert client.get("/v1/pipelines/nope.json").status_code == 404


def test_a_save_with_the_current_sha_commits(client) -> None:
    fetched = read(client)
    document = fetched["document"]
    document["pipeline"]["description"] = "edited"

    response = client.put(
        "/v1/pipelines/{}".format(fetched["path"]),
        json={"document": document, "expectedCommitSha": fetched["commitSha"]},
    )

    assert response.status_code == 200
    assert response.json()["commitSha"] != fetched["commitSha"]
    assert read(client)["document"]["pipeline"]["description"] == "edited"


def test_a_stale_save_is_refused_with_the_current_sha(client) -> None:
    # Two editors, one document: the second must be told to re-read rather than
    # have its write silently win.
    first = read(client)
    document = first["document"]
    document["pipeline"]["description"] = "first writer"
    client.put(
        "/v1/pipelines/{}".format(first["path"]),
        json={"document": document, "expectedCommitSha": first["commitSha"]},
    )

    stale = dict(first["document"])
    stale["pipeline"] = {**stale["pipeline"], "description": "second writer"}
    response = client.put(
        "/v1/pipelines/{}".format(first["path"]),
        json={"document": stale, "expectedCommitSha": first["commitSha"]},
    )

    assert response.status_code == 409
    body = response.json()
    assert body["expectedCommitSha"] == first["commitSha"]
    assert body["currentCommitSha"] != first["commitSha"]
    # Nothing was overwritten.
    assert read(client)["document"]["pipeline"]["description"] == "first writer"


def test_a_structurally_invalid_document_is_refused(client) -> None:
    fetched = read(client)
    document = fetched["document"]
    document["pipeline"]["blocks"][0]["name"] = "Bad-Name"

    response = client.put(
        "/v1/pipelines/{}".format(fetched["path"]),
        json={"document": document, "expectedCommitSha": fetched["commitSha"]},
    )

    assert response.status_code == 422
    assert response.json()["stage"] == "structural"


def test_a_semantically_invalid_document_is_refused(client) -> None:
    fetched = read(client)
    document = fetched["document"]
    document["pipeline"]["joins"][0]["left"] = "df_missing"

    response = client.put(
        "/v1/pipelines/{}".format(fetched["path"]),
        json={"document": document, "expectedCommitSha": fetched["commitSha"]},
    )

    assert response.status_code == 422
    body = response.json()
    assert body["stage"] == "semantic"
    assert body["errors"][0]["code"] == "JOIN_REFERENCE_NOT_FOUND"
    # The envelope the editor already understands: a code and a JSON Pointer.
    assert body["errors"][0]["path"] == "/pipeline/joins/0/left"


def test_validation_runs_before_the_concurrency_check(client) -> None:
    # An invalid document is invalid regardless of who wrote last; reporting the
    # conflict first would send an author to merge a document that cannot save.
    fetched = read(client)
    document = fetched["document"]
    document["pipeline"]["joins"][0]["left"] = "df_missing"

    response = client.put(
        "/v1/pipelines/{}".format(fetched["path"]),
        json={"document": document, "expectedCommitSha": "not-the-current-sha"},
    )

    assert response.status_code == 422


def test_a_new_path_saves_against_the_empty_sha(client) -> None:
    document = load_example()
    document["pipeline"]["name"] = "brand_new"

    response = client.put(
        "/v1/pipelines/brand_new.pipeline.json",
        json={"document": document, "expectedCommitSha": ""},
    )

    assert response.status_code == 200
    assert read(client, "brand_new.pipeline.json")["name"] == "brand_new"


def test_creating_over_an_existing_path_is_a_conflict(client) -> None:
    document = load_example()

    response = client.put(
        "/v1/pipelines/customer_dim_load.pipeline.json",
        json={"document": document, "expectedCommitSha": ""},
    )

    assert response.status_code == 409
