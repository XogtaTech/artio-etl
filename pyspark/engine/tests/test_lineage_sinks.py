"""Emission policy and edge normalisation.

Two duplication problems: republishing an unchanged graph every night, and
sending a graph store overlapping documents it has to reconcile itself. The
fingerprint answers the first, deterministic edge IDs the second.
"""

import json
from pathlib import Path

import pytest

from etl_engine.lineage import DIRECT, INDIRECT, LineageContext, job_event, run_event
from etl_engine.lineage_sinks import (
    ALWAYS,
    ON_CHANGE,
    FileLineageEmitter,
    FileLineageState,
    GraphQLLineageEmitter,
    HttpLineageEmitter,
    LineageDeliveryError,
    MemoryLineageState,
    edges,
    fingerprint,
    publish,
    require_policy,
)
from etl_engine.models import parse_pipeline

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
ARTIO_ROOT = Path(__file__).resolve().parents[3]


def load(name: str = "customer_dim_load"):
    return json.loads((ARTIO_ROOT / "examples/{}.pipeline.json".format(name)).read_text())


def event(document=None):
    return job_event(parse_pipeline(document or load()))


# --- fingerprint ------------------------------------------------------------

def test_the_same_pipeline_fingerprints_the_same() -> None:
    # Two runs of an unchanged definition publish the same graph; the digest has
    # to see through the timestamps that differ.
    assert fingerprint(event()) == fingerprint(event())


def test_a_run_event_and_a_job_event_agree() -> None:
    # The graph is the same; only the run wrapper differs.
    static = fingerprint(event())
    running = fingerprint(run_event(parse_pipeline(load()), "01924f1e-6d7b-7c3a-9f21-000000000001", "START"))

    assert static == running


def test_changing_a_transform_changes_the_fingerprint() -> None:
    document = load()
    document["pipeline"]["blocks"][0]["columns"][1]["transform"] = {"fn": "upper"}

    assert fingerprint(event(document)) != fingerprint(event())


def test_renaming_an_output_column_changes_the_fingerprint() -> None:
    document = load()
    document["pipeline"]["blocks"][0]["columns"][1]["alias"] = "email_address"

    assert fingerprint(event(document)) != fingerprint(event())


def test_adding_a_target_changes_the_fingerprint() -> None:
    document = load()
    document["pipeline"]["targets"].append({
        "block": "df_customers", "format": "iceberg", "catalog": "polaris_prod",
        "table": "gold.customer_stage", "load": {"mode": "append"},
    })

    assert fingerprint(event(document)) != fingerprint(event())


def test_editing_the_description_does_not(document=None) -> None:
    # No edge moved, so no consumer should be woken.
    document = load()
    document["pipeline"]["description"] = "reworded, same graph"

    assert fingerprint(event(document)) == fingerprint(event())


def test_moving_a_canvas_node_does_not() -> None:
    document = load()
    document["pipeline"]["design"] = {"nodes": {"df_customers": {"x": 999, "y": 999}}}

    assert fingerprint(event(document)) == fingerprint(event())


# --- edges ------------------------------------------------------------------

def test_every_column_dependency_becomes_an_edge() -> None:
    collected = edges(event())

    field_edges = [edge for edge in collected if edge.target_field]
    assert {edge.target_field for edge in field_edges} == {
        "cust_id", "email", "updated_dt", "acct_type", "acct_status",
    }


def test_a_join_key_produces_one_edge_per_input() -> None:
    # Two real dependencies, not one merged edge: an impact analysis on either
    # source has to find it.
    key_edges = [edge for edge in edges(event()) if edge.target_field == "cust_id"]

    assert len(key_edges) == 2
    assert {edge.source_name for edge in key_edges} == {
        "query:df_customers", "landing/accounts/*.dat",
    }


def test_edge_ids_are_stable_across_emissions() -> None:
    # The property the whole scheme rests on: re-sending is an upsert.
    first = {edge.id for edge in edges(event())}
    second = {edge.id for edge in edges(event())}

    assert first == second


def test_the_same_edge_is_collapsed_within_a_batch() -> None:
    identifiers = [edge.id for edge in edges(event())]

    assert len(identifiers) == len(set(identifiers))


def test_a_changed_transform_is_a_different_edge() -> None:
    # Overwriting one with the other would lose exactly the change everyone
    # wants to see.
    document = load()
    document["pipeline"]["blocks"][0]["columns"][1]["transform"] = {"fn": "upper"}

    before = {edge.id for edge in edges(event())}
    after = {edge.id for edge in edges(event(document))}

    assert before != after


def test_join_keys_appear_as_dataset_level_edges() -> None:
    dataset_edges = [edge for edge in edges(event()) if edge.target_field is None]

    assert dataset_edges
    assert {edge.dependency for edge in dataset_edges} == {INDIRECT}


def test_field_edges_are_direct() -> None:
    field_edges = [edge for edge in edges(event()) if edge.target_field]

    assert {edge.dependency for edge in field_edges} == {DIRECT}


def test_an_edge_serialises_for_a_graph_store() -> None:
    edge = next(edge for edge in edges(event()) if edge.target_field == "email")

    record = edge.to_dict()
    assert record["source"]["field"] == "email"
    assert record["target"]["name"] == "gold.customer_dim"
    assert record["transformation"] == "lower(email)"


# --- graphql ----------------------------------------------------------------

class FakeTransport:
    """Captures what would have been posted."""

    def __init__(self, status=200, body=None) -> None:
        self.status = status
        self.body = body if body is not None else {"data": {"upsertLineageEdges": []}}
        self.calls = []

    def __call__(self, url, payload, headers):
        self.calls.append((url, json.loads(payload), dict(headers)))
        return self.status, json.dumps(self.body).encode()


def test_edges_are_posted_as_graphql_variables() -> None:
    transport = FakeTransport()
    emitter = GraphQLLineageEmitter("https://graph.example.com/graphql", transport=transport)

    sent = emitter.emit([event()])

    url, body, _ = transport.calls[0]
    assert url == "https://graph.example.com/graphql"
    assert "upsertLineageEdges" in body["query"]
    assert len(body["variables"]["edges"]) == sent


def test_a_token_is_sent_as_a_bearer_credential() -> None:
    transport = FakeTransport()
    emitter = GraphQLLineageEmitter("https://g/graphql", token="secret", transport=transport)

    emitter.emit([event()])

    assert transport.calls[0][2]["Authorization"] == "Bearer secret"


def test_large_graphs_are_batched() -> None:
    transport = FakeTransport()
    emitter = GraphQLLineageEmitter("https://g/graphql", transport=transport, batch_size=2)

    emitter.emit([event()])

    assert len(transport.calls) > 1
    assert all(len(body["variables"]["edges"]) <= 2 for _, body, _ in transport.calls)


def test_a_run_event_carries_its_run_id() -> None:
    transport = FakeTransport()
    emitter = GraphQLLineageEmitter("https://g/graphql", transport=transport)

    emitter.emit([run_event(parse_pipeline(load()), "01924f1e-6d7b-7c3a-9f21-000000000001", "START")])

    assert transport.calls[0][1]["variables"]["runId"] == "01924f1e-6d7b-7c3a-9f21-000000000001"


def test_an_http_failure_is_reported() -> None:
    emitter = GraphQLLineageEmitter("https://g/graphql", transport=FakeTransport(status=503))

    with pytest.raises(LineageDeliveryError, match="503"):
        emitter.emit([event()])


def test_a_graphql_error_body_is_not_success() -> None:
    # GraphQL answers 200 with an `errors` array; checking the status alone
    # would report a rejected mutation as delivered.
    transport = FakeTransport(body={"errors": [{"message": "unknown field job"}]})
    emitter = GraphQLLineageEmitter("https://g/graphql", transport=transport)

    with pytest.raises(LineageDeliveryError, match="unknown field job"):
        emitter.emit([event()])


def test_the_mutation_is_configurable() -> None:
    transport = FakeTransport()
    emitter = GraphQLLineageEmitter(
        "https://g/graphql", mutation="mutation Custom($edges: [E!]!) { ingest(edges: $edges) }",
        transport=transport,
    )

    emitter.emit([event()])

    assert transport.calls[0][1]["query"].startswith("mutation Custom")


# --- policy -----------------------------------------------------------------

def test_a_new_version_publishes() -> None:
    transport = FakeTransport()
    emitter = GraphQLLineageEmitter("https://g/graphql", transport=transport)
    state = MemoryLineageState()

    result = publish([event()], [emitter], state, ON_CHANGE)

    assert result.emitted and result.reason == "published"
    assert transport.calls


def test_an_unchanged_version_publishes_once() -> None:
    # The first production run publishes; the nightly ones after it do not.
    transport = FakeTransport()
    emitter = GraphQLLineageEmitter("https://g/graphql", transport=transport)
    state = MemoryLineageState()

    publish([event()], [emitter], state, ON_CHANGE)
    calls_after_first = len(transport.calls)
    second = publish([event()], [emitter], state, ON_CHANGE)

    assert not second.emitted
    assert "unchanged" in second.reason
    assert len(transport.calls) == calls_after_first


def test_a_modified_pipeline_publishes_again() -> None:
    transport = FakeTransport()
    emitter = GraphQLLineageEmitter("https://g/graphql", transport=transport)
    state = MemoryLineageState()
    document = load()

    publish([event(document)], [emitter], state, ON_CHANGE)
    document["pipeline"]["blocks"][0]["columns"][1]["transform"] = {"fn": "upper"}
    result = publish([event(document)], [emitter], state, ON_CHANGE)

    assert result.emitted


def test_always_publishes_every_run() -> None:
    transport = FakeTransport()
    emitter = GraphQLLineageEmitter("https://g/graphql", transport=transport)
    state = MemoryLineageState()

    publish([event()], [emitter], state, ALWAYS)
    second = publish([event()], [emitter], state, ALWAYS)

    assert second.emitted


def test_a_failed_delivery_is_not_recorded_as_published() -> None:
    # A partial delivery must be retried on the next run, not marked done.
    emitter = GraphQLLineageEmitter("https://g/graphql", transport=FakeTransport(status=500))
    state = MemoryLineageState()

    result = publish([event()], [emitter], state, ON_CHANGE)

    assert not result.emitted
    assert not state.seen("etl-engine.customer_dim_load", fingerprint(event()))


def test_delivery_failure_never_raises() -> None:
    # A collector being down is not a data problem; the run continues.
    emitter = GraphQLLineageEmitter("https://g/graphql", transport=FakeTransport(status=500))

    result = publish([event()], [emitter])

    assert not result.emitted and "500" in result.reason


def test_state_survives_a_restart(tmp_path) -> None:
    path = tmp_path / "state" / "lineage.json"
    emitter = FileLineageEmitter(tmp_path / "events")

    publish([event()], [emitter], FileLineageState(path), ON_CHANGE)
    second = publish([event()], [emitter], FileLineageState(path), ON_CHANGE)

    assert not second.emitted
    assert json.loads(path.read_text())


def test_files_and_graphql_can_run_together(tmp_path) -> None:
    transport = FakeTransport()
    emitters = [
        FileLineageEmitter(tmp_path / "events"),
        GraphQLLineageEmitter("https://g/graphql", transport=transport),
    ]

    result = publish([event()], emitters, MemoryLineageState(), ON_CHANGE)

    assert result.emitted
    assert list((tmp_path / "events").glob("*.json"))
    assert transport.calls


def test_an_unknown_policy_is_refused() -> None:
    with pytest.raises(ValueError, match="unknown lineage policy"):
        require_policy("sometimes")


def test_the_context_namespace_scopes_the_state() -> None:
    # Two environments publishing the same pipeline must not silence each other.
    state = MemoryLineageState()
    production = job_event(parse_pipeline(load()), LineageContext(namespace="production"))
    staging = job_event(parse_pipeline(load()), LineageContext(namespace="staging"))

    publish([production], [FileLineageEmitter(Path("/tmp/unused"))], state, ON_CHANGE)  # nosec B108 -- test fixture

    assert not state.seen("staging.customer_dim_load", fingerprint(staging))


# --- openlineage collectors -------------------------------------------------

def run_event_for(document=None):
    return run_event(
        parse_pipeline(document or load()), "01924f1e-6d7b-7c3a-9f21-000000000001", "COMPLETE"
    )


def test_the_event_reaches_a_collector_unmodified() -> None:
    # The advantage of emitting a standard: the integration is a URL, not a
    # translation layer.
    from etl_engine.lineage_sinks import HttpLineageEmitter

    transport = FakeTransport(body={})
    emitter = HttpLineageEmitter("http://marquez:5000/api/v1/lineage", transport=transport)
    event = run_event_for()

    emitter.emit([event])

    url, body, _ = transport.calls[0]
    assert url == "http://marquez:5000/api/v1/lineage"
    assert body == json.loads(json.dumps(event, sort_keys=True))


def test_the_same_emitter_serves_datahub() -> None:
    from etl_engine.lineage_sinks import DATAHUB_PATH, MARQUEZ_PATH, HttpLineageEmitter

    transport = FakeTransport(body={})
    emitter = HttpLineageEmitter(
        "http://datahub-gms:8080" + DATAHUB_PATH, transport=transport
    )

    emitter.emit([run_event_for()])

    assert transport.calls[0][0].endswith(DATAHUB_PATH)
    assert MARQUEZ_PATH != DATAHUB_PATH


def test_a_static_extract_is_refused_rather_than_half_accepted() -> None:
    # A run-tracking collector needs the run; a JobEvent has none, and posting
    # it would either 400 or land as something nobody asked for.
    from etl_engine.lineage_sinks import HttpLineageEmitter, LineageDeliveryError

    emitter = HttpLineageEmitter("http://marquez:5000/api/v1/lineage", transport=FakeTransport())

    with pytest.raises(LineageDeliveryError, match="no run to attach to"):
        emitter.emit([event()])


def test_a_rejected_event_reports_what_the_collector_said() -> None:
    from etl_engine.lineage_sinks import HttpLineageEmitter, LineageDeliveryError

    transport = FakeTransport(status=422, body={"message": "run is required"})
    emitter = HttpLineageEmitter("http://marquez:5000/api/v1/lineage", transport=transport)

    with pytest.raises(LineageDeliveryError, match="422"):
        emitter.emit([run_event_for()])


def test_a_token_is_sent_when_the_collector_needs_one() -> None:
    from etl_engine.lineage_sinks import HttpLineageEmitter

    transport = FakeTransport(body={})
    emitter = HttpLineageEmitter("http://gms/openapi", token="secret", transport=transport)

    emitter.emit([run_event_for()])

    assert transport.calls[0][2]["Authorization"] == "Bearer secret"


def test_a_collector_being_down_never_fails_the_run() -> None:
    from etl_engine.lineage_sinks import HttpLineageEmitter

    emitter = HttpLineageEmitter("http://marquez:5000/api/v1/lineage", transport=FakeTransport(status=503))

    result = publish([run_event_for()], [emitter], MemoryLineageState(), ON_CHANGE)

    assert not result.emitted and "503" in result.reason


# A delivery error names the collector's origin only: never its path, query or
# user info, which can carry a tenant or a credential.

_PRIVATE_ENDPOINT = "https://ops:s3cret@collector.example:5000/tenant-acme/api/v1/lineage?key=abc"


def _refusing(url, payload, headers):
    return 500, b"down"


def _gql_errors(url, payload, headers):
    return 503, b""


@pytest.mark.parametrize("emitter", [
    lambda: HttpLineageEmitter(_PRIVATE_ENDPOINT, transport=_refusing),
    lambda: GraphQLLineageEmitter(_PRIVATE_ENDPOINT, transport=_gql_errors),
], ids=["openlineage", "graphql"])
def test_a_delivery_error_names_the_origin_only(emitter) -> None:
    running = run_event(parse_pipeline(load()), "01924f1e-6d7b-7c3a-9f21-000000000001", "START")
    with pytest.raises(LineageDeliveryError) as failure:
        emitter().emit([running])
    message = str(failure.value)
    assert "https://collector.example:5000" in message
    for private in ("s3cret", "ops", "tenant-acme", "/api/v1/lineage", "key=abc"):
        assert private not in message, message


def test_a_run_less_event_names_the_origin_only() -> None:
    with pytest.raises(LineageDeliveryError) as failure:
        HttpLineageEmitter(_PRIVATE_ENDPOINT, transport=_refusing).emit([event()])
    assert "tenant-acme" not in str(failure.value) and "s3cret" not in str(failure.value)
