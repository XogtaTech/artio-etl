"""OpenLineage extraction: valid against the spec, and correct about columns.

Every event these tests build is validated against the vendored spec in
`schemas/openlineage/` — the same discipline as the pipeline and manifest
contracts. Resolution is offline: the facet schemas reference the core document
by URL, and a test suite that reached the network to check a contract would fail
for reasons that have nothing to do with the code.

The interesting assertions are about column lineage, because that is the part
this engine can *derive* rather than infer: a declarative pipeline already says
where every column came from.
"""

import json
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator
from referencing import Registry, Resource

from etl_engine.lineage import (
    DIRECT,
    INDIRECT,
    LineageContext,
    column_origins,
    dataset_for_source,
    dataset_for_target,
    events_for_manifest,
    job_event,
    run_event,
)
from etl_engine.models import parse_pipeline
from etl_engine.sources.connections import Connection

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
ARTIO_ROOT = Path(__file__).resolve().parents[3]
SPEC_ROOT = ARTIO_ROOT / "schemas/openlineage"


def load(name: str = "customer_dim_load"):
    return parse_pipeline(
        json.loads((ARTIO_ROOT / "examples/{}.pipeline.json".format(name)).read_text())
    )


@pytest.fixture(scope="module")
def validator():
    """A validator that resolves the spec's URLs against the vendored copies."""
    documents = {}
    for path in [SPEC_ROOT / "OpenLineage.json", *sorted((SPEC_ROOT / "facets").glob("*.json"))]:
        schema = json.loads(path.read_text())
        documents[schema["$id"]] = Resource.from_contents(schema)

    registry = Registry().with_resources(documents.items())
    core = json.loads((SPEC_ROOT / "OpenLineage.json").read_text())
    return lambda event, definition: Draft202012Validator(
        {"$ref": "{}#/$defs/{}".format(core["$id"], definition)}, registry=registry
    ).iter_errors(event)


def check(validator, event, definition) -> None:
    errors = list(validator(event, definition))
    assert not errors, errors[0].message


# --- the contract -----------------------------------------------------------

def test_a_job_event_validates(validator) -> None:
    check(validator, job_event(load()), "JobEvent")


def test_a_run_event_validates(validator) -> None:
    check(validator, run_event(load(), "01924f1e-6d7b-7c3a-9f21-6b1f2c3d4e5f", "START"), "RunEvent")


@pytest.mark.parametrize("name", ["customer_dim_load", "orders_cdc_load"])
def test_every_example_produces_a_valid_extract(validator, name) -> None:
    check(validator, job_event(load(name)), "JobEvent")


def test_a_job_event_carries_no_run(validator) -> None:
    # The lineage of a pipeline is a property of the document, true whether or
    # not it has ever executed — and the spec enforces that shape.
    event = job_event(load())

    assert "run" not in event
    check(validator, event, "JobEvent")


def test_a_failed_run_reports_its_error(validator) -> None:
    event = run_event(
        load(), "01924f1e-6d7b-7c3a-9f21-6b1f2c3d4e5f", "FAIL", error="catalog unavailable"
    )

    check(validator, event, "RunEvent")
    assert event["run"]["facets"]["errorMessage"]["message"] == "catalog unavailable"


def test_facets_declare_the_schema_they_follow() -> None:
    facets = job_event(load())["outputs"][0]["facets"]

    assert facets["columnLineage"]["_schemaURL"].endswith("ColumnLineageDatasetFacet.json")
    assert facets["columnLineage"]["_producer"]


# --- column lineage ---------------------------------------------------------

def fields_of(event, index=0):
    return event["outputs"][index]["facets"]["columnLineage"]["fields"]


def sources_of(event, field, index=0):
    return {
        (entry["namespace"], entry["name"], entry["field"])
        for entry in fields_of(event, index)[field]["inputFields"]
    }


def test_a_projected_column_traces_to_its_source_field() -> None:
    event = job_event(load())

    assert sources_of(event, "updated_dt") == {
        ("connection://oracle_crm", "query:df_customers", "updated_dt")
    }


def test_a_transformed_column_records_the_transform() -> None:
    # `email` is written through lower(); the lineage says so rather than
    # implying the value passed through untouched.
    transformation = fields_of(job_event(load()))["email"]["inputFields"][0]["transformations"][0]

    assert transformation["type"] == DIRECT
    assert transformation["description"] == "lower(email)"


def test_a_join_key_is_fed_by_both_inputs() -> None:
    # One output column, two real origins: an impact analysis on either source
    # has to find it.
    assert sources_of(job_event(load()), "cust_id") == {
        ("connection://oracle_crm", "query:df_customers", "cust_id"),
        ("connection://mainframe_landing", "landing/accounts/*.dat", "cust_id"),
    }


def test_columns_from_the_right_side_survive_the_join() -> None:
    assert sources_of(job_event(load()), "acct_type") == {
        ("connection://mainframe_landing", "landing/accounts/*.dat", "acct_type")
    }


def test_dropped_columns_do_not_appear() -> None:
    # legacy_cd is read and dropped; it reaches no target and no lineage.
    assert "legacy_cd" not in fields_of(job_event(load()))


def test_an_aliased_column_is_named_by_its_output() -> None:
    event = job_event(load("orders_cdc_load"))

    assert "order_date" in fields_of(event)
    assert sources_of(event, "order_date") == {
        ("connection://postgres_oltp", "sales.orders_cdc", "order_ts")
    }


def test_join_keys_are_recorded_as_indirect_influence() -> None:
    # A join key shapes which rows exist without contributing a value, which is
    # a different dependency from a projection.
    dataset_level = job_event(load())["outputs"][0]["facets"]["columnLineage"]["dataset"]

    assert {entry["field"] for entry in dataset_level} == {"cust_id"}
    assert {entry["transformations"][0]["type"] for entry in dataset_level} == {INDIRECT}


def test_lineage_composes_through_chained_joins() -> None:
    # An intermediate dataframe is not a dataset anyone can query, so lineage
    # that stopped at one would answer no useful question.
    document = json.loads((ARTIO_ROOT / "examples/customer_dim_load.pipeline.json").read_text())
    document["pipeline"]["joins"].append({
        "name": "df_final", "left": "df_cust_acct", "right": "df_customers",
        "type": "left", "using": ["cust_id"],
    })
    document["pipeline"]["targets"][0]["block"] = "df_final"

    origins, _ = column_origins(parse_pipeline(document))

    assert {origin.dataset.name for origin in origins["df_final"]["acct_type"]} == {
        "landing/accounts/*.dat"
    }


def test_a_semi_join_contributes_no_columns_from_its_right_side() -> None:
    document = json.loads((ARTIO_ROOT / "examples/customer_dim_load.pipeline.json").read_text())
    document["pipeline"]["joins"][0]["type"] = "semi"

    origins, _ = column_origins(parse_pipeline(document))

    assert "acct_type" not in origins["df_cust_acct"]
    assert "email" in origins["df_cust_acct"]


# --- dataset naming ---------------------------------------------------------

def test_without_connections_a_dataset_says_what_it_does_not_know() -> None:
    # Inventing a host would produce a lineage graph pointing at the wrong
    # system, which is worse than admitting the pipeline names a connection.
    dataset = dataset_for_source(load().blocks[1])

    assert dataset.namespace == "connection://mainframe_landing"


def test_a_resolved_connection_names_the_system() -> None:
    connections = {
        "mainframe_landing": Connection(name="mainframe_landing", url="s3a://artio-orchestra-lake/landing")
    }

    dataset = dataset_for_source(load().blocks[1], connections)

    assert dataset.namespace == "s3a://artio-orchestra-lake"
    assert dataset.name == "landing/landing/accounts/*.dat"


def test_a_jdbc_connection_becomes_a_system_namespace() -> None:
    pipeline = load("orders_cdc_load")
    connections = {
        "postgres_oltp": Connection(
            name="postgres_oltp", url="jdbc:postgresql://db.example.com:5432/orders"
        )
    }

    dataset = dataset_for_source(pipeline.blocks[0], connections)

    assert dataset.namespace == "postgresql://db.example.com:5432"
    assert dataset.name == "orders.sales.orders_cdc"


def test_a_target_is_named_by_its_catalog_and_table() -> None:
    dataset = dataset_for_target(load().targets[0])

    assert dataset.namespace == "iceberg://polaris_prod"
    assert dataset.name == "gold.customer_dim"


def test_a_quality_dead_letter_table_is_a_lineage_output(validator) -> None:
    document = json.loads((ARTIO_ROOT / "examples/customer_dim_load.pipeline.json").read_text())
    document["pipeline"]["targets"][0]["quality"] = {
        "deadLetter": {
            "format": "iceberg",
            "catalog": "polaris_prod",
            "table": "quarantine.customer_rejected",
        },
        "onFailure": "quarantine",
        "columns": [{"column": "email", "kind": "notNull"}],
    }
    pipeline = parse_pipeline(document)
    event = job_event(pipeline)

    outputs = {(output["namespace"], output["name"]): output for output in event["outputs"]}
    dead_letter = pipeline.targets[0].quality.dead_letter
    key = ("{}://{}".format(dead_letter.format, dead_letter.catalog), dead_letter.table)

    assert key in outputs
    assert outputs[key]["facets"]["columnLineage"]
    check(validator, event, "JobEvent")


@pytest.mark.parametrize("kind", ["iceberg", "delta"])
def test_a_table_source_is_named_by_its_catalog_and_table(kind) -> None:
    document = {
        "name": "df_orders",
        "source": {"kind": kind, "catalog": "bronze", "table": "sales.orders"},
    }

    dataset = dataset_for_source(parse_pipeline({
        "version": "1.5",
        "pipeline": {
            "name": "zone_move",
            "blocks": [document],
            "targets": [],
        },
    }).blocks[0])

    assert dataset.namespace == "{}://bronze".format(kind)
    assert dataset.name == "sales.orders"


def test_a_sql_source_names_the_query_rather_than_a_table() -> None:
    # There is no table to name; pretending otherwise would invent a dataset.
    assert dataset_for_source(load().blocks[0]).name == "query:df_customers"


# --- job identity -----------------------------------------------------------

def test_the_job_records_the_commit_it_came_from() -> None:
    context = LineageContext(
        repository="https://bitbucket.org/xogtatech/pipelines",
        path="pipelines/customer.json",
        commit_sha="abc123def4567890",
    )

    facet = job_event(load(), context)["job"]["facets"]["sourceCodeLocation"]

    assert facet["version"] == "abc123def4567890"
    assert facet["type"] == "git"


def test_without_a_commit_no_source_location_is_claimed() -> None:
    assert "sourceCodeLocation" not in job_event(load())["job"]["facets"]


def test_the_namespace_is_configurable() -> None:
    event = job_event(load(), LineageContext(namespace="artio-orchestra.production"))

    assert event["job"]["namespace"] == "artio-orchestra.production"


# --- from a manifest --------------------------------------------------------

def manifest(status="succeeded", error=None):
    return {
        "manifestVersion": "1.0",
        "runId": "01924f1e-6d7b-7c3a-9f21-6b1f2c3d4e5f",
        "pipeline": {"name": "customer_dim_load", "commitSha": "abc123def4567890"},
        "mode": "run",
        "status": status,
        "startedAt": "2026-07-31T10:00:00Z",
        "finishedAt": "2026-07-31T10:01:02Z",
        "error": error,
    }


def test_a_finished_run_produces_start_and_complete(validator) -> None:
    events = events_for_manifest(load(), manifest())

    assert [event["eventType"] for event in events] == ["START", "COMPLETE"]
    for event in events:
        check(validator, event, "RunEvent")


def test_the_events_carry_the_manifest_s_times_and_run_id() -> None:
    events = events_for_manifest(load(), manifest())

    assert events[0]["eventTime"] == "2026-07-31T10:00:00Z"
    assert events[1]["eventTime"] == "2026-07-31T10:01:02Z"
    assert {event["run"]["runId"] for event in events} == {"01924f1e-6d7b-7c3a-9f21-6b1f2c3d4e5f"}


def test_a_failed_run_ends_with_fail_and_the_reason(validator) -> None:
    events = events_for_manifest(
        load(), manifest("failed", {"code": "TARGET_WRITE_FAILED", "message": "catalog down"})
    )

    assert events[-1]["eventType"] == "FAIL"
    assert events[-1]["run"]["facets"]["errorMessage"]["message"] == "catalog down"
    check(validator, events[-1], "RunEvent")


def test_a_run_still_going_has_no_terminal_event() -> None:
    events = events_for_manifest(load(), manifest("running"))

    assert [event["eventType"] for event in events] == ["START"]


def test_lineage_from_a_manifest_records_its_commit() -> None:
    # The manifest knows which commit ran; the caller knows the repository. The
    # facet needs both, so neither may overwrite the other.
    events = events_for_manifest(
        load(), manifest(), LineageContext(repository="https://bitbucket.org/xogtatech/pipelines")
    )

    facet = events[0]["job"]["facets"]["sourceCodeLocation"]
    assert facet["version"] == "abc123def4567890"
    assert facet["url"] == "https://bitbucket.org/xogtatech/pipelines"
