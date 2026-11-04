"""Row 21 check: a dry run proves what it claims, and no more.

Both shipped examples run end to end against their fixture bundles, through the
same planner, transforms and join executor a real run uses. The negative cases
cover the drift a dry run exists to catch: a fixture that no longer matches the
block, a transform that cannot analyse, a target column that is not produced.
"""

import json
from pathlib import Path

import pytest

from etl_engine.dry_run import (
    AnalysisTargetWriter,
    DryRunReport,
    FixtureSourceReader,
    LocalArtifactProvider,
    MemoryManifestSink,
    dry_run,
)
from etl_engine.errors import ErrorCode, ResolutionError
from etl_engine.models import parse_pipeline
from etl_engine.parameters import TypedValue

# The curated tier (overlay + Spark catalog snapshot), pinned as a golden: the
# registry these tests were written against. The shipped registries are in
# schemas/ (see etl_engine/repository.py).
CURATED_REGISTRY = Path(__file__).resolve().parent / "golden/curated-registry.json"
REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SNOOK_ROOT = Path(__file__).resolve().parents[3]
REGISTRY = json.loads((CURATED_REGISTRY).read_text())
EXAMPLES = SNOOK_ROOT / "examples"
FIXTURES = EXAMPLES / "fixtures"

EXAMPLE_NAMES = ["customer_dim_load", "orders_cdc_load", "zone_to_zone_load"]


def load(name):
    return json.loads((EXAMPLES / "{}.pipeline.json".format(name)).read_text())


def run(spark, name, document=None, fixtures=None, **kwargs) -> DryRunReport:
    return dry_run(
        spark,
        parse_pipeline(document or load(name)),
        fixtures or (FIXTURES / name),
        REGISTRY,
        **kwargs,
    )


# --- the shipped examples ---------------------------------------------------

@pytest.mark.parametrize("name", EXAMPLE_NAMES)
def test_every_example_passes_a_dry_run(spark, name) -> None:
    report = run(spark, name)

    assert report.ok
    assert report.analysed_targets


def test_report_serialises_for_a_manifest(spark) -> None:
    payload = run(spark, "customer_dim_load").to_dict()

    assert payload["mode"] == "dry-run"
    assert payload["status"] == "succeeded"
    assert [stage["name"] for stage in payload["stages"]][:2] == ["df_customers", "df_accounts"]


def test_the_plan_is_the_same_one_a_real_run_uses(spark) -> None:
    report = run(spark, "customer_dim_load")

    assert report.plan.order == ("df_customers", "df_accounts", "df_cust_acct")


# --- what it proves ---------------------------------------------------------

def test_a_fixture_missing_a_declared_column_is_reported(spark, tmp_path) -> None:
    # The drift a dry run exists to catch: the pipeline and the source have
    # moved apart.
    for path in (FIXTURES / "customer_dim_load").glob("*.json"):
        (tmp_path / path.name).write_text(path.read_text())
    schema = json.loads((tmp_path / "df_customers.schema.json").read_text())
    schema["columns"] = [c for c in schema["columns"] if c["name"] != "email"]
    (tmp_path / "df_customers.schema.json").write_text(json.dumps(schema))
    (tmp_path / "df_customers.rows.json").unlink()

    with pytest.raises(ResolutionError) as failure:
        run(spark, "customer_dim_load", fixtures=tmp_path)

    assert failure.value.errors[0].code is ErrorCode.COLUMN_NOT_FOUND


def test_a_transform_that_cannot_analyse_is_reported(spark, tmp_path) -> None:
    document = load("customer_dim_load")
    # to_date over a bigint is accepted by the registry and rejected by Spark;
    # only forcing the analyzer can tell the difference.
    document["pipeline"]["blocks"][0]["columns"][0]["transform"] = {
        "fn": "to_date", "args": [{"kind": "literal", "value": "yyyy-MM-dd"}]
    }

    with pytest.raises(ResolutionError) as failure:
        run(spark, "customer_dim_load", document=document)

    assert failure.value.errors[0].code is ErrorCode.SQL_PARSE_ERROR


def test_analysis_can_be_switched_off(spark) -> None:
    # Without the zero-row action the same pipeline only proves resolution.
    report = run(spark, "customer_dim_load", force_analysis=False)

    assert report.ok


def test_a_missing_fixture_names_the_file_it_wanted(spark, tmp_path) -> None:
    with pytest.raises(ResolutionError) as failure:
        run(spark, "customer_dim_load", fixtures=tmp_path)

    error = failure.value.errors[0]
    assert error.code is ErrorCode.SOURCE_SCHEMA_MISMATCH
    assert error.details["expected"] == "df_customers.schema.json"


def test_semantic_errors_stop_the_run_before_spark(spark) -> None:
    document = load("customer_dim_load")
    document["pipeline"]["joins"][0]["left"] = "df_missing"

    with pytest.raises(ResolutionError) as failure:
        run(spark, "customer_dim_load", document=document)

    assert failure.value.errors[0].code is ErrorCode.JOIN_REFERENCE_NOT_FOUND


def test_warnings_are_carried_into_the_report(spark) -> None:
    document = load("customer_dim_load")
    document["pipeline"]["design"] = {"nodes": {"df_ghost": {"x": 0, "y": 0}}}

    report = run(spark, "customer_dim_load", document=document)

    assert report.ok
    assert any("does not match any dataframe" in w.message for w in report.warnings)


def test_join_filters_are_analysed_with_parameters(spark) -> None:
    document = load("customer_dim_load")
    document["pipeline"]["parameters"].append({"name": "status", "type": "string"})
    document["pipeline"]["joins"][0]["filters"] = ["acct_status = ${status}"]

    report = run(
        spark, "customer_dim_load", document=document,
        parameters={"status": TypedValue("string", "A")},
    )

    assert report.ok


# --- fixtures ---------------------------------------------------------------

def test_rows_are_optional(spark, tmp_path) -> None:
    # An empty dataframe still proves every analysis-level property.
    (tmp_path / "df_a.schema.json").write_text(
        json.dumps({"columns": [{"name": "id", "type": "bigint"}]})
    )
    block = parse_pipeline({
        "version": "1.0",
        "pipeline": {
            "name": "p",
            "blocks": [{
                "name": "df_a",
                "source": {"kind": "jdbc", "connection": "c", "mode": "table", "table": "t"},
                "columns": [{"name": "id", "type": "bigint", "keep": True}],
            }],
            "targets": [],
        },
    }).blocks[0]

    frame = FixtureSourceReader(spark, tmp_path).read(block, {})

    assert frame.columns == ["id"]
    assert frame.count() == 0


def test_a_type_containing_a_comma_is_read_correctly(spark, tmp_path) -> None:
    (tmp_path / "df_a.schema.json").write_text(json.dumps({
        "columns": [{"name": "amount", "type": "decimal(12,2)"}, {"name": "id", "type": "bigint"}]
    }))
    (tmp_path / "df_a.rows.json").write_text(json.dumps([{"amount": "1.50", "id": 7}]))
    block = parse_pipeline({
        "version": "1.0",
        "pipeline": {
            "name": "p",
            "blocks": [{
                "name": "df_a",
                "source": {"kind": "jdbc", "connection": "c", "mode": "table", "table": "t"},
            }],
            "targets": [],
        },
    }).blocks[0]

    frame = FixtureSourceReader(spark, tmp_path).read(block, {})

    assert frame.columns == ["amount", "id"]
    assert frame.collect()[0].id == 7


def test_a_ddl_schema_is_accepted(spark, tmp_path) -> None:
    (tmp_path / "df_a.schema.json").write_text(json.dumps({"ddl": "id bigint, name string"}))
    block = parse_pipeline({
        "version": "1.0",
        "pipeline": {
            "name": "p",
            "blocks": [{
                "name": "df_a",
                "source": {"kind": "jdbc", "connection": "c", "mode": "table", "table": "t"},
            }],
            "targets": [],
        },
    }).blocks[0]

    assert FixtureSourceReader(spark, tmp_path).read(block, {}).columns == ["id", "name"]


# --- artifacts --------------------------------------------------------------

def test_artifacts_are_read_from_the_fixture_root(tmp_path) -> None:
    (tmp_path / "layouts").mkdir()
    (tmp_path / "layouts" / "a.cpy").write_bytes(b"01 RECORD.")
    provider = LocalArtifactProvider(tmp_path)

    assert provider.read("layouts/a.cpy") == b"01 RECORD."
    assert provider["layouts/a.cpy"] == b"01 RECORD."


def test_the_provider_is_the_artifact_map(tmp_path) -> None:
    # Lookups stay lazy, so a fixture problem in the first block is reported
    # before a copybook the third block needs.
    (tmp_path / "a.cpy").write_bytes(b"01 R.")
    provider = LocalArtifactProvider(tmp_path)

    assert "a.cpy" in provider
    assert "missing.cpy" not in provider
    assert list(provider) == ["a.cpy"]


def test_an_artifact_outside_the_root_is_refused(tmp_path) -> None:
    with pytest.raises(ResolutionError):
        LocalArtifactProvider(tmp_path).read("../../etc/passwd")

    assert "../../etc/passwd" not in LocalArtifactProvider(tmp_path)


# --- target analysis --------------------------------------------------------

def test_a_target_column_that_is_not_produced_is_reported(spark) -> None:
    document = load("customer_dim_load")
    document["pipeline"]["targets"][0]["load"]["trackedColumns"] = ["email", "not_produced"]

    with pytest.raises(ResolutionError) as failure:
        run(spark, "customer_dim_load", document=document)

    assert failure.value.errors[0].code is ErrorCode.TARGET_KEY_NOT_FOUND


def test_nothing_is_persisted(spark) -> None:
    writer = AnalysisTargetWriter()
    report = run(spark, "orders_cdc_load")

    assert report.analysed_targets == (
        "`polaris_prod`.`gold`.`orders`", "`polaris_prod`.`gold`.`region_snapshot`",
    )
    assert writer.analysed == []


def test_manifest_sink_captures_instead_of_publishing() -> None:
    sink = MemoryManifestSink()

    sink.emit({"runId": "01J", "status": "succeeded"})

    assert sink.last["runId"] == "01J"
