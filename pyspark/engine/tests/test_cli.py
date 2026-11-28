"""Row 14 check: exit codes are part of the contract.

CI gates on these, so 0/1/2 are asserted directly. 1 means "your pipeline is
wrong"; 2 means "the check could not run" — conflating them would make a broken
gate look like a broken pipeline.
"""

import io
import json
from pathlib import Path

import pytest

from etl_engine.cli import EXIT_INVALID, EXIT_OK, EXIT_USAGE, main

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
ARTIO_ROOT = Path(__file__).resolve().parents[3]
EXAMPLE = ARTIO_ROOT / "examples/customer_dim_load.pipeline.json"
CDC_EXAMPLE = ARTIO_ROOT / "examples/orders_cdc_load.pipeline.json"


def run(*argv):
    out, err = io.StringIO(), io.StringIO()
    code = main(list(argv), out=out, err=err)
    return code, out.getvalue(), err.getvalue()


def write(tmp_path: Path, document, name: str = "pipeline.json") -> Path:
    path = tmp_path / name
    path.write_text(json.dumps(document), encoding="utf-8")
    return path


def example(name: str = "customer_dim_load"):
    return json.loads((ARTIO_ROOT / "examples/{}.pipeline.json".format(name)).read_text())


def pricing(tmp_path: Path) -> Path:
    return write(tmp_path, {
        "environments": [{
            "name": "emr-prod",
            "executorHourUsd": 0.5,
            "driverHourUsd": 0.25,
            "scanPerTiBUsd": 5.0,
            "shufflePerTiBUsd": 1.0,
        }]
    }, "pricing.json")


def backfill_arguments(pipeline: Path, rates: Path):
    return (
        "run", "--file", str(pipeline),
        "--backfill-start", "2026-08-01T00:00:00Z",
        "--backfill-end", "2026-08-02T00:00:00Z",
        "--backfill-start-parameter", "window_start",
        "--backfill-end-parameter", "window_end",
        "--backfill-pricing-file", str(rates),
        "--backfill-environment", "emr-prod",
        "--backfill-max-cost", "0",
    )


def test_backfill_requires_the_complete_bounded_cost_contract() -> None:
    code, _, err = run(
        "run", "--file", str(EXAMPLE),
        "--backfill-start", "2026-08-01T00:00:00Z",
    )

    assert code == EXIT_USAGE
    assert "backfill requires start, end" in err


def test_backfill_cost_gate_runs_before_spark_launch(tmp_path: Path) -> None:
    document = example()
    document["pipeline"].setdefault("parameters", []).extend((
        {"name": "window_start", "type": "timestamp"},
        {"name": "window_end", "type": "timestamp"},
    ))
    pipeline = write(tmp_path, document)
    parameters = write(
        tmp_path, {"watermark": "2026-07-31T00:00:00Z"}, "parameters.json"
    )
    arguments = list(backfill_arguments(pipeline, pricing(tmp_path)))
    arguments.extend(("--parameters-file", str(parameters)))

    code, _, err = run(*arguments)

    assert code == EXIT_INVALID
    assert "backfill identity: backfill-" in err
    assert "backfill estimate" in err
    assert "exceeds the $0.00 ceiling" in err


def test_backfill_rejects_a_window_above_the_operator_bound(tmp_path: Path) -> None:
    arguments = list(backfill_arguments(EXAMPLE, pricing(tmp_path)))
    arguments[arguments.index("--backfill-end") + 1] = "2026-08-10T00:00:00Z"

    code, _, err = run(*arguments)

    assert code == EXIT_USAGE
    assert "maximum is 168.0" in err


# --- validate ---------------------------------------------------------------

def test_valid_pipeline_exits_zero() -> None:
    code, out, _ = run("validate", "--file", str(EXAMPLE))

    assert code == EXIT_OK
    assert "customer_dim_load is valid" in out


def test_valid_pipeline_json_output() -> None:
    code, out, _ = run("validate", "--file", str(EXAMPLE), "--json")

    assert code == EXIT_OK
    assert json.loads(out) == {"valid": True, "pipeline": "customer_dim_load"}


def test_structural_failure_exits_one(tmp_path: Path) -> None:
    document = example()
    document["pipeline"]["blocks"][0]["name"] = "Bad-Name"

    code, _, err = run("validate", "--file", str(write(tmp_path, document)))

    assert code == EXIT_INVALID
    assert "structural errors" in err


def test_semantic_failure_exits_one(tmp_path: Path) -> None:
    document = example()
    document["pipeline"]["joins"][0]["right"] = "df_missing"

    code, _, err = run("validate", "--file", str(write(tmp_path, document)))

    assert code == EXIT_INVALID
    assert "JOIN_REFERENCE_NOT_FOUND" in err


def test_every_error_is_reported_not_just_the_first(tmp_path: Path) -> None:
    document = example()
    document["pipeline"]["joins"][0]["right"] = "df_missing"
    document["pipeline"]["targets"][0]["block"] = "df_also_missing"

    code, _, err = run("validate", "--file", str(write(tmp_path, document)), "--json")
    reported = json.loads(err)

    assert code == EXIT_INVALID
    assert len(reported) == 2


def test_missing_file_exits_two() -> None:
    code, _, err = run("validate", "--file", "/nonexistent/pipeline.json")

    assert code == EXIT_USAGE
    assert "cannot read" in err


# --- preventive cost controls ----------------------------------------------

def test_cost_estimate_reports_each_target_environment(tmp_path: Path) -> None:
    code, out, _ = run(
        "cost-estimate",
        "--file", str(EXAMPLE),
        "--pricing-file", str(pricing(tmp_path)),
        "--json",
    )

    report = json.loads(out)
    assert code == EXIT_OK
    assert report["bytesScanned"] > 0
    assert report["shuffleBytes"] > 0
    assert report["environments"][0]["environment"] == "emr-prod"
    assert report["environments"][0]["estimatedUsd"] > 0


def test_cost_gate_fails_ci_when_ceiling_is_exceeded(tmp_path: Path) -> None:
    code, _, err = run(
        "cost-gate",
        "--file", str(EXAMPLE),
        "--pricing-file", str(pricing(tmp_path)),
        "--environment", "emr-prod",
        "--max-cost-per-run", "0",
    )

    assert code == EXIT_INVALID
    assert "cost gate failed" in err
    assert "ceiling" in err


def test_cost_gate_passes_within_policy(tmp_path: Path) -> None:
    code, out, _ = run(
        "cost-gate",
        "--file", str(EXAMPLE),
        "--pricing-file", str(pricing(tmp_path)),
        "--environment", "emr-prod",
        "--max-cost-per-run", "1000",
    )

    assert code == EXIT_OK
    assert "cost gate passed" in out


def test_unparsable_file_exits_one(tmp_path: Path) -> None:
    path = tmp_path / "broken.json"
    path.write_text("{not json", encoding="utf-8")

    code, _, err = run("validate", "--file", str(path))

    assert code == EXIT_INVALID
    assert "parse errors" in err


def test_duplicate_json_keys_exit_one(tmp_path: Path) -> None:
    path = tmp_path / "dupe.json"
    path.write_text('{"version": "1.0", "version": "1.0"}', encoding="utf-8")

    code, _, err = run("validate", "--file", str(path))

    assert code == EXIT_INVALID
    assert "DUPLICATE_JSON_KEY" in err


def test_warnings_do_not_fail_the_gate(tmp_path: Path) -> None:
    document = example()
    document["pipeline"]["blocks"].append({
        "name": "df_unused",
        "source": {"kind": "file", "connection": "c", "format": "parquet", "path": "a/*.parquet"},
    })

    code, out, err = run("validate", "--file", str(write(tmp_path, document)))

    assert code == EXIT_OK
    assert "is valid" in out
    assert "never joined or written" in err


# --- parameters -------------------------------------------------------------

def test_matching_parameters_pass(tmp_path: Path) -> None:
    parameters = write(tmp_path, {"watermark": "2026-07-31T13:00:00Z"}, "params.json")

    code, _, _ = run("validate", "--file", str(EXAMPLE), "--parameters-file", str(parameters))

    assert code == EXIT_OK


def test_missing_parameter_value_exits_one(tmp_path: Path) -> None:
    parameters = write(tmp_path, {}, "params.json")

    code, _, err = run("validate", "--file", str(EXAMPLE), "--parameters-file", str(parameters))

    assert code == EXIT_INVALID
    assert "PARAMETER_MISSING_VALUE" in err


def test_wrongly_typed_parameter_exits_one(tmp_path: Path) -> None:
    parameters = write(tmp_path, {"watermark": "2026-07-31T13:00:00"}, "params.json")

    code, _, err = run("validate", "--file", str(EXAMPLE), "--parameters-file", str(parameters))

    assert code == EXIT_INVALID
    assert "PARAMETER_TYPE_MISMATCH" in err


def test_missing_parameters_file_exits_two(tmp_path: Path) -> None:
    code, _, err = run("validate", "--file", str(EXAMPLE), "--parameters-file", "/nope.json")

    assert code == EXIT_USAGE
    assert "cannot read" in err


# --- plan -------------------------------------------------------------------

def test_plan_prints_execution_order() -> None:
    code, out, _ = run("plan", "--file", str(EXAMPLE))

    assert code == EXIT_OK
    assert "execution order:" in out
    assert out.index("df_customers") < out.index("df_cust_acct")


def test_plan_json_is_machine_readable() -> None:
    code, out, _ = run("plan", "--file", str(CDC_EXAMPLE), "--json", "--commit", "abc123")
    document = json.loads(out)

    assert code == EXIT_OK
    assert document["commitSha"] == "abc123"
    assert [node["name"] for node in document["nodes"]][0] == "df_orders"


def test_plan_refuses_an_invalid_pipeline(tmp_path: Path) -> None:
    document = example()
    document["pipeline"]["targets"][0]["block"] = "df_missing"

    code, out, err = run("plan", "--file", str(write(tmp_path, document)))

    assert code == EXIT_INVALID
    # Nothing is printed to stdout, so a piped consumer never sees a partial plan.
    assert out == ""
    assert "TARGET_REFERENCE_NOT_FOUND" in err


def test_plan_output_is_stable_between_runs() -> None:
    first = run("plan", "--file", str(EXAMPLE), "--json", "--commit", "abc")[1]
    second = run("plan", "--file", str(EXAMPLE), "--json", "--commit", "abc")[1]

    assert first == second


def test_registry_can_be_overridden(tmp_path: Path) -> None:
    empty = write(tmp_path, {"version": "1.0", "sparkVersion": "4.2", "functions": []}, "registry.json")

    code, _, err = run("validate", "--file", str(EXAMPLE), "--registry", str(empty))

    assert code == EXIT_INVALID
    assert "UNKNOWN_TRANSFORM" in err


def test_unknown_command_is_a_usage_error() -> None:
    with pytest.raises(SystemExit) as failure:
        main(["explode"])

    assert failure.value.code == EXIT_USAGE


def test_missing_required_argument_is_a_usage_error() -> None:
    with pytest.raises(SystemExit) as failure:
        main(["validate"])

    assert failure.value.code == EXIT_USAGE


def test_evidence_output_requires_artio_orchestra_context(tmp_path: Path) -> None:
    code, _, err = run(
        "run", "--file", str(EXAMPLE), "--evidence-out", str(tmp_path / "evidence.json")
    )

    assert code == EXIT_USAGE
    assert "--evidence-out requires --artio-orchestra-context" in err


# --- dry-run ----------------------------------------------------------------

FIXTURES = ARTIO_ROOT / "examples/fixtures/customer_dim_load"


def test_dry_run_requires_a_fixtures_directory() -> None:
    with pytest.raises(SystemExit) as failure:
        main(["dry-run", "--file", str(EXAMPLE)])

    assert failure.value.code == EXIT_USAGE


def test_a_missing_fixtures_directory_is_a_usage_error(tmp_path: Path) -> None:
    # Exit 2, not 1: the check could not run, the pipeline is not wrong. No
    # Spark session is started to find that out.
    code, _, err = run(
        "dry-run", "--file", str(EXAMPLE), "--fixtures", str(tmp_path / "absent")
    )

    assert code == EXIT_USAGE
    assert "fixtures directory not found" in err


def test_dry_run_validates_before_starting_spark(tmp_path: Path) -> None:
    document = example()
    document["pipeline"]["joins"][0]["left"] = "df_missing"

    code, _, err = run(
        "dry-run", "--file", str(write(tmp_path, document)), "--fixtures", str(FIXTURES)
    )

    assert code == EXIT_INVALID
    assert "JOIN_REFERENCE_NOT_FOUND" in err


# --- fixture scaffolding ----------------------------------------------------

def test_scaffold_fixtures_generates_source_schemas_and_rows(tmp_path: Path) -> None:
    fixtures = tmp_path / "fixtures"

    code, out, err = run(
        "scaffold-fixtures",
        "--file", str(EXAMPLE),
        "--output-dir", str(fixtures),
    )

    assert code == EXIT_OK
    assert err == ""
    assert "4 fixture files written" in out
    customers = json.loads((fixtures / "df_customers.schema.json").read_text())
    assert customers == {
        "columns": [
            {"name": "cust_id", "type": "bigint"},
            {"name": "email", "type": "string"},
            {"name": "updated_dt", "type": "timestamp"},
            {"name": "legacy_cd", "type": "string"},
        ]
    }
    assert json.loads((fixtures / "df_customers.rows.json").read_text()) == []


def test_scaffold_fixtures_refuses_to_overwrite_rows_without_force(tmp_path: Path) -> None:
    fixtures = tmp_path / "fixtures"
    assert run("scaffold-fixtures", "--file", str(EXAMPLE), "--output-dir", str(fixtures))[0] == EXIT_OK
    rows = fixtures / "df_customers.rows.json"
    rows.write_text('[{"cust_id":42}]\n', encoding="utf-8")

    code, _, err = run(
        "scaffold-fixtures",
        "--file", str(EXAMPLE),
        "--output-dir", str(fixtures),
    )

    assert code == EXIT_USAGE
    assert "refusing to overwrite" in err
    assert json.loads(rows.read_text()) == [{"cust_id": 42}]


def test_scaffold_fixtures_force_replaces_existing_bundle(tmp_path: Path) -> None:
    fixtures = tmp_path / "fixtures"
    fixtures.mkdir()
    (fixtures / "df_customers.schema.json").write_text("{}", encoding="utf-8")

    code, _, _ = run(
        "scaffold-fixtures",
        "--file", str(EXAMPLE),
        "--output-dir", str(fixtures),
        "--force",
    )

    assert code == EXIT_OK
    assert json.loads((fixtures / "df_customers.schema.json").read_text())["columns"]


# --- post-run skew report --------------------------------------------------

def spark_event_log(tmp_path: Path, skewed: bool = True) -> Path:
    events = [{
        "Event": "SparkListenerStageSubmitted",
        "Stage Info": {"Stage ID": 4, "Stage Attempt ID": 0, "Stage Name": "join customers"},
    }]
    durations = (1_000, 1_100, 900, 8_000 if skewed else 1_200)
    shuffle = (10, 10, 10, 180 if skewed else 12)
    for index, (duration, shuffle_mib) in enumerate(zip(durations, shuffle)):
        events.append({
            "Event": "SparkListenerTaskEnd",
            "Stage ID": 4,
            "Stage Attempt ID": 0,
            "Task End Reason": "Success",
            "Task Info": {"Task ID": index, "Index": index, "Failed": False},
            "Task Metrics": {
                "Executor Run Time": duration,
                "Shuffle Read Metrics": {
                    "Remote Bytes Read": shuffle_mib * 1024 * 1024,
                    "Local Bytes Read": 0,
                },
            },
        })
    path = tmp_path / "spark-events.json"
    path.write_text("".join(json.dumps(event) + "\n" for event in events), encoding="utf-8")
    return path


def test_skew_report_json_identifies_stage_and_hints(tmp_path: Path) -> None:
    code, out, err = run(
        "skew-report", "--event-log", str(spark_event_log(tmp_path)), "--json"
    )

    assert code == EXIT_OK
    assert err == ""
    report = json.loads(out)
    assert report["stagesAnalyzed"] == 1
    assert report["skewedStages"][0]["name"] == "join customers"
    assert report["skewedStages"][0]["hints"]


def test_skew_report_text_distinguishes_a_balanced_run(tmp_path: Path) -> None:
    code, out, err = run(
        "skew-report", "--event-log", str(spark_event_log(tmp_path, skewed=False))
    )

    assert code == EXIT_OK
    assert err == ""
    assert "0 of 1 analyzed stages flagged" in out


def test_skew_report_missing_event_log_is_a_usage_failure(tmp_path: Path) -> None:
    code, _, err = run("skew-report", "--event-log", str(tmp_path / "missing"))

    assert code == EXIT_USAGE
    assert "event log is not a readable file or directory" in err


# --- lineage ----------------------------------------------------------------

def test_lineage_emits_a_job_event() -> None:
    code, out, _ = run("lineage", "--file", str(EXAMPLE))

    event = json.loads(out)
    assert code == EXIT_OK
    assert event["job"]["name"] == "customer_dim_load"
    # A JobEvent, not a RunEvent: lineage is a property of the definition.
    assert "run" not in event


def test_lineage_reports_column_level_mapping() -> None:
    _, out, _ = run("lineage", "--file", str(EXAMPLE))

    fields = json.loads(out)["outputs"][0]["facets"]["columnLineage"]["fields"]

    assert set(fields) == {"cust_id", "email", "updated_dt", "acct_type", "acct_status"}


def test_lineage_needs_no_spark_or_run() -> None:
    # It is a pull-request gate like validate, so it must stay cheap.
    code, _, _ = run("lineage", "--file", str(CDC_EXAMPLE))

    assert code == EXIT_OK


def test_an_invalid_pipeline_produces_no_lineage(tmp_path: Path) -> None:
    document = example()
    document["pipeline"]["joins"][0]["left"] = "df_missing"

    code, out, err = run("lineage", "--file", str(write(tmp_path, document)))

    assert code == EXIT_INVALID
    assert out == ""
    assert "JOIN_REFERENCE_NOT_FOUND" in err


def test_connections_resolve_dataset_namespaces(tmp_path: Path) -> None:
    connections = write(tmp_path, {
        "connections": {
            "oracle_crm": {"url": "jdbc:oracle:thin:@crm.example.com:1521/CRM"},
            "mainframe_landing": {"url": "s3a://artio-orchestra-lake/landing"},
        }
    }, "connections.json")

    _, out, _ = run("lineage", "--file", str(EXAMPLE), "--connections-file", str(connections))

    namespaces = {dataset["namespace"] for dataset in json.loads(out)["inputs"]}
    assert "s3a://artio-orchestra-lake" in namespaces


def test_without_connections_namespaces_say_so() -> None:
    # Guessing a host would point the lineage graph at the wrong system.
    _, out, _ = run("lineage", "--file", str(EXAMPLE))

    namespaces = {dataset["namespace"] for dataset in json.loads(out)["inputs"]}
    assert namespaces == {"connection://oracle_crm", "connection://mainframe_landing"}


# --- allocation -------------------------------------------------------------

def test_an_explicit_conf_overrides_the_allocator(tmp_path: Path) -> None:
    # An operator overriding a computed setting has a reason the allocator
    # cannot see, so --conf is applied last.
    from etl_engine.allocation import allocate
    from etl_engine.cli import _conf_overrides
    from etl_engine.interpreter.plan import build_plan
    from etl_engine.models import parse_pipeline

    pipeline = parse_pipeline(example())
    allocation = allocate(build_plan(pipeline), pipeline)
    settings = dict(allocation.settings)
    settings.update(_conf_overrides(["spark.sql.shuffle.partitions=99"], io.StringIO()))

    assert allocation.settings["spark.sql.shuffle.partitions"] != "99"
    assert settings["spark.sql.shuffle.partitions"] == "99"


def test_a_malformed_conf_is_a_usage_error() -> None:
    from etl_engine.cli import _conf_overrides

    with pytest.raises(SystemExit) as failure:
        _conf_overrides(["not-a-pair"], io.StringIO())

    assert failure.value.code == EXIT_USAGE
