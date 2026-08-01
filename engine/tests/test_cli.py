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
EXAMPLE = REPOSITORY_ROOT / "examples/customer_dim_load.pipeline.json"
CDC_EXAMPLE = REPOSITORY_ROOT / "examples/orders_cdc_load.pipeline.json"


def run(*argv):
    out, err = io.StringIO(), io.StringIO()
    code = main(list(argv), out=out, err=err)
    return code, out.getvalue(), err.getvalue()


def write(tmp_path: Path, document, name: str = "pipeline.json") -> Path:
    path = tmp_path / name
    path.write_text(json.dumps(document), encoding="utf-8")
    return path


def example(name: str = "customer_dim_load"):
    return json.loads((REPOSITORY_ROOT / "examples/{}.pipeline.json".format(name)).read_text())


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


def test_evidence_output_requires_raaga_context(tmp_path: Path) -> None:
    code, _, err = run(
        "run", "--file", str(EXAMPLE), "--evidence-out", str(tmp_path / "evidence.json")
    )

    assert code == EXIT_USAGE
    assert "--evidence-out requires --raaga-context" in err


# --- dry-run ----------------------------------------------------------------

FIXTURES = REPOSITORY_ROOT / "examples/fixtures/customer_dim_load"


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
            "mainframe_landing": {"url": "s3a://raaga-lake/landing"},
        }
    }, "connections.json")

    _, out, _ = run("lineage", "--file", str(EXAMPLE), "--connections-file", str(connections))

    namespaces = {dataset["namespace"] for dataset in json.loads(out)["inputs"]}
    assert "s3a://raaga-lake" in namespaces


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
