"""Row 24 check: the packaged application is composed and runnable.

The subprocess cases are the point of this file — they prove the installed
entrypoint works from a clean interpreter, which an in-process call cannot show:
a missing import or a broken `__main__` guard only appears when the module is
launched the way an operator launches it.
"""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from etl_engine.cli import EXIT_INVALID, EXIT_OK, EXIT_USAGE
from etl_engine.main import main

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
ARTIO_ROOT = Path(__file__).resolve().parents[3]
SOURCE_ROOT = REPOSITORY_ROOT / "engine/src"
EXAMPLE = ARTIO_ROOT / "examples/customer_dim_load.pipeline.json"


def launch(*argv, timeout=180):
    """Run the entrypoint in a fresh interpreter, as an operator would."""
    environment = {
        "PYTHONPATH": str(SOURCE_ROOT),
        "PATH": "/usr/bin:/bin",
        "HOME": str(Path.home()),
    }
    java_home = os.environ.get("JAVA_HOME")
    if java_home:
        environment["JAVA_HOME"] = java_home
        environment["PATH"] = "{}:/usr/bin:/bin".format(Path(java_home) / "bin")
    return subprocess.run(
        [sys.executable, "-m", "etl_engine.main", *argv],
        cwd=REPOSITORY_ROOT,
        env=environment,
        capture_output=True,
        text=True,
        timeout=timeout,
    )


# --- the packaged entrypoint ------------------------------------------------

def test_validate_runs_from_a_clean_interpreter() -> None:
    result = launch("validate", "--file", str(EXAMPLE))

    assert result.returncode == EXIT_OK, result.stderr
    assert "customer_dim_load is valid" in result.stdout


def test_plan_runs_from_a_clean_interpreter() -> None:
    result = launch("plan", "--file", str(EXAMPLE), "--json")

    assert result.returncode == EXIT_OK, result.stderr
    assert json.loads(result.stdout)["pipeline"] == "customer_dim_load"


def test_an_invalid_pipeline_exits_one(tmp_path: Path) -> None:
    document = json.loads(EXAMPLE.read_text())
    document["pipeline"]["joins"][0]["left"] = "df_missing"
    broken = tmp_path / "broken.json"
    broken.write_text(json.dumps(document))

    result = launch("validate", "--file", str(broken))

    assert result.returncode == EXIT_INVALID
    assert "JOIN_REFERENCE_NOT_FOUND" in result.stderr


def test_usage_failure_exits_two() -> None:
    result = launch("validate", "--file", "does-not-exist.json")

    assert result.returncode == EXIT_USAGE


def test_help_lists_every_command() -> None:
    result = launch("--help")

    for command in ("validate", "plan", "dry-run", "run"):
        assert command in result.stdout


# --- in-process wiring ------------------------------------------------------

def test_main_delegates_to_the_cli() -> None:
    assert main(["validate", "--file", str(EXAMPLE)]) == EXIT_OK


def test_run_requires_a_pipeline_source() -> None:
    with pytest.raises(SystemExit) as failure:
        main(["run"])

    assert failure.value.code == EXIT_USAGE


def test_run_refuses_two_pipeline_sources() -> None:
    # --file and --pipeline name different things; taking one silently would
    # make a run read something other than what was asked for.
    with pytest.raises(SystemExit) as failure:
        main(["run", "--file", str(EXAMPLE), "--pipeline", "pipelines/x.json"])

    assert failure.value.code == EXIT_USAGE


def test_source_registry_covers_every_reader() -> None:
    from etl_engine.sources import build_source_registry
    from etl_engine.sources.connections import MappingConnectionResolver

    registry = build_source_registry(object(), MappingConnectionResolver({}))

    # Mainframe formats included: Cobrix reads what Spark has no reader for.
    assert registry.supported == (
        "delta",
        "file/avro", "file/csv", "file/ebcdic", "file/fixed", "file/orc", "file/parquet",
        "iceberg", "jdbc", "odbc",
    )


def test_connections_are_parsed_from_the_documented_shape() -> None:
    from etl_engine.sources import parse_connections

    connections = parse_connections({
        "connections": {
            "oracle_crm": {
                "url": "jdbc:oracle:thin:@host:1521/CRM",
                "driver": "oracle.jdbc.OracleDriver",
                "properties": {"user": "etl_reader", "password": "hunter2"},
            },
            "lake": {"url": "s3a://artio-orchestra-lake/landing"},
        }
    })

    assert connections["oracle_crm"].driver == "oracle.jdbc.OracleDriver"
    assert connections["lake"].driver is None
    # The credential is carried, and the repr still refuses to show it.
    assert connections["oracle_crm"].properties["password"] == "hunter2"
    assert "hunter2" not in repr(connections["oracle_crm"])


def test_fetching_without_repository_configuration_is_a_usage_error(monkeypatch) -> None:
    from etl_engine.fetcher.bitbucket import HttpError
    from etl_engine.fetcher.http import fetcher_from_environment

    for variable in ("BITBUCKET_WORKSPACE", "BITBUCKET_REPOSITORY"):
        monkeypatch.delenv(variable, raising=False)

    with pytest.raises(HttpError, match="BITBUCKET_WORKSPACE"):
        fetcher_from_environment()


def test_a_fetch_failure_exits_two(monkeypatch, capsys) -> None:
    # Exit 2, not 1: the pipeline was never read, so it cannot be called wrong.
    for variable in ("BITBUCKET_WORKSPACE", "BITBUCKET_REPOSITORY"):
        monkeypatch.delenv(variable, raising=False)

    assert main(["run", "--pipeline", "pipelines/customer.json"]) == EXIT_USAGE


# --- a real run, end to end -------------------------------------------------

def local_run_pipeline(root: Path) -> Path:
    """A CSV source and one append target, written without needing Spark."""
    (root / "data").mkdir()
    (root / "data" / "customers.csv").write_text("cust_id,email\n1,ada@example.com\n2,bo@example.com\n")
    (root / "connections.json").write_text(json.dumps({
        "connections": {"lake": {"url": str(root / "data")}}
    }))
    document = {
        "version": "1.0",
        "pipeline": {
            "name": "local_smoke",
            "blocks": [{
                "name": "df_customers",
                "source": {
                    "kind": "file", "connection": "lake", "format": "csv",
                    "path": "customers.csv", "options": {"header": True},
                },
                "columns": [
                    {"name": "cust_id", "type": "bigint", "keep": True},
                    {"name": "email", "type": "string", "keep": True,
                     "transform": {"fn": "upper"}},
                ],
            }],
            "targets": [{
                "block": "df_customers",
                "format": "iceberg",
                "catalog": "spark_catalog",
                "table": "default.customers_out",
                "load": {"mode": "append"},
            }],
        },
    }
    path = root / "pipeline.json"
    path.write_text(json.dumps(document))
    return path


def test_a_run_executes_sources_and_records_what_it_did(tmp_path: Path) -> None:
    """The composition, exercised for real in a fresh interpreter.

    The write itself cannot succeed here: Spark's session catalog is a v1
    catalog and the writer commits through the table format, which needs
    Iceberg. That is the honest boundary of this environment — everything up to
    the commit runs, and the failure is typed and recorded rather than swallowed.
    """
    from jsonschema import Draft202012Validator

    pipeline_path = local_run_pipeline(tmp_path)

    result = launch(
        "run", "--file", str(pipeline_path),
        "--connections-file", str(tmp_path / "connections.json"),
        "--manifest-dir", str(tmp_path / "manifests"),
        "--master", "local[1]",
        timeout=600,
    )

    assert result.returncode == EXIT_INVALID
    assert "TARGET_WRITE_FAILED" in result.stderr

    written = list((tmp_path / "manifests").glob("*.json"))
    assert len(written) == 1, "the running manifest is replaced in place, not duplicated"
    manifest = json.loads(written[0].read_text())

    schema = json.loads((ARTIO_ROOT / "schemas/run-manifest.schema.json").read_text())
    assert not list(Draft202012Validator(schema).iter_errors(manifest))
    assert manifest["status"] == "failed"
    assert manifest["pipeline"]["commitSha"] == "local"
    # The source ran; the write is where it stopped.
    assert [(stage["name"], stage["status"]) for stage in manifest["stages"]] == [
        ("df_customers", "succeeded"),
        ("df_customers -> default.customers_out", "failed"),
    ]
