"""Rows 22 and 23: the run record contract, and the lifecycle that produces it.

Every manifest these tests build is validated against
`schemas/run-manifest.schema.json`, so the module and the contract cannot drift:
a field the recorder invents fails here, and so does one the schema requires and
the recorder forgets.
"""

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator
from jsonschema.exceptions import best_match

from etl_engine.errors import (
    ErrorCode,
    ResolutionError,
    RuntimeExecutionError,
    SemanticValidationError,
    ValidationError,
)
from etl_engine.interpreter.execute import ExecutionResult, StageResult
from etl_engine.manifest import (
    FileManifestSink,
    MemoryManifestSink,
    RunContext,
    RunRecorder,
    build_manifest,
    error_record,
    new_run_id,
    recorded_parameters,
)
from etl_engine.models import parse_pipeline
from etl_engine.parameters import TypedValue

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
ARTIO_ROOT = Path(__file__).resolve().parents[3]
SCHEMA = json.loads((ARTIO_ROOT / "schemas/run-manifest.schema.json").read_text())
VALIDATOR = Draft202012Validator(SCHEMA)

START = datetime(2026, 7, 30, 10, 0, 0, tzinfo=timezone.utc)
END = START + timedelta(seconds=62)
RUN_ID = "01924f1e-6d7b-7c3a-9f21-6b1f2c3d4e5f"
SHA = "abc123def4567890abc123def4567890abc123de"


def pipeline(name="customer_dim_load"):
    return parse_pipeline(
        json.loads((ARTIO_ROOT / "examples/{}.pipeline.json".format(name)).read_text())
    )


def context(mode="run"):
    return RunContext(
        pipeline_name="customer_dim_load",
        commit_sha=SHA,
        mode=mode,
        path="pipelines/customer.json",
        ref="main",
    )


def execution(status="succeeded", rows=None):
    return ExecutionResult(
        pipeline_name="customer_dim_load",
        status=status,
        stages=(
            StageResult("df_customers", "block", "succeeded", 1.25, cached=True),
            StageResult("df_accounts", "block", "succeeded", 0.5),
            StageResult("df_cust_acct", "join", "succeeded", 0.75),
            StageResult(
                "df_cust_acct -> gold.customer_dim", "target", "succeeded", 4.0,
                rows_written=rows,
            ),
        ),
    )


def clock_of(*moments):
    values = iter(moments)
    return lambda: next(values)


def validate(manifest) -> None:
    errors = list(VALIDATOR.iter_errors(manifest))
    assert not errors, best_match(iter(errors)).message


# --- the contract -----------------------------------------------------------

def test_a_successful_manifest_validates() -> None:
    manifest = build_manifest(
        context(), pipeline(), execution(rows=1200),
        parameters={"watermark": TypedValue("timestamp", START)},
        run_id=RUN_ID, started_at=START, finished_at=END,
    )

    validate(manifest)
    assert manifest["status"] == "succeeded"
    assert manifest["startedAt"] == "2026-07-30T10:00:00Z"
    assert manifest["finishedAt"] == "2026-07-30T10:01:02Z"


def test_iceberg_target_binds_snapshot_and_manifest_list() -> None:
    completed = execution(rows=1200)
    stages = list(completed.stages)
    stages[-1] = StageResult(
        "df_cust_acct -> gold.customer_dim",
        "target",
        "succeeded",
        4.0,
        rows_written=1200,
        details={
            "snapshotId": 918273645,
            "manifestListPath": "s3://warehouse/metadata/snap-918273645.avro",
        },
    )
    manifest = build_manifest(
        context(),
        pipeline(),
        ExecutionResult(completed.pipeline_name, completed.status, tuple(stages)),
        run_id=RUN_ID,
        started_at=START,
        finished_at=END,
    )

    validate(manifest)
    assert manifest["targets"][0]["snapshotId"] == 918273645
    assert manifest["targets"][0]["manifestListPath"].endswith(".avro")


def test_target_manifest_records_the_physical_write_action() -> None:
    completed = execution()
    stages = list(completed.stages)
    stages[-1] = StageResult(
        "df_cust_acct -> gold.customer_dim",
        "target",
        "succeeded",
        4.0,
        details={"action": "append-v1-local"},
    )

    manifest = build_manifest(
        context(),
        pipeline(),
        ExecutionResult(completed.pipeline_name, completed.status, tuple(stages)),
        run_id=RUN_ID,
        started_at=START,
        finished_at=END,
    )

    validate(manifest)
    assert manifest["targets"][0]["action"] == "append-v1-local"


def test_a_failed_manifest_validates_and_carries_one_error() -> None:
    failure = SemanticValidationError([
        ValidationError(
            ErrorCode.JOIN_REFERENCE_NOT_FOUND,
            "/pipeline/joins/0/right",
            "Join 'df_cust_acct' references unknown dataframe 'df_accounts'.",
            {"reference": "df_accounts"},
        )
    ])

    manifest = build_manifest(
        context(), pipeline(), failure=failure,
        run_id=RUN_ID, started_at=START, finished_at=END,
    )

    validate(manifest)
    assert manifest["error"]["code"] == "JOIN_REFERENCE_NOT_FOUND"
    assert manifest["error"]["stage"] == "semantic"


def test_a_running_manifest_has_no_end_time() -> None:
    recorder = RunRecorder(context(), pipeline(), run_id=RUN_ID, clock=clock_of(START))

    manifest = recorder.start()

    validate(manifest)
    assert manifest["status"] == "running"
    assert manifest["finishedAt"] is None


def test_the_schema_rejects_a_finished_run_without_an_end_time() -> None:
    manifest = build_manifest(
        context(), pipeline(), execution(), run_id=RUN_ID, started_at=START, finished_at=END
    )
    manifest["finishedAt"] = None

    assert list(VALIDATOR.iter_errors(manifest))


def test_the_schema_rejects_a_failed_run_without_an_error() -> None:
    manifest = build_manifest(
        context(), pipeline(), execution(), run_id=RUN_ID, started_at=START, finished_at=END
    )
    manifest["status"] = "failed"

    assert list(VALIDATOR.iter_errors(manifest))


def test_the_schema_rejects_a_random_uuid_as_a_run_id() -> None:
    # A v4 would page out of order; the ID carries the creation time.
    manifest = build_manifest(
        context(), pipeline(), execution(), run_id=RUN_ID, started_at=START, finished_at=END
    )
    manifest["runId"] = "9f1e6d7b-4c3a-4f21-9b1f-2c3d4e5f6071"

    assert list(VALIDATOR.iter_errors(manifest))


def test_the_schema_rejects_an_unknown_field() -> None:
    manifest = build_manifest(
        context(), pipeline(), execution(), run_id=RUN_ID, started_at=START, finished_at=END
    )
    manifest["secretToken"] = "hunter2"

    assert list(VALIDATOR.iter_errors(manifest))


# --- run ids ----------------------------------------------------------------

def test_generated_ids_sort_by_creation_order() -> None:
    ids = [new_run_id() for _ in range(50)]

    assert ids == sorted(ids)
    assert len(set(ids)) == 50


def test_the_fallback_v7_sorts_within_one_millisecond(monkeypatch) -> None:
    """Python before 3.14 has no uuid.uuid7, and builds one by hand."""
    import uuid as uuid_module

    monkeypatch.delattr(uuid_module, "uuid7", raising=False)
    ids = [new_run_id() for _ in range(5000)]  # far more than one a millisecond

    assert ids == sorted(ids)
    assert len(set(ids)) == 5000
    assert all(uuid_module.UUID(i).version == 7 for i in ids)


def test_a_generated_id_satisfies_the_schema() -> None:
    manifest = build_manifest(
        context(), pipeline(), execution(), started_at=START, finished_at=END
    )

    validate(manifest)


# --- stages and targets -----------------------------------------------------

def test_stages_carry_kind_duration_and_cache_flag() -> None:
    manifest = build_manifest(
        context(), pipeline(), execution(), run_id=RUN_ID, started_at=START, finished_at=END
    )

    first = manifest["stages"][0]
    assert first == {
        "name": "df_customers", "kind": "block", "status": "succeeded",
        "durationSeconds": 1.25, "cached": True,
    }


def test_row_counts_appear_only_when_a_writer_reported_them() -> None:
    without = build_manifest(context(), pipeline(), execution(), started_at=START, finished_at=END)
    with_rows = build_manifest(
        context(), pipeline(), execution(rows=1200), started_at=START, finished_at=END
    )

    assert "rowsWritten" not in without["stages"][3]
    assert with_rows["stages"][3]["rowsWritten"] == 1200
    assert with_rows["targets"][0]["rowsWritten"] == 1200


def test_every_declared_target_appears_even_when_unreached() -> None:
    # "Not written" and "not in the manifest" must not look the same.
    manifest = build_manifest(
        context(), pipeline("orders_cdc_load"),
        failure=RuntimeExecutionError([
            ValidationError(ErrorCode.CONNECTION_UNAVAILABLE, "/pipeline/blocks", "gone")
        ]),
        started_at=START, finished_at=END,
    )
    manifest["pipeline"]["name"] = "orders_cdc_load"

    validate(manifest)
    assert [target["status"] for target in manifest["targets"]] == ["skipped", "skipped"]
    assert [target["mode"] for target in manifest["targets"]] == ["cdc", "overwrite"]


# --- errors -----------------------------------------------------------------

@pytest.mark.parametrize("code,retryable", [
    (ErrorCode.CONNECTION_UNAVAILABLE, True),
    (ErrorCode.WRITE_CONFLICT, True),
    (ErrorCode.FETCH_FAILED, True),
    (ErrorCode.JOIN_KEY_NOT_FOUND, False),
    (ErrorCode.SCHEMA_VIOLATION, False),
])
def test_retryability_follows_the_code(code, retryable) -> None:
    failure = RuntimeExecutionError([ValidationError(code, "/x", "failed")])

    assert error_record(failure)["retryable"] is retryable


def test_an_unexpected_exception_is_recorded_without_a_traceback() -> None:
    record = error_record(ValueError("boom\n  File \"engine.py\", line 1\n    raise"))

    assert record["code"] == "UNEXPECTED_ERROR"
    assert record["retryable"] is False
    assert "File" not in record["message"]


def test_only_the_first_error_reaches_the_manifest() -> None:
    # A manifest is an operational record, not a validation report.
    failure = ResolutionError([
        ValidationError(ErrorCode.COLUMN_NOT_FOUND, "/a", "first"),
        ValidationError(ErrorCode.COLUMN_NOT_FOUND, "/b", "second"),
    ])

    assert error_record(failure)["message"] == "first"


# --- parameters -------------------------------------------------------------

def test_typed_parameters_are_flattened_to_json_scalars() -> None:
    from decimal import Decimal

    recorded = recorded_parameters({
        "watermark": TypedValue("timestamp", START),
        "limit": TypedValue("int", 10),
        "rate": TypedValue("decimal", Decimal("1.005")),
        "active": TypedValue("boolean", True),
    })

    assert recorded == {
        "watermark": "2026-07-30T10:00:00Z",
        "limit": 10,
        # A float would have lost the precision the parameter parser preserved.
        "rate": "1.005",
        "active": True,
    }


def test_plain_values_are_accepted_too() -> None:
    assert recorded_parameters({"watermark": "2026-07-30"}) == {"watermark": "2026-07-30"}


# --- sinks ------------------------------------------------------------------

def test_the_recorder_emits_at_start_and_at_the_end() -> None:
    sink = MemoryManifestSink()
    recorder = RunRecorder(
        context(), pipeline(), sink=sink, run_id=RUN_ID, clock=clock_of(START, END)
    )

    recorder.start()
    recorder.succeeded(execution())

    assert [manifest["status"] for manifest in sink.manifests] == ["running", "succeeded"]
    validate(sink.last)


def test_a_failure_emits_a_failed_manifest_with_the_stages_that_ran() -> None:
    sink = MemoryManifestSink()
    recorder = RunRecorder(
        context(), pipeline(), sink=sink, run_id=RUN_ID, clock=clock_of(START, END)
    )
    recorder.start()

    recorder.failed(
        RuntimeExecutionError([
            ValidationError(ErrorCode.TARGET_WRITE_FAILED, "/pipeline/targets/0", "catalog down")
        ]),
        execution(),
    )

    validate(sink.last)
    assert sink.last["status"] == "failed"
    assert len(sink.last["stages"]) == 4


def test_a_cancelled_run_is_recorded() -> None:
    recorder = RunRecorder(context(), pipeline(), run_id=RUN_ID, clock=clock_of(START, END))

    manifest = recorder.cancelled()

    validate(manifest)
    assert manifest["status"] == "cancelled"


def test_a_recorder_without_a_sink_still_builds() -> None:
    recorder = RunRecorder(context(), pipeline(), run_id=RUN_ID, clock=clock_of(START, END))

    validate(recorder.succeeded(execution()))


def test_the_file_sink_replaces_the_running_manifest(tmp_path: Path) -> None:
    sink = FileManifestSink(tmp_path / "runs")
    recorder = RunRecorder(
        context(), pipeline(), sink=sink, run_id=RUN_ID, clock=clock_of(START, END)
    )

    recorder.start()
    recorder.succeeded(execution())

    written = json.loads((tmp_path / "runs" / "{}.json".format(RUN_ID)).read_text())
    assert written["status"] == "succeeded"
    assert list((tmp_path / "runs").iterdir()) == [tmp_path / "runs" / "{}.json".format(RUN_ID)]


def test_a_dry_run_manifest_says_so() -> None:
    manifest = build_manifest(
        context(mode="dry-run"), pipeline(), execution(),
        run_id=RUN_ID, started_at=START, finished_at=END,
    )

    validate(manifest)
    assert manifest["mode"] == "dry-run"


def test_a_working_copy_run_is_marked_local() -> None:
    # `local` is accepted by the schema and must not be mistaken for a SHA: a
    # run against a working copy is not reproducible.
    manifest = build_manifest(
        RunContext(pipeline_name="customer_dim_load", commit_sha="local"),
        pipeline(), execution(), run_id=RUN_ID, started_at=START, finished_at=END,
    )

    validate(manifest)
    assert manifest["pipeline"]["commitSha"] == "local"


def test_an_arbitrary_string_is_still_not_a_commit() -> None:
    manifest = build_manifest(
        RunContext(pipeline_name="customer_dim_load", commit_sha="local"),
        pipeline(), execution(), run_id=RUN_ID, started_at=START, finished_at=END,
    )
    manifest["pipeline"]["commitSha"] = "HEAD~1"

    assert list(VALIDATOR.iter_errors(manifest))


def test_a_partial_run_records_the_stage_that_failed() -> None:
    partial = ExecutionResult(
        pipeline_name="customer_dim_load",
        status="failed",
        stages=(
            StageResult("df_customers", "block", "succeeded", 1.0),
            StageResult("df_cust_acct -> gold.customer_dim", "target", "failed", 0.2),
        ),
    )

    manifest = build_manifest(
        context(), pipeline(), partial,
        failure=RuntimeExecutionError([
            ValidationError(ErrorCode.TARGET_WRITE_FAILED, "/pipeline/targets/0", "catalog down")
        ]),
        run_id=RUN_ID, started_at=START, finished_at=END,
    )

    validate(manifest)
    assert [stage["status"] for stage in manifest["stages"]] == ["succeeded", "failed"]
