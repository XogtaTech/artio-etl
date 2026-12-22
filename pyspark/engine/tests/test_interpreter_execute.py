"""Row 19 check: node execution, join resolution and cache release.

Orchestration is tested through fake ports — the point of the port design is
that it can be. The Spark cases at the end cover what a fake cannot: that the
join, the filters and the projection produce the rows a pipeline author expects.
"""

import json
from pathlib import Path

import pytest

from etl_engine.errors import (
    ErrorCode,
    ResolutionError,
    RuntimeExecutionError,
)
from etl_engine.interpreter.execute import (
    CacheLedger,
    ExecutionResult,
    WriteResult,
    execute_plan,
)
from etl_engine.interpreter.plan import build_plan
from etl_engine.models import parse_pipeline
from etl_engine.parameters import TypedValue
from etl_engine.sources.connections import Connection, MappingConnectionResolver
from etl_engine.sources.files import FileSourceReader

# The curated tier (overlay + Spark catalog snapshot), pinned as a golden: the
# registry these tests were written against. The shipped registries are in
# schemas/ (see etl_engine/repository.py).
CURATED_REGISTRY = Path(__file__).resolve().parent / "golden/curated-registry.json"
REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
ARTIO_ROOT = Path(__file__).resolve().parents[3]
REGISTRY = json.loads((CURATED_REGISTRY).read_text())


def load(name="customer_dim_load"):
    return json.loads((ARTIO_ROOT / "examples/{}.pipeline.json".format(name)).read_text())


# --- fakes ------------------------------------------------------------------

class FakeFrame:
    """A dataframe stand-in that records the calls orchestration makes."""

    def __init__(self, columns, name="frame") -> None:
        self.columns = list(columns)
        self.name = name
        self.cached = False
        self.unpersisted = 0
        self.filters = []
        self.joined = None

    def cache(self):
        self.cached = True
        return self

    def unpersist(self):
        self.unpersisted += 1
        return self

    def select(self, *expressions):
        # Projection is covered by the transforms tests; here it only has to
        # keep the column list plausible for the join checks.
        selected = FakeFrame([str(expression) for expression in expressions], self.name)
        # A reordering select after a join must not lose what the join recorded.
        selected.joined = self.joined
        return selected

    def join(self, other, on, how):
        keys = list(on)
        columns = self.columns + [c for c in other.columns if c not in keys]
        result = FakeFrame(columns, "{}⋈{}".format(self.name, other.name))
        result.joined = (self.name, other.name, tuple(keys), how)
        return result

    def crossJoin(self, other):  # noqa: N802 - mirrors Spark's API
        result = FakeFrame(self.columns + other.columns, "{}×{}".format(self.name, other.name))
        result.joined = (self.name, other.name, (), "cross")
        return result

    def filter(self, condition):
        self.filters.append(condition)
        return self


class FakeReader:
    def __init__(self, frames) -> None:
        self.frames = frames
        self.read_order = []

    def read(self, block, artifacts):
        self.read_order.append(block.name)
        return self.frames[block.name]


class FakeWriter:
    def __init__(self, rows=None, fail_on=None, details=None) -> None:
        self.writes = []
        self.rows = rows
        self.fail_on = fail_on
        self.details = details or {}

    def write(self, dataframe, target):
        if self.fail_on == target.table:
            raise RuntimeError("catalog unavailable")
        self.writes.append((target.block, target.table, dataframe))
        return WriteResult(rows_written=self.rows, details=self.details)


def frames_for(document):
    """One fake frame per block, carrying the columns that block outputs."""
    frames = {}
    for block in document["pipeline"]["blocks"]:
        outputs = [
            column.get("alias") or column["name"]
            for column in block.get("columns", ())
            if column["keep"]
        ]
        frames[block["name"]] = FakeFrame(outputs, block["name"])
    return frames


def without_columns(document):
    """The same pipeline with projection removed.

    Projection and transforms are covered by the row 18 tests against real
    dataframes. Dropping the declarations here keeps orchestration testable with
    no Spark session at all, which is the property the port design exists for:
    the fake frames already carry the output columns the joins reason about.
    """
    stripped = json.loads(json.dumps(document))
    for block in stripped["pipeline"]["blocks"]:
        block.pop("columns", None)
    return stripped


def run(document, reader=None, writer=None, **kwargs) -> ExecutionResult:
    reader = reader or FakeReader(frames_for(document))
    pipeline = parse_pipeline(without_columns(document))
    plan = build_plan(pipeline)
    writer = writer or FakeWriter()
    return execute_plan(plan, pipeline, reader, writer, REGISTRY, **kwargs)


# --- orchestration ----------------------------------------------------------

def test_every_node_runs_in_plan_order() -> None:
    document = load()
    result = run(document)

    assert [stage.name for stage in result.stages][:3] == ["df_customers", "df_accounts", "df_cust_acct"]
    assert result.status == "succeeded"


def test_target_writer_metadata_reaches_the_stage_result() -> None:
    details = {
        "snapshotId": 918273645,
        "manifestListPath": "s3://warehouse/metadata/snap-918273645.avro",
    }

    result = run(load(), writer=FakeWriter(details=details))

    target = next(stage for stage in result.stages if stage.kind == "target")
    assert target.details == details


def test_sources_are_read_once_each() -> None:
    document = load()
    reader = FakeReader(frames_for(document))

    run(document, reader=reader)

    assert sorted(reader.read_order) == ["df_accounts", "df_customers"]


def test_targets_are_written_in_declaration_order() -> None:
    document = load()
    writer = FakeWriter()

    run(document, writer=writer)

    assert [write[1] for write in writer.writes] == [
        target["table"] for target in document["pipeline"]["targets"]
    ]


def test_write_metrics_are_recorded_when_the_writer_reports_them() -> None:
    result = run(load(), writer=FakeWriter(rows=42))

    target_stages = [stage for stage in result.stages if stage.kind == "target"]
    assert all(stage.rows_written == 42 for stage in target_stages)


def test_row_counts_are_absent_when_the_writer_does_not_report() -> None:
    # Counting rows can cost an extra action, so it is never done here.
    result = run(load())

    assert all(stage.rows_written is None for stage in result.stages)


def test_stage_durations_come_from_the_injected_clock() -> None:
    ticks = iter([0.0, 1.5] * 20)
    result = run(load(), clock=lambda: next(ticks))

    assert result.stages[0].duration_seconds == 1.5


def test_result_serialises_for_a_manifest() -> None:
    document = load()
    payload = run(document).to_dict()

    assert payload["pipeline"] == "customer_dim_load"
    assert payload["stages"][0]["kind"] == "block"


# --- joins ------------------------------------------------------------------

def test_join_uses_the_declared_keys_and_type() -> None:
    document = load()
    frames = frames_for(document)
    writer = FakeWriter()

    run(document, reader=FakeReader(frames), writer=writer)

    joined = writer.writes[0][2].joined
    declared = document["pipeline"]["joins"][0]
    assert joined == ("df_customers", "df_accounts", tuple(declared["using"]), declared["type"])


def test_a_missing_join_key_is_a_resolution_error() -> None:
    document = load()
    document["pipeline"]["joins"][0]["using"] = ["not_a_column"]

    with pytest.raises(ResolutionError) as failure:
        run(document)

    assert failure.value.errors[0].code is ErrorCode.JOIN_KEY_NOT_FOUND


def test_duplicate_non_key_columns_fail_rather_than_becoming_ambiguous() -> None:
    # Spark would keep both and make every later reference ambiguous; this is
    # intentionally stricter (blueprint §3.4).
    document = load()
    document["pipeline"]["blocks"][1]["columns"].append(
        {"name": "email", "type": "string", "keep": True}
    )

    with pytest.raises(ResolutionError) as failure:
        run(document)

    assert failure.value.errors[0].code is ErrorCode.AMBIGUOUS_JOIN_OUTPUT


def test_semi_joins_may_share_non_key_columns() -> None:
    # A semi join contributes only its left input's columns, so there is no
    # ambiguity to report.
    document = load()
    document["pipeline"]["joins"][0]["type"] = "semi"
    document["pipeline"]["blocks"][1]["columns"].append(
        {"name": "email", "type": "string", "keep": True}
    )

    assert run(document).status == "succeeded"


def test_join_filters_render_parameters_as_escaped_sql_literals() -> None:
    document = load()
    document["pipeline"]["joins"][0]["filters"] = ["acct_status <> ${excluded}"]
    writer = FakeWriter()

    run(
        document,
        writer=writer,
        parameters={"excluded": TypedValue("string", "CLOSED'; DROP TABLE t --")},
    )

    # The quote is escaped by the renderer, so the predicate cannot be closed.
    assert writer.writes[0][2].filters == [
        "acct_status <> 'CLOSED\\'; DROP TABLE t --'"
    ]


def test_cross_join_with_keys_is_refused() -> None:
    document = load()
    document["pipeline"]["joins"][0]["type"] = "cross"

    with pytest.raises(ResolutionError) as failure:
        run(document)

    assert failure.value.errors[0].code is ErrorCode.JOIN_KEY_NOT_FOUND


# --- caching ----------------------------------------------------------------

def cached_document():
    """A source consumed by one join and one target, so the planner caches it."""
    document = load()
    document["pipeline"]["targets"].append({
        "block": "df_customers",
        "format": "iceberg",
        "catalog": "artio-orchestra",
        "table": "artio-orchestra.stg.customers",
        "load": {"mode": "append"},
    })
    return document


def test_a_multiply_consumed_source_is_cached() -> None:
    document = cached_document()
    frames = frames_for(document)

    result = run(document, reader=FakeReader(frames))

    assert result.stage("df_customers").cached is True


def test_a_cached_frame_is_released_after_its_last_consumer() -> None:
    document = cached_document()
    frames = frames_for(document)
    writer = FakeWriter()

    run(document, reader=FakeReader(frames), writer=writer)

    # Two writes happened, and nothing is still held afterwards.
    assert len(writer.writes) == 2
    assert frames["df_customers"].unpersisted >= 1


def test_a_failed_run_releases_every_cached_frame() -> None:
    document = cached_document()
    frames = frames_for(document)
    writer = FakeWriter(fail_on=document["pipeline"]["targets"][0]["table"])

    with pytest.raises(RuntimeExecutionError):
        run(document, reader=FakeReader(frames), writer=writer)

    assert frames["df_customers"].unpersisted >= 1


def test_a_write_failure_is_a_typed_error() -> None:
    document = load()
    writer = FakeWriter(fail_on=document["pipeline"]["targets"][0]["table"])

    with pytest.raises(RuntimeExecutionError) as failure:
        run(document, writer=writer)

    assert failure.value.errors[0].code is ErrorCode.TARGET_WRITE_FAILED


# --- the ledger in isolation ------------------------------------------------

def ledger_for(document) -> CacheLedger:
    return CacheLedger(build_plan(parse_pipeline(document)))


def test_release_cascades_upstream() -> None:
    # The join's inputs are only free once the join itself is fully consumed.
    document = load()
    ledger = ledger_for(document)
    customers, join = FakeFrame(["cust_id"]), FakeFrame(["cust_id"])
    ledger.hold("df_customers", customers)
    ledger.hold("df_cust_acct", join)

    ledger.finish("df_cust_acct")

    assert customers.unpersisted == 1
    assert join.unpersisted == 1


def test_a_frame_with_consumers_left_is_not_released() -> None:
    ledger = ledger_for(cached_document())
    customers = FakeFrame(["cust_id"])
    ledger.hold("df_customers", customers)

    ledger.finish("df_customers")  # the extra target only

    assert customers.unpersisted == 0
    assert ledger.remaining("df_customers") == 1


def test_a_self_join_decrements_twice() -> None:
    document = load()
    document["pipeline"]["joins"] = [{
        "name": "df_self",
        "left": "df_customers",
        "right": "df_customers",
        "type": "inner",
        "using": ["cust_id"],
    }]
    document["pipeline"]["targets"] = [{
        "block": "df_self",
        "format": "iceberg",
        "catalog": "artio-orchestra",
        "table": "artio-orchestra.dim.self",
        "load": {"mode": "append"},
    }]
    ledger = ledger_for(document)
    customers = FakeFrame(["cust_id"])
    ledger.hold("df_customers", customers)

    assert ledger.remaining("df_customers") == 2
    ledger.finish("df_self")

    assert customers.unpersisted == 1


def test_release_is_idempotent() -> None:
    ledger = ledger_for(load())
    frame = FakeFrame(["a"])
    ledger.hold("df_customers", frame)

    ledger.release("df_customers")
    ledger.release("df_customers")
    ledger.release_all()

    assert frame.unpersisted == 1


# --- against a real Spark session -------------------------------------------

@pytest.fixture
def parquet_pipeline(spark, tmp_path):
    """The two-source join from the example, backed by local parquet files."""
    spark.createDataFrame(
        [(1, "ada@example.com", "2026-07-01"), (2, "bo@example.com", "2026-07-02")],
        "cust_id bigint, email string, updated_dt string",
    ).write.mode("overwrite").parquet(str(tmp_path / "customers"))
    spark.createDataFrame(
        [(1, "SAVINGS", "OPEN"), (2, "CHECKING", "CLOSED")],
        "cust_id bigint, acct_type string, acct_status string",
    ).write.mode("overwrite").parquet(str(tmp_path / "accounts"))

    def source(path):
        return {"kind": "file", "connection": "lake", "format": "parquet", "path": path}

    document = {
        "version": "1.0",
        "pipeline": {
            "name": "join_smoke",
            "blocks": [
                {
                    "name": "df_customers",
                    "source": source("customers"),
                    "columns": [
                        {"name": "cust_id", "type": "bigint", "keep": True},
                        {"name": "email", "type": "string", "keep": True,
                         "transform": {"fn": "upper"}},
                        {"name": "updated_dt", "type": "string", "keep": False},
                    ],
                },
                {
                    "name": "df_accounts",
                    "source": source("accounts"),
                    "columns": [
                        {"name": "cust_id", "type": "bigint", "keep": True},
                        {"name": "acct_type", "type": "string", "keep": True},
                        {"name": "acct_status", "type": "string", "keep": True},
                    ],
                },
            ],
            "joins": [{
                "name": "df_cust_acct",
                "left": "df_customers",
                "right": "df_accounts",
                "type": "inner",
                "using": ["cust_id"],
            }],
            "targets": [{
                "block": "df_cust_acct",
                "format": "iceberg",
                "catalog": "artio-orchestra",
                "table": "artio-orchestra.dim.customer",
                "load": {"mode": "append"},
            }],
        },
    }
    return document, tmp_path


class CollectingWriter:
    """A writer that keeps the dataframe so a test can assert on its rows."""

    def __init__(self) -> None:
        self.frames = []

    def write(self, dataframe, target):
        self.frames.append(dataframe)
        return WriteResult(rows_written=dataframe.count())


def execute_against_spark(spark, document, root, **kwargs):
    pipeline = parse_pipeline(document)
    reader = FileSourceReader(
        spark, MappingConnectionResolver({"lake": Connection(name="lake", url=str(root))})
    )
    writer = CollectingWriter()
    result = execute_plan(build_plan(pipeline), pipeline, reader, writer, REGISTRY, **kwargs)
    return result, writer


def test_end_to_end_read_transform_join_write(spark, parquet_pipeline) -> None:
    document, root = parquet_pipeline

    result, writer = execute_against_spark(spark, document, root)

    rows = sorted(writer.frames[0].collect(), key=lambda row: row.cust_id)
    assert [row.email for row in rows] == ["ADA@EXAMPLE.COM", "BO@EXAMPLE.COM"]
    assert "updated_dt" not in writer.frames[0].columns
    assert result.stage("df_cust_acct").kind == "join"


def test_join_key_appears_once_in_the_output(spark, parquet_pipeline) -> None:
    document, root = parquet_pipeline

    _, writer = execute_against_spark(spark, document, root)

    assert writer.frames[0].columns.count("cust_id") == 1


def test_a_post_join_filter_is_applied(spark, parquet_pipeline) -> None:
    document, root = parquet_pipeline
    document["pipeline"]["joins"][0]["filters"] = ["acct_status = ${wanted}"]

    _, writer = execute_against_spark(
        spark, document, root, parameters={"wanted": TypedValue("string", "OPEN")}
    )

    assert [row.cust_id for row in writer.frames[0].collect()] == [1]


def test_a_filter_parameter_cannot_inject_sql(spark, parquet_pipeline) -> None:
    # The renderer escapes the literal, so this matches nothing instead of
    # terminating the predicate.
    document, root = parquet_pipeline
    document["pipeline"]["joins"][0]["filters"] = ["acct_status = ${wanted}"]

    _, writer = execute_against_spark(
        spark, document, root,
        parameters={"wanted": TypedValue("string", "OPEN' OR '1'='1")},
    )

    assert writer.frames[0].count() == 0


def test_a_declared_column_missing_from_the_source_is_reported(spark, parquet_pipeline) -> None:
    document, root = parquet_pipeline
    document["pipeline"]["blocks"][0]["columns"].append(
        {"name": "phone", "type": "string", "keep": True}
    )

    with pytest.raises(ResolutionError) as failure:
        execute_against_spark(spark, document, root)

    assert failure.value.errors[0].code is ErrorCode.COLUMN_NOT_FOUND


# --- stage reporting --------------------------------------------------------

def test_stages_are_reported_as_they_settle() -> None:
    seen = []
    document = load()
    pipeline = parse_pipeline(without_columns(document))

    execute_plan(
        build_plan(pipeline), pipeline, FakeReader(frames_for(document)), FakeWriter(),
        REGISTRY, on_stage=seen.append,
    )

    assert [stage.name for stage in seen][:3] == ["df_customers", "df_accounts", "df_cust_acct"]


def test_the_failing_stage_is_reported_before_the_error_propagates() -> None:
    # A failed run raises, so its stages would be lost with the return value —
    # and a manifest that says only "it failed" starts the investigation at zero.
    seen = []
    document = load()
    pipeline = parse_pipeline(without_columns(document))
    writer = FakeWriter(fail_on=document["pipeline"]["targets"][0]["table"])

    with pytest.raises(RuntimeExecutionError):
        execute_plan(
            build_plan(pipeline), pipeline, FakeReader(frames_for(document)), writer,
            REGISTRY, on_stage=seen.append,
        )

    assert [(stage.name, stage.status) for stage in seen][-1] == (
        "df_cust_acct -> gold.customer_dim", "failed",
    )
    assert [stage.status for stage in seen[:-1]] == ["succeeded"] * 3
