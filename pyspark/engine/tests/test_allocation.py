"""Sizing a run: from the plan's shape first, from measured runs afterwards.

Every case here is pure — a plan and some manifests in, settings out — which is
the point of deriving allocation rather than reading it from a config file: the
reasoning can be tested, and every number can be traced to the thing that
justified it.
"""

import json
from pathlib import Path

import pytest

from etl_engine.allocation import (
    ASSUMED_ROWS,
    ClusterBudget,
    RunHistory,
    allocate,
    history_from_manifests,
    parallel_width,
    rewrites_whole_table,
    shuffle_stages,
    unpartitioned_reads,
)
from etl_engine.interpreter.plan import build_plan
from etl_engine.models import parse_pipeline

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SNOOK_ROOT = Path(__file__).resolve().parents[3]


def load(name: str = "customer_dim_load"):
    return json.loads((SNOOK_ROOT / "examples/{}.pipeline.json".format(name)).read_text())


def sized(document=None, budget=None, history=None):
    pipeline = parse_pipeline(document or load())
    return allocate(build_plan(pipeline), pipeline, budget, history)


def setting(allocation, key):
    return allocation.settings[key]


def memory_gb(allocation) -> int:
    """Compare memory numerically: '10g' sorts below '8g' as a string."""
    return int(setting(allocation, "spark.executor.memory").rstrip("g"))


# --- the plan's shape -------------------------------------------------------

def test_parallel_width_is_the_number_of_sources() -> None:
    # Sources have no dependencies, so they are the widest the plan ever gets.
    pipeline = parse_pipeline(load())

    assert parallel_width(build_plan(pipeline)) == 2
    assert shuffle_stages(build_plan(pipeline)) == 1


def test_executors_do_not_exceed_what_the_plan_can_use() -> None:
    allocation = sized(budget=ClusterBudget(max_executors=64))

    # Two sources and one join; asking for 64 executors would leave most idle.
    assert int(setting(allocation, "spark.dynamicAllocation.maxExecutors")) <= 4


def test_the_budget_is_a_ceiling() -> None:
    # Asking for the whole cluster because it exists starves everything else.
    allocation = sized(budget=ClusterBudget(max_executors=2))

    assert setting(allocation, "spark.dynamicAllocation.maxExecutors") == "2"


def test_a_capped_allocation_says_it_was_capped() -> None:
    history = RunHistory(runs=5, median_rows=500_000_000)

    allocation = sized(budget=ClusterBudget(max_executors=3), history=history)

    reason = next(
        decision.reason for decision in allocation.decisions
        if decision.key == "spark.dynamicAllocation.maxExecutors"
    )
    assert "capped at the budget's 3" in reason


def test_dynamic_allocation_rather_than_a_fixed_count() -> None:
    # The read stage and the write stage rarely want the same number, and
    # holding the peak all run is what makes one pipeline expensive for everyone.
    allocation = sized()

    assert setting(allocation, "spark.dynamicAllocation.enabled") == "true"
    assert "spark.executor.instances" not in allocation.settings


def test_caching_raises_the_memory_ask() -> None:
    document = load()
    document["pipeline"]["blocks"][0]["cache"] = True

    baseline = sized()
    with_cache = sized(document)

    assert memory_gb(with_cache) > memory_gb(baseline)
    assert any(
        "cached dataframe" in decision.reason for decision in with_cache.decisions
    )


def test_an_scd2_target_asks_for_more_memory_than_an_append() -> None:
    # SCD2 reads the target as well as the batch.
    document = load()
    appending = json.loads(json.dumps(document))
    appending["pipeline"]["targets"][0]["load"] = {"mode": "append"}

    assert rewrites_whole_table(parse_pipeline(document))
    assert not rewrites_whole_table(parse_pipeline(appending))
    assert memory_gb(sized(document)) > memory_gb(sized(appending))


def test_memory_never_exceeds_the_budget_ceiling() -> None:
    document = load()
    for block in document["pipeline"]["blocks"]:
        block["cache"] = True

    allocation = sized(document, ClusterBudget(executor_memory_gb=30, max_executor_memory_gb=32))

    assert setting(allocation, "spark.executor.memory") == "32g"


def test_joins_enable_skew_handling() -> None:
    # A skewed key otherwise holds an entire stage open.
    allocation = sized()

    assert setting(allocation, "spark.sql.adaptive.skewJoin.enabled") == "true"


def test_a_pipeline_without_joins_does_not_ask_for_skew_handling() -> None:
    document = load()
    document["pipeline"].pop("joins")
    document["pipeline"]["targets"][0]["block"] = "df_customers"
    document["pipeline"]["targets"][0]["load"] = {"mode": "append"}

    assert "spark.sql.adaptive.skewJoin.enabled" not in sized(document).settings


def test_adaptive_execution_is_always_on() -> None:
    # It coalesces the partition estimate once the real sizes are known, which
    # is why the estimate can afford to be generous.
    allocation = sized()

    assert setting(allocation, "spark.sql.adaptive.enabled") == "true"
    assert setting(allocation, "spark.sql.adaptive.coalescePartitions.enabled") == "true"


# --- history ----------------------------------------------------------------

def test_without_history_sizing_says_it_is_assuming() -> None:
    allocation = sized()

    assert not allocation.history.informed
    assert allocation.to_dict()["basedOn"] == "the plan's shape"
    assert any("assumed" in decision.reason for decision in allocation.decisions)
    assert any("No successful run recorded" in note for note in allocation.recommendations)


def test_measured_rows_drive_the_partition_count() -> None:
    small = sized(history=RunHistory(runs=3, median_rows=10_000))
    large = sized(history=RunHistory(runs=3, median_rows=400_000_000))

    assert int(setting(large, "spark.sql.shuffle.partitions")) > int(
        setting(small, "spark.sql.shuffle.partitions")
    )


def test_a_large_pipeline_asks_for_more_executors_than_a_small_one() -> None:
    budget = ClusterBudget(max_executors=32)

    small = sized(budget=budget, history=RunHistory(runs=3, median_rows=1_000))
    large = sized(budget=budget, history=RunHistory(runs=3, median_rows=800_000_000))

    assert int(setting(large, "spark.dynamicAllocation.maxExecutors")) > int(
        setting(small, "spark.dynamicAllocation.maxExecutors")
    )


def test_partitions_stay_within_their_bounds() -> None:
    tiny = sized(history=RunHistory(runs=3, median_rows=1))
    enormous = sized(history=RunHistory(runs=3, median_rows=10_000_000_000))

    assert int(setting(tiny, "spark.sql.shuffle.partitions")) >= 8
    assert int(setting(enormous, "spark.sql.shuffle.partitions")) <= 4_000


def test_partitions_cover_every_core() -> None:
    # Fewer partitions than cores means an idle cluster.
    budget = ClusterBudget(max_executors=4, executor_cores=4)

    allocation = sized(budget=budget, history=RunHistory(runs=3, median_rows=100))

    executors = int(setting(allocation, "spark.dynamicAllocation.maxExecutors"))
    assert int(setting(allocation, "spark.sql.shuffle.partitions")) >= executors * 4


def test_history_is_read_from_manifests(tmp_path) -> None:
    for index, rows in enumerate([1_000_000, 3_000_000, 2_000_000]):
        (tmp_path / "run{}.json".format(index)).write_text(json.dumps({
            "runId": "01924f1e-6d7b-7c3a-9f21-00000000000{}".format(index),
            "pipeline": {"name": "customer_dim_load", "commitSha": "abc1234"},
            "status": "succeeded",
            "stages": [
                {"name": "df_customers", "kind": "block", "status": "succeeded", "durationSeconds": 2.0},
                {"name": "t", "kind": "target", "status": "succeeded", "durationSeconds": 8.0,
                 "rowsWritten": rows},
            ],
        }))

    history = history_from_manifests(tmp_path, "customer_dim_load")

    assert history.runs == 3
    # The median, so one anomalous night cannot drag the sizing around.
    assert history.median_rows == 2_000_000
    assert history.median_seconds == 10.0


def test_failed_runs_are_not_evidence(tmp_path) -> None:
    # A failed run's counts say how far it got, not how much work there is.
    (tmp_path / "failed.json").write_text(json.dumps({
        "runId": "01924f1e-6d7b-7c3a-9f21-000000000001",
        "pipeline": {"name": "customer_dim_load", "commitSha": "abc1234"},
        "status": "failed",
        "stages": [{"name": "t", "kind": "target", "status": "failed", "durationSeconds": 1.0,
                    "rowsWritten": 5}],
    }))

    assert not history_from_manifests(tmp_path, "customer_dim_load").informed


def test_another_pipeline_s_history_is_not_borrowed(tmp_path) -> None:
    (tmp_path / "other.json").write_text(json.dumps({
        "runId": "01924f1e-6d7b-7c3a-9f21-000000000001",
        "pipeline": {"name": "orders_cdc_load", "commitSha": "abc1234"},
        "status": "succeeded",
        "stages": [{"name": "t", "kind": "target", "status": "succeeded", "durationSeconds": 1.0,
                    "rowsWritten": 900_000_000}],
    }))

    assert not history_from_manifests(tmp_path, "customer_dim_load").informed


def test_a_missing_directory_is_simply_no_history(tmp_path) -> None:
    assert history_from_manifests(tmp_path / "absent", "customer_dim_load").runs == 0
    assert history_from_manifests(None, "customer_dim_load").runs == 0


def test_unreadable_manifests_are_skipped(tmp_path) -> None:
    # A half-written file from a crashed run must not stop the next one sizing.
    (tmp_path / "broken.json").write_text("{not json")

    assert history_from_manifests(tmp_path, "customer_dim_load").runs == 0


# --- what allocation cannot fix ---------------------------------------------

def test_a_single_connection_read_is_reported_not_padded() -> None:
    # Twenty executors read one JDBC connection exactly as slowly as two.
    allocation = sized()

    assert unpartitioned_reads(parse_pipeline(load())) == ["df_customers"]
    assert any("partitionColumn" in note for note in allocation.recommendations)


def test_a_partitioned_read_draws_no_complaint() -> None:
    document = load()
    document["pipeline"]["blocks"][0]["source"]["options"] = {
        "partitionColumn": "cust_id", "numPartitions": 8, "lowerBound": 1, "upperBound": 1000,
    }

    assert unpartitioned_reads(parse_pipeline(document)) == []


def test_sql_without_a_fetchsize_is_flagged() -> None:
    # A driver default of ten rows per round trip is a network problem no
    # cluster size will solve.
    allocation = sized()

    assert any("fetchsize" in note for note in allocation.recommendations)


def test_every_setting_carries_its_reason() -> None:
    allocation = sized()

    explained = {decision.key for decision in allocation.decisions}
    # Every non-derived knob is accounted for; an allocator whose numbers cannot
    # be interrogated gets switched off.
    assert "spark.dynamicAllocation.maxExecutors" in explained
    assert "spark.executor.memory" in explained
    assert "spark.sql.shuffle.partitions" in explained
    assert all(decision.reason for decision in allocation.decisions)


def test_the_allocation_serialises_for_a_manifest_or_a_log() -> None:
    record = sized(history=RunHistory(runs=4, median_rows=1_000)).to_dict()

    assert record["basedOn"] == "4 previous run(s), measured rows"
    assert record["settings"]["spark.dynamicAllocation.enabled"] == "true"
    assert record["decisions"][0]["reason"]


# --- evidence that is not row counts ----------------------------------------

def test_duration_alone_still_counts_as_evidence() -> None:
    # Writers report rows only when the format gives them away for free
    # (blueprint §12), so most manifests carry duration and nothing else.
    history = RunHistory(runs=4, median_seconds=45.0)

    allocation = sized(history=history)

    assert history.informed and not history.has_rows
    assert allocation.to_dict()["basedOn"] == "4 previous run(s), measured duration"


def test_a_long_run_widens_the_allocation_without_row_counts() -> None:
    budget = ClusterBudget(max_executors=16)

    quick = sized(budget=budget, history=RunHistory(runs=4, median_seconds=30.0))
    slow = sized(budget=budget, history=RunHistory(runs=4, median_seconds=3_600.0))

    assert int(setting(slow, "spark.dynamicAllocation.maxExecutors")) > int(
        setting(quick, "spark.dynamicAllocation.maxExecutors")
    )
    assert any(
        "the plan's width is not the constraint" in decision.reason
        for decision in slow.decisions
    )


def test_widening_on_duration_still_respects_the_budget() -> None:
    allocation = sized(
        budget=ClusterBudget(max_executors=2), history=RunHistory(runs=4, median_seconds=7_200.0)
    )

    assert setting(allocation, "spark.dynamicAllocation.maxExecutors") == "2"


def test_partition_sizing_admits_when_rows_are_unknown() -> None:
    allocation = sized(history=RunHistory(runs=4, median_seconds=45.0))

    assert any(
        "recorded no row counts" in decision.reason for decision in allocation.decisions
    )
    assert any("still an assumption" in note for note in allocation.recommendations)


def test_row_counts_are_preferred_when_present() -> None:
    allocation = sized(history=RunHistory(runs=4, median_rows=8_000_000, median_seconds=45.0))

    assert allocation.history.evidence == "measured rows"
    assert any("8000000 row(s)" in d.reason or "8000000 rows" in d.reason for d in allocation.decisions)
