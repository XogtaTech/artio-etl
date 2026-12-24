"""Row 31 check: the CDC replay matrix from blueprint §16.

Every rule here exists so that replaying a batch produces the same table: dedup
by greatest sequence, a watermark that filters at-or-below, and per-key
decisions rather than per-event ones. The crash case is the one that matters
most — the target commit and the watermark update are not atomic, so a run that
dies between them must be safe to repeat.
"""

import json
import os
import time

import pytest

from etl_engine.errors import (
    ErrorCode,
    ResolutionError,
    RuntimeExecutionError,
    SemanticValidationError,
)
from etl_engine.models import TargetSpec
from etl_engine.targets.cdc import (
    CdcColumns,
    CdcTargetWriter,
    FileWatermarkStore,
    MemoryWatermarkStore,
    above_watermark,
    category_of,
    check_supported,
    latest_per_key,
    merge_statement,
    next_watermark,
    operation_problems,
    plan,
    resolve_columns,
)

COLUMNS = CdcColumns(
    keys=("order_id",),
    operation="_op",
    sequence="_sequence",
    operations={"insert": ("I",), "update": ("U",), "delete": ("D",)},
)


def event(order_id=1, op="I", sequence=1, region="NA"):
    return {"order_id": order_id, "region_cd": region, "_op": op, "_sequence": sequence}


def target(fmt="iceberg", operations=None, mode="cdc"):
    load = {"mode": mode}
    if mode == "cdc":
        load.update({
            "keys": ["order_id"],
            "operationColumn": "_op",
            "sequenceColumn": "_sequence",
            "operations": operations or {"insert": ["I"], "update": ["U"], "delete": ["D"]},
            "deleteMode": "hard",
        })
    return TargetSpec.parse({
        "block": "df_orders",
        "format": fmt,
        "catalog": "polaris_prod",
        "table": "gold.orders",
        "load": load,
    })


def decide(events, existing=(), watermark=None):
    result, problems = plan(events, list(existing), COLUMNS, watermark)
    return result, problems


# --- operation mapping ------------------------------------------------------

@pytest.mark.parametrize("code,expected", [("I", "insert"), ("U", "update"), ("D", "delete")])
def test_codes_map_to_their_category(code, expected) -> None:
    assert category_of(code, COLUMNS.operations) == expected


def test_an_unconfigured_code_maps_to_nothing() -> None:
    assert category_of("X", COLUMNS.operations) is None


def test_an_unknown_operation_stops_the_batch() -> None:
    problems = operation_problems([event(op="X")], COLUMNS)

    assert problems[0].code is ErrorCode.UNSUPPORTED_TARGET_COMBINATION
    assert "X" in problems[0].message


def test_a_code_in_two_categories_is_refused() -> None:
    # Preferring one silently would apply half a batch the author did not mean.
    columns = CdcColumns(("order_id",), "_op", "_sequence", {"insert": ("I",), "update": ("I",), "delete": ("D",)})

    problems = operation_problems([event()], columns)

    assert any("more than one category" in problem.message for problem in problems)


def test_a_null_sequence_is_refused() -> None:
    problems = operation_problems([event(sequence=None)], COLUMNS)

    assert any("_sequence" in problem.message for problem in problems)


def test_a_null_key_is_refused() -> None:
    problems = operation_problems([event(order_id=None)], COLUMNS)

    assert any("null business key" in problem.message for problem in problems)


# --- deduplication ----------------------------------------------------------

def test_only_the_greatest_sequence_per_key_survives() -> None:
    events = [event(sequence=1, op="I"), event(sequence=3, op="U"), event(sequence=2, op="U")]

    kept, problems = latest_per_key(events, COLUMNS)

    assert problems == []
    assert [row["_sequence"] for row in kept] == [3]


def test_keys_are_deduplicated_independently() -> None:
    events = [event(order_id=1, sequence=2), event(order_id=2, sequence=5), event(order_id=1, sequence=1)]

    kept, _ = latest_per_key(events, COLUMNS)

    assert sorted((row["order_id"], row["_sequence"]) for row in kept) == [(1, 2), (2, 5)]


def test_identical_events_at_the_same_sequence_are_harmless() -> None:
    # A duplicated delivery of the same event is not a conflict.
    kept, problems = latest_per_key([event(sequence=4), event(sequence=4)], COLUMNS)

    assert problems == []
    assert len(kept) == 1


def test_conflicting_events_at_the_same_sequence_are_refused() -> None:
    # Choosing either would make the result depend on partition order.
    events = [event(sequence=4, region="NA"), event(sequence=4, region="EU")]

    kept, problems = latest_per_key(events, COLUMNS)

    assert kept == []
    assert problems[0].code is ErrorCode.UNSUPPORTED_TARGET_COMBINATION


# --- watermark --------------------------------------------------------------

def test_events_at_or_below_the_watermark_are_ignored() -> None:
    events = [event(order_id=1, sequence=5), event(order_id=2, sequence=7)]

    kept, ignored = above_watermark(events, COLUMNS, watermark=5)

    assert [row["_sequence"] for row in kept] == [7]
    assert ignored == 1


def test_without_a_watermark_everything_applies() -> None:
    kept, ignored = above_watermark([event(sequence=1)], COLUMNS, watermark=None)

    assert len(kept) == 1 and ignored == 0


def test_the_watermark_only_moves_forward() -> None:
    assert next_watermark([event(sequence=3)], COLUMNS, current=7) == 7
    assert next_watermark([event(sequence=9)], COLUMNS, current=7) == 9
    assert next_watermark([], COLUMNS, current=7) == 7


def test_a_first_run_sets_the_watermark_from_the_batch() -> None:
    assert next_watermark([event(sequence=4), event(sequence=6)], COLUMNS, current=None) == 6


# --- the merge matrix (§10) -------------------------------------------------

def test_insert_for_a_new_key_inserts() -> None:
    result, problems = decide([event(op="I", order_id=1)], existing=[])

    assert problems == []
    assert result.to_dict()["inserted"] == 1


def test_insert_for_an_existing_key_fails() -> None:
    # The stream and the table disagree about history; applying it would double
    # the row.
    _, problems = decide([event(op="I", order_id=1)], existing=[(1,)])

    assert problems[0].code is ErrorCode.TARGET_WRITE_FAILED
    assert "existing key" in problems[0].message


def test_update_for_an_existing_key_updates() -> None:
    result, problems = decide([event(op="U", order_id=1)], existing=[(1,)])

    assert problems == []
    assert result.to_dict()["updated"] == 1


def test_update_for_a_missing_key_fails() -> None:
    _, problems = decide([event(op="U", order_id=1)], existing=[])

    assert problems[0].code is ErrorCode.TARGET_WRITE_FAILED
    assert "missing key" in problems[0].message


def test_delete_for_an_existing_key_deletes() -> None:
    result, problems = decide([event(op="D", order_id=1)], existing=[(1,)])

    assert problems == []
    assert result.to_dict()["deleted"] == 1


def test_delete_for_a_missing_key_is_a_counted_no_op() -> None:
    # The one asymmetry: replaying a delete must stay harmless.
    result, problems = decide([event(op="D", order_id=1)], existing=[])

    assert problems == []
    assert result.to_dict() == {
        "inserted": 0, "updated": 0, "deleted": 0, "ignoredReplays": 0, "missingDeletes": 1,
    }


def test_ordered_events_for_one_key_collapse_to_the_last() -> None:
    events = [event(op="I", sequence=1), event(op="U", sequence=2), event(op="D", sequence=3)]

    result, problems = decide(events, existing=[(1,)])

    assert problems == []
    assert result.to_dict()["deleted"] == 1
    assert result.to_dict()["updated"] == 0


def test_a_key_inserted_and_updated_in_one_batch_applies_the_update() -> None:
    # The winning event is an update, and the key does not exist yet: the stream
    # is inconsistent with the table and says so rather than guessing.
    _, problems = decide([event(op="I", sequence=1), event(op="U", sequence=2)], existing=[])

    assert problems[0].code is ErrorCode.TARGET_WRITE_FAILED


# --- replay and idempotence -------------------------------------------------

def test_a_replay_below_the_watermark_is_ignored_and_counted() -> None:
    result, problems = decide([event(op="I", sequence=3)], existing=[], watermark=5)

    assert problems == []
    assert result.to_dict()["ignoredReplays"] == 1
    assert result.watermark_candidates == ()


def test_replaying_an_applied_batch_changes_nothing() -> None:
    # The crash case: the target committed, the watermark did not, and the next
    # run sees the same events again.
    events = [event(op="I", order_id=1, sequence=4)]
    first, _ = decide(events, existing=[], watermark=None)
    applied_watermark = next_watermark(first.watermark_candidates, COLUMNS, None)

    # Replay with the target now holding the key and the watermark recorded.
    second, problems = decide(events, existing=[(1,)], watermark=applied_watermark)

    assert problems == []
    assert second.to_dict()["inserted"] == 0
    assert second.to_dict()["ignoredReplays"] == 1


def test_replay_without_a_recorded_watermark_still_fails_loudly() -> None:
    # Worst case: the commit landed and the watermark was lost entirely. The
    # insert-over-existing rule catches it instead of duplicating the row.
    _, problems = decide([event(op="I", order_id=1, sequence=4)], existing=[(1,)], watermark=None)

    assert problems[0].code is ErrorCode.TARGET_WRITE_FAILED


# --- watermark stores -------------------------------------------------------

def test_the_memory_store_round_trips() -> None:
    store = MemoryWatermarkStore()
    store.set("`c`.`s`.`t`", 12)

    assert store.get("`c`.`s`.`t`") == 12
    assert store.get("other") is None


def test_the_file_store_survives_a_restart(tmp_path) -> None:
    path = tmp_path / "state" / "watermarks.json"
    FileWatermarkStore(path).set("gold.orders", 42)

    assert FileWatermarkStore(path).get("gold.orders") == 42
    assert json.loads(path.read_text())["gold.orders"] == 42


def test_the_file_store_keeps_other_targets(tmp_path) -> None:
    path = tmp_path / "watermarks.json"
    store = FileWatermarkStore(path)
    store.set("gold.orders", 1)
    store.set("gold.customers", 2)

    assert store.get("gold.orders") == 1 and store.get("gold.customers") == 2


# --- supported combinations -------------------------------------------------

def test_cdc_on_iceberg_supports_every_operation() -> None:
    check_supported(target())


def test_delta_cdc_accepts_inserts_only() -> None:
    check_supported(target(fmt="delta", operations={"insert": ["I"], "update": [], "delete": []}))


def test_delta_cdc_rejects_updates_and_deletes() -> None:
    with pytest.raises(SemanticValidationError) as failure:
        check_supported(target(fmt="delta"))

    assert failure.value.errors[0].code is ErrorCode.UNSUPPORTED_TARGET_COMBINATION


def test_another_mode_is_not_this_writer_s_job() -> None:
    with pytest.raises(SemanticValidationError):
        check_supported(target(mode="append"))


def test_the_delete_mode_defaults_to_hard() -> None:
    assert resolve_columns(target().load).delete_mode == "hard"


# --- the merge statement ----------------------------------------------------

def test_the_merge_covers_all_three_categories() -> None:
    statement = merge_statement("`c`.`s`.`t`", "staged", COLUMNS, ["order_id", "region_cd"])

    assert "WHEN MATCHED AND s.`__cdc_operation` = 'delete' THEN DELETE" in statement
    assert "WHEN MATCHED AND s.`__cdc_operation` = 'update' THEN UPDATE SET" in statement
    assert "WHEN NOT MATCHED AND s.`__cdc_operation` = 'insert' THEN INSERT" in statement


def test_the_merge_joins_on_the_business_key() -> None:
    assert "ON t.`order_id` = s.`order_id`" in merge_statement("`t`", "s", COLUMNS, ["order_id"])


def test_the_merge_interpolates_no_data() -> None:
    statement = merge_statement("`t`", "staged", COLUMNS, ["order_id", "region_cd"])

    assert "NA" not in statement
    # Only the three fixed category literals.
    assert statement.count("'") == 6


# --- against a real dataframe -----------------------------------------------

class FakeSpark:
    """A session whose target holds `existing` keys and records statements."""

    def __init__(self, session, existing=()) -> None:
        self._session = session
        self._existing = list(existing)
        self.statements = []

    def sql(self, statement: str):
        if statement.startswith("SELECT snapshot_id, manifest_list"):
            class Result:
                @staticmethod
                def collect():
                    return [(918273645, "s3://warehouse/metadata/snap-918273645.avro")]

            return Result()
        self.statements.append(statement)
        return None

    def table(self, name: str):
        if not self._existing:
            raise RuntimeError("no such table {}".format(name))
        return self._session.createDataFrame(self._existing, "order_id bigint, region_cd string")


def orders(spark, rows=None):
    return spark.createDataFrame(
        rows or [(1, "NA", "I", 1)],
        "order_id bigint, region_cd string, _op string, _sequence bigint",
    )


def test_a_batch_reaches_the_merge_and_records_a_watermark(spark) -> None:
    session = FakeSpark(spark)
    watermarks = MemoryWatermarkStore()

    result = CdcTargetWriter(session, watermarks).write(orders(spark), target())

    assert len(session.statements) == 2
    assert session.statements[0].endswith(".`snapshots` LIMIT 0")
    assert "MERGE INTO `polaris_prod`.`gold`.`orders`" in session.statements[1]
    assert watermarks.get("`polaris_prod`.`gold`.`orders`") == 1
    assert result.details["inserted"] == 1


def test_a_replayed_batch_writes_nothing(spark) -> None:
    session = FakeSpark(spark, existing=[(1, "NA")])
    watermarks = MemoryWatermarkStore({"`polaris_prod`.`gold`.`orders`": 1})

    result = CdcTargetWriter(session, watermarks).write(orders(spark), target())

    assert session.statements == []
    assert result.details["ignoredReplays"] == 1


def test_an_unknown_operation_stops_before_any_sql(spark) -> None:
    session = FakeSpark(spark)
    frame = orders(spark, [(1, "NA", "X", 1)])

    with pytest.raises(ResolutionError):
        CdcTargetWriter(session).write(frame, target())

    assert session.statements == []


def test_a_missing_required_column_is_reported(spark) -> None:
    frame = spark.createDataFrame([(1, "NA")], "order_id bigint, region_cd string")

    with pytest.raises(ResolutionError) as failure:
        CdcTargetWriter(FakeSpark(spark)).write(frame, target())

    assert "_op" in failure.value.errors[0].message


def test_the_staged_rows_carry_one_row_per_key_with_its_category(spark) -> None:
    session = FakeSpark(spark)
    writer = CdcTargetWriter(session)
    # Key 1 already exists, so its update is applicable; key 2 is new.
    frame = orders(spark, [(1, "NA", "U", 1), (1, "NA", "U", 2), (2, "EU", "I", 1)])
    columns = resolve_columns(target().load)
    decided, problems = plan([row.asDict() for row in frame.collect()], [(1,)], columns)

    assert problems == []
    view = writer._stage(frame, decided, columns)
    staged = spark.table(view).collect()

    # Key 1 collapsed to its winning event; the losing sequence is gone.
    assert sorted((row["order_id"], row["_sequence"]) for row in staged) == [(1, 2), (2, 1)]
    assert {(row["order_id"], row["__cdc_operation"]) for row in staged} == {
        (1, "update"), (2, "insert"),
    }


def test_a_failed_merge_leaves_the_watermark_untouched(spark) -> None:
    # A watermark ahead of the table would make the next run skip events that
    # were never applied.
    class FailingSpark(FakeSpark):
        def sql(self, statement: str):
            raise RuntimeError("Table gold.orders not found")

    watermarks = MemoryWatermarkStore()

    with pytest.raises(RuntimeExecutionError):
        CdcTargetWriter(FailingSpark(spark), watermarks).write(orders(spark), target())

    assert watermarks.get("`polaris_prod`.`gold`.`orders`") is None


@pytest.fixture
def new_york():
    """This process in a zone whose clocks go back on 2026-11-01."""
    was = os.environ.get("TZ")
    os.environ["TZ"] = "America/New_York"
    time.tzset()
    yield
    if was is None:
        del os.environ["TZ"]
    else:
        os.environ["TZ"] = was
    time.tzset()


def test_a_timestamp_sequence_is_an_instant_and_its_watermark_survives(spark, tmp_path, new_york) -> None:
    # 05:50 and 06:10 UTC are 01:50 and 01:10 in New York that night, so on the
    # wall clock the later event is the earlier one. The watermark is kept in a
    # file between the runs, which a datetime did not reach at all.
    path = tmp_path / "watermarks.json"

    def run(order_id, at, op="I", existing=()):
        batch = orders(spark, [(order_id, "NA", op, 0)]).withColumn(
            "_sequence", F.lit(at).cast("timestamp")
        )
        session = FakeSpark(spark, existing=existing)
        result = CdcTargetWriter(session, FileWatermarkStore(path)).write(batch, target())
        return result.details, spark.table(session.statements[-1].split()[5]).count() if session.statements else 0

    from pyspark.sql import functions as F  # noqa: N812

    details, staged = run(1, "2026-11-01 05:50:00")
    assert (details["inserted"], staged) == (1, 1)
    assert list(json.loads(path.read_text()).values()) == ["2026-11-01T05:50:00+00:00"]

    details, staged = run(2, "2026-11-01 06:10:00")
    assert (details["inserted"], details["ignoredReplays"], staged) == (1, 0, 1)

    details, _ = run(2, "2026-11-01 06:10:00", existing=[(2, "NA")])
    assert details["ignoredReplays"] == 1
