"""The rewrite strategy, applied to real tables with real rows (ADR 0004).

These are the tests the merge strategy could not have: `MERGE INTO` needs a
format with row-level writes, and no Iceberg release targets Spark 4.2, so every
outcome-level assertion was skipped. A rewrite runs on a plain Spark table, so
the SCD2 and CDC scenario matrices can be checked against what is actually in
the table afterwards rather than against the decision that preceded it.

The decisions themselves are strategy-independent — `plan`, `classify`,
`latest_per_key`, the watermark arithmetic — so what these prove about the rules
holds for the merge strategy too. What they cannot prove for it is its commit.
"""

import pytest

from etl_engine.errors import ErrorCode, ResolutionError, SemanticValidationError
from etl_engine.models import TargetSpec
from etl_engine.targets.cdc import (
    CdcTargetWriter,
    MemoryWatermarkStore,
    payload_columns,
    resolve_columns as cdc_columns,
)
from etl_engine.targets.replace import replace_table, staging_path
from etl_engine.targets.scd2 import REWRITE, Scd2TargetWriter, require_strategy

DIMENSION_SCHEMA = (
    "cust_id bigint, email string, acct_type string, updated_dt string, "
    "effective_to string, is_current boolean"
)
INCOMING_SCHEMA = "cust_id bigint, email string, acct_type string, updated_dt string"
ORDERS_SCHEMA = "order_id bigint, region_cd string"
EVENTS_SCHEMA = "order_id bigint, region_cd string, _op string, _sequence bigint"


@pytest.fixture
def warehouse(spark, tmp_path):
    """A database whose tables this test owns, isolated per test."""
    name = "rw_{}".format(abs(hash(tmp_path)) % 1_000_000)
    spark.sql("CREATE DATABASE IF NOT EXISTS {}".format(name))
    yield name
    spark.sql("DROP DATABASE IF EXISTS {} CASCADE".format(name))


def seed(spark, table, schema, rows) -> None:
    spark.createDataFrame(rows, schema).write.mode("overwrite").format("parquet").saveAsTable(table)


def scd2_target(database, table="dim"):
    return TargetSpec.parse({
        "block": "df_cust",
        "format": "iceberg",
        "catalog": "spark_catalog",
        "table": "{}.{}".format(database, table),
        "load": {
            "mode": "scd2",
            "keys": ["cust_id"],
            "trackedColumns": ["email", "acct_type"],
            "effectiveFrom": "updated_dt",
        },
    })


def cdc_target(database, table="orders"):
    return TargetSpec.parse({
        "block": "df_orders",
        "format": "iceberg",
        "catalog": "spark_catalog",
        "table": "{}.{}".format(database, table),
        "load": {
            "mode": "cdc",
            "keys": ["order_id"],
            "operationColumn": "_op",
            "sequenceColumn": "_sequence",
            "operations": {"insert": ["I"], "update": ["U"], "delete": ["D"]},
            "deleteMode": "hard",
        },
    })


def dimension(spark, database, table="dim"):
    # Sorted by the tuple's text so a NULL column does not make the comparison
    # itself the thing under test.
    return sorted(
        (
            (row.cust_id, row.email, row.acct_type, row.effective_to, row.is_current)
            for row in spark.table("{}.{}".format(database, table)).collect()
        ),
        key=str,
    )


def writer(spark, tmp_path):
    return Scd2TargetWriter(spark, strategy=REWRITE, staging_root=str(tmp_path / "staging"))


# --- SCD2 against a real table ----------------------------------------------

def test_a_changed_tracked_value_closes_the_row_and_inserts_a_version(spark, warehouse, tmp_path) -> None:
    seed(spark, "{}.dim".format(warehouse), DIMENSION_SCHEMA, [
        (1, "ada@example.com", "SAVINGS", "2026-07-01", None, True),
    ])
    incoming = spark.createDataFrame(
        [(1, "ada.new@example.com", "SAVINGS", "2026-07-31")], INCOMING_SCHEMA
    )

    writer(spark, tmp_path).write(incoming, scd2_target(warehouse))

    assert dimension(spark, warehouse) == [
        (1, "ada.new@example.com", "SAVINGS", None, True),
        (1, "ada@example.com", "SAVINGS", "2026-07-31", False),
    ]


def test_an_unchanged_batch_leaves_every_row_alone(spark, warehouse, tmp_path) -> None:
    seed(spark, "{}.dim".format(warehouse), DIMENSION_SCHEMA, [
        (1, "ada@example.com", "SAVINGS", "2026-07-01", None, True),
    ])
    incoming = spark.createDataFrame([(1, "ada@example.com", "SAVINGS", "2026-07-31")], INCOMING_SCHEMA)

    writer(spark, tmp_path).write(incoming, scd2_target(warehouse))

    assert dimension(spark, warehouse) == [(1, "ada@example.com", "SAVINGS", None, True)]


def test_a_null_tracked_value_that_stays_null_is_unchanged(spark, warehouse, tmp_path) -> None:
    # The null-safe comparison, proven against the table: SQL equality would
    # treat this as a change and rewrite history on every run.
    seed(spark, "{}.dim".format(warehouse), DIMENSION_SCHEMA, [
        (1, None, "SAVINGS", "2026-07-01", None, True),
    ])
    incoming = spark.createDataFrame([(1, None, "SAVINGS", "2026-07-31")], INCOMING_SCHEMA)

    writer(spark, tmp_path).write(incoming, scd2_target(warehouse))

    assert dimension(spark, warehouse) == [(1, None, "SAVINGS", None, True)]


def test_a_value_becoming_null_is_a_change(spark, warehouse, tmp_path) -> None:
    seed(spark, "{}.dim".format(warehouse), DIMENSION_SCHEMA, [
        (1, "ada@example.com", "SAVINGS", "2026-07-01", None, True),
    ])
    incoming = spark.createDataFrame([(1, None, "SAVINGS", "2026-07-31")], INCOMING_SCHEMA)

    writer(spark, tmp_path).write(incoming, scd2_target(warehouse))

    assert dimension(spark, warehouse) == [
        (1, "ada@example.com", "SAVINGS", "2026-07-31", False),
        (1, None, "SAVINGS", None, True),
    ]


def test_a_new_key_is_inserted_as_current(spark, warehouse, tmp_path) -> None:
    seed(spark, "{}.dim".format(warehouse), DIMENSION_SCHEMA, [
        (1, "ada@example.com", "SAVINGS", "2026-07-01", None, True),
    ])
    incoming = spark.createDataFrame([(2, "bo@example.com", "CHECKING", "2026-07-31")], INCOMING_SCHEMA)

    writer(spark, tmp_path).write(incoming, scd2_target(warehouse))

    assert dimension(spark, warehouse) == [
        (1, "ada@example.com", "SAVINGS", None, True),
        (2, "bo@example.com", "CHECKING", None, True),
    ]


def test_history_is_never_touched(spark, warehouse, tmp_path) -> None:
    # A closed row from an earlier run must survive a rewrite unchanged.
    seed(spark, "{}.dim".format(warehouse), DIMENSION_SCHEMA, [
        (1, "ada.old@example.com", "SAVINGS", "2026-06-01", "2026-07-01", False),
        (1, "ada@example.com", "SAVINGS", "2026-07-01", None, True),
    ])
    incoming = spark.createDataFrame([(1, "ada.new@example.com", "SAVINGS", "2026-07-31")], INCOMING_SCHEMA)

    writer(spark, tmp_path).write(incoming, scd2_target(warehouse))

    assert dimension(spark, warehouse) == [
        (1, "ada.new@example.com", "SAVINGS", None, True),
        (1, "ada.old@example.com", "SAVINGS", "2026-07-01", False),
        (1, "ada@example.com", "SAVINGS", "2026-07-31", False),
    ]


def test_a_key_absent_from_the_batch_stays_current(spark, warehouse, tmp_path) -> None:
    seed(spark, "{}.dim".format(warehouse), DIMENSION_SCHEMA, [
        (1, "ada@example.com", "SAVINGS", "2026-07-01", None, True),
        (2, "bo@example.com", "CHECKING", "2026-07-01", None, True),
    ])
    incoming = spark.createDataFrame([(1, "ada.new@example.com", "SAVINGS", "2026-07-31")], INCOMING_SCHEMA)

    writer(spark, tmp_path).write(incoming, scd2_target(warehouse))

    assert (2, "bo@example.com", "CHECKING", None, True) in dimension(spark, warehouse)


def test_running_the_same_batch_twice_adds_no_version(spark, warehouse, tmp_path) -> None:
    # The second run finds the tracked values already current, so it is a no-op.
    seed(spark, "{}.dim".format(warehouse), DIMENSION_SCHEMA, [
        (1, "ada@example.com", "SAVINGS", "2026-07-01", None, True),
    ])
    incoming = spark.createDataFrame([(1, "ada.new@example.com", "SAVINGS", "2026-07-31")], INCOMING_SCHEMA)
    scd2 = writer(spark, tmp_path)

    scd2.write(incoming, scd2_target(warehouse))
    scd2.write(incoming, scd2_target(warehouse))

    assert len(dimension(spark, warehouse)) == 2


def test_a_duplicate_key_in_the_batch_leaves_the_table_untouched(spark, warehouse, tmp_path) -> None:
    seed(spark, "{}.dim".format(warehouse), DIMENSION_SCHEMA, [
        (1, "ada@example.com", "SAVINGS", "2026-07-01", None, True),
    ])
    incoming = spark.createDataFrame([
        (1, "one@example.com", "SAVINGS", "2026-07-31"),
        (1, "two@example.com", "SAVINGS", "2026-07-31"),
    ], INCOMING_SCHEMA)

    with pytest.raises(ResolutionError):
        writer(spark, tmp_path).write(incoming, scd2_target(warehouse))

    assert dimension(spark, warehouse) == [(1, "ada@example.com", "SAVINGS", None, True)]


def test_two_current_rows_for_one_key_stop_the_write(spark, warehouse, tmp_path) -> None:
    seed(spark, "{}.dim".format(warehouse), DIMENSION_SCHEMA, [
        (1, "ada@example.com", "SAVINGS", "2026-07-01", None, True),
        (1, "duplicate@example.com", "SAVINGS", "2026-07-01", None, True),
    ])
    incoming = spark.createDataFrame([(1, "ada.new@example.com", "SAVINGS", "2026-07-31")], INCOMING_SCHEMA)

    with pytest.raises(ResolutionError) as failure:
        writer(spark, tmp_path).write(incoming, scd2_target(warehouse))

    assert failure.value.errors[0].code is ErrorCode.TARGET_KEY_NOT_FOUND
    assert len(dimension(spark, warehouse)) == 2  # unchanged


def test_several_keys_are_applied_in_one_pass(spark, warehouse, tmp_path) -> None:
    seed(spark, "{}.dim".format(warehouse), DIMENSION_SCHEMA, [
        (1, "ada@example.com", "SAVINGS", "2026-07-01", None, True),
        (2, "bo@example.com", "CHECKING", "2026-07-01", None, True),
        (3, "cy@example.com", "SAVINGS", "2026-07-01", None, True),
    ])
    incoming = spark.createDataFrame([
        (1, "ada.new@example.com", "SAVINGS", "2026-07-31"),   # changed
        (2, "bo@example.com", "CHECKING", "2026-07-31"),       # unchanged
        (4, "di@example.com", "SAVINGS", "2026-07-31"),        # new
    ], INCOMING_SCHEMA)

    writer(spark, tmp_path).write(incoming, scd2_target(warehouse))

    rows = dimension(spark, warehouse)
    assert len([row for row in rows if row[4]]) == 4          # four current
    assert len([row for row in rows if not row[4]]) == 1      # one closed


# --- CDC against a real table -----------------------------------------------

def orders(spark, database):
    return sorted(
        (row.order_id, row.region_cd) for row in spark.table("{}.orders".format(database)).collect()
    )


def cdc_writer(spark, tmp_path, watermarks=None):
    return CdcTargetWriter(
        spark,
        watermarks or MemoryWatermarkStore(),
        strategy=REWRITE,
        staging_root=str(tmp_path / "staging"),
    )


def test_an_insert_event_adds_a_row(spark, warehouse, tmp_path) -> None:
    seed(spark, "{}.orders".format(warehouse), ORDERS_SCHEMA, [(1, "NA")])
    events = spark.createDataFrame([(2, "EU", "I", 5)], EVENTS_SCHEMA)

    cdc_writer(spark, tmp_path).write(events, cdc_target(warehouse))

    assert orders(spark, warehouse) == [(1, "NA"), (2, "EU")]


def test_an_update_event_replaces_the_row(spark, warehouse, tmp_path) -> None:
    seed(spark, "{}.orders".format(warehouse), ORDERS_SCHEMA, [(1, "NA")])
    events = spark.createDataFrame([(1, "EU", "U", 5)], EVENTS_SCHEMA)

    cdc_writer(spark, tmp_path).write(events, cdc_target(warehouse))

    assert orders(spark, warehouse) == [(1, "EU")]


def test_a_delete_event_removes_the_row(spark, warehouse, tmp_path) -> None:
    seed(spark, "{}.orders".format(warehouse), ORDERS_SCHEMA, [(1, "NA"), (2, "EU")])
    events = spark.createDataFrame([(1, "NA", "D", 5)], EVENTS_SCHEMA)

    cdc_writer(spark, tmp_path).write(events, cdc_target(warehouse))

    assert orders(spark, warehouse) == [(2, "EU")]


def test_only_the_greatest_sequence_per_key_is_applied(spark, warehouse, tmp_path) -> None:
    seed(spark, "{}.orders".format(warehouse), ORDERS_SCHEMA, [(1, "NA")])
    events = spark.createDataFrame([
        (1, "EU", "U", 5),
        (1, "APAC", "U", 9),
        (1, "LATAM", "U", 2),
    ], EVENTS_SCHEMA)

    cdc_writer(spark, tmp_path).write(events, cdc_target(warehouse))

    assert orders(spark, warehouse) == [(1, "APAC")]


def test_the_target_holds_no_change_metadata(spark, warehouse, tmp_path) -> None:
    # The operation and sequence decided what to do; they are not part of the
    # dimension (§10, ADR 0004).
    seed(spark, "{}.orders".format(warehouse), ORDERS_SCHEMA, [(1, "NA")])
    events = spark.createDataFrame([(2, "EU", "I", 5)], EVENTS_SCHEMA)

    cdc_writer(spark, tmp_path).write(events, cdc_target(warehouse))

    assert spark.table("{}.orders".format(warehouse)).columns == ["order_id", "region_cd"]


def test_replaying_a_batch_leaves_the_table_identical(spark, warehouse, tmp_path) -> None:
    # The crash case: the commit landed, the watermark did not, and the next run
    # sees the same events.
    seed(spark, "{}.orders".format(warehouse), ORDERS_SCHEMA, [(1, "NA")])
    events = spark.createDataFrame([(2, "EU", "I", 5)], EVENTS_SCHEMA)
    watermarks = MemoryWatermarkStore()

    cdc_writer(spark, tmp_path, watermarks).write(events, cdc_target(warehouse))
    after_first = orders(spark, warehouse)
    cdc_writer(spark, tmp_path, watermarks).write(events, cdc_target(warehouse))

    assert orders(spark, warehouse) == after_first == [(1, "NA"), (2, "EU")]


def test_a_replay_without_a_watermark_still_refuses_to_duplicate(spark, warehouse, tmp_path) -> None:
    seed(spark, "{}.orders".format(warehouse), ORDERS_SCHEMA, [(1, "NA")])
    events = spark.createDataFrame([(1, "NA", "I", 5)], EVENTS_SCHEMA)

    with pytest.raises(ResolutionError) as failure:
        cdc_writer(spark, tmp_path).write(events, cdc_target(warehouse))

    assert failure.value.errors[0].code is ErrorCode.TARGET_WRITE_FAILED
    assert orders(spark, warehouse) == [(1, "NA")]


def test_a_delete_for_a_missing_key_changes_nothing(spark, warehouse, tmp_path) -> None:
    seed(spark, "{}.orders".format(warehouse), ORDERS_SCHEMA, [(1, "NA")])
    events = spark.createDataFrame([(9, "EU", "D", 5)], EVENTS_SCHEMA)

    result = cdc_writer(spark, tmp_path).write(events, cdc_target(warehouse))

    assert orders(spark, warehouse) == [(1, "NA")]
    assert result.details["missingDeletes"] == 1


def test_a_mixed_batch_inserts_updates_and_deletes_together(spark, warehouse, tmp_path) -> None:
    seed(spark, "{}.orders".format(warehouse), ORDERS_SCHEMA, [(1, "NA"), (2, "EU"), (3, "APAC")])
    events = spark.createDataFrame([
        (1, "LATAM", "U", 5),
        (2, "EU", "D", 6),
        (4, "NA", "I", 7),
    ], EVENTS_SCHEMA)

    result = cdc_writer(spark, tmp_path).write(events, cdc_target(warehouse))

    assert orders(spark, warehouse) == [(1, "LATAM"), (3, "APAC"), (4, "NA")]
    assert result.details["inserted"] == 1
    assert result.details["updated"] == 1
    assert result.details["deleted"] == 1


# --- strategy plumbing ------------------------------------------------------

def test_the_rewrite_reports_whether_it_was_atomic(spark, warehouse, tmp_path) -> None:
    # A plain Hive table truncates and writes; the caller is told rather than
    # reassured (ADR 0004).
    seed(spark, "{}.dim".format(warehouse), DIMENSION_SCHEMA, [
        (1, "ada@example.com", "SAVINGS", "2026-07-01", None, True),
    ])
    incoming = spark.createDataFrame([(1, "ada.new@example.com", "SAVINGS", "2026-07-31")], INCOMING_SCHEMA)

    result = writer(spark, tmp_path).write(incoming, scd2_target(warehouse))

    assert result.details["strategy"] == "rewrite"
    assert result.details["atomic"] is False
    assert result.details["replacement"] == "staged"


def test_scd2_on_a_non_iceberg_format_needs_the_rewrite_strategy() -> None:
    from etl_engine.targets.scd2 import check_supported

    delta = TargetSpec.parse({
        "block": "df_cust", "format": "delta", "catalog": "c", "table": "gold.dim",
        "load": {
            "mode": "scd2", "keys": ["cust_id"], "trackedColumns": ["email"],
            "effectiveFrom": "updated_dt",
        },
    })

    with pytest.raises(SemanticValidationError) as failure:
        check_supported(delta, strategy="merge")

    assert "--merge-strategy rewrite" in failure.value.errors[0].message
    check_supported(delta, strategy="rewrite")


def test_an_unknown_strategy_is_refused() -> None:
    with pytest.raises(ValueError, match="unknown merge strategy"):
        require_strategy("upsert")


def test_payload_columns_exclude_the_change_metadata() -> None:
    columns = cdc_columns(cdc_target("db").load)

    assert payload_columns(["order_id", "region_cd", "_op", "_sequence"], columns) == [
        "order_id", "region_cd",
    ]


def test_staging_is_scoped_to_the_table_and_run() -> None:
    first = staging_path("/warehouse", "`c`.`gold`.`dim`", "0")
    second = staging_path("/warehouse", "`c`.`gold`.`orders`", "0")

    assert first != second
    assert first.startswith("/warehouse/_etl_engine_staging/")


def test_replace_reads_back_before_overwriting(spark, warehouse, tmp_path) -> None:
    # Spark refuses to overwrite a table it is reading; staging is what breaks
    # that cycle, and this is the case that would fail without it.
    table = "{}.dim".format(warehouse)
    seed(spark, table, DIMENSION_SCHEMA, [(1, "ada@example.com", "SAVINGS", "2026-07-01", None, True)])

    derived = spark.table(table).filter("cust_id = 1")
    replacement = replace_table(spark, table, derived, str(tmp_path / "staging"))

    assert replacement.mode in {"atomic", "staged"}
    assert spark.table(table).count() == 1


# --- what the run can report ------------------------------------------------

def test_a_rewrite_reports_the_rows_it_wrote(spark, warehouse, tmp_path) -> None:
    # The staged frame has just been read back, and parquet carries row counts
    # in its footers, so this costs nothing like the extra pass §12 avoids.
    seed(spark, "{}.dim".format(warehouse), DIMENSION_SCHEMA, [
        (1, "ada@example.com", "SAVINGS", "2026-07-01", None, True),
        (2, "bo@example.com", "CHECKING", "2026-07-01", None, True),
    ])
    incoming = spark.createDataFrame(
        [(1, "ada.new@example.com", "SAVINGS", "2026-07-31")], INCOMING_SCHEMA
    )

    result = writer(spark, tmp_path).write(incoming, scd2_target(warehouse))

    # Two current rows plus the one just closed.
    assert result.rows_written == 3
    assert result.rows_written == spark.table("{}.dim".format(warehouse)).count()


def test_a_cdc_rewrite_reports_what_it_applied(spark, warehouse, tmp_path) -> None:
    seed(spark, "{}.orders".format(warehouse), ORDERS_SCHEMA, [(1, "NA")])
    events = spark.createDataFrame([(2, "EU", "I", 5), (1, "APAC", "U", 6)], EVENTS_SCHEMA)

    result = cdc_writer(spark, tmp_path).write(events, cdc_target(warehouse))

    assert result.rows_written == 2  # one insert, one update


def test_a_merge_reports_nothing_rather_than_guessing(spark, tmp_path) -> None:
    # MERGE INTO gives no count back, and inventing one would cost the extra
    # pass the manifest contract exists to avoid.
    from etl_engine.targets.scd2 import MERGE, Scd2TargetWriter

    current = spark.createDataFrame(
        [(1, "ada.old@example.com", "SAVINGS", "2026-07-01", None, True)],
        DIMENSION_SCHEMA,
    )

    class SilentSpark:
        def sql(self, statement):
            return None

        def table(self, name):
            return current

    frame = spark.createDataFrame(
        [(1, "ada@example.com", "SAVINGS", "2026-07-31")], INCOMING_SCHEMA
    )
    result = Scd2TargetWriter(SilentSpark(), strategy=MERGE).write(frame, scd2_target("db"))

    assert result.rows_written is None


# --- SCD2 deletes by operation, against a real table -------------------------

DELETING_DIMENSION_SCHEMA = (
    "cust_id bigint, email string, acct_type string, updated_dt string, op string, "
    "effective_to string, is_current boolean, is_deleted boolean"
)
DELETING_INCOMING_SCHEMA = "cust_id bigint, email string, acct_type string, updated_dt string, op string"


def deleting_target(database, table="dim"):
    return TargetSpec.parse({
        "block": "df_cust",
        "format": "iceberg",
        "catalog": "spark_catalog",
        "table": "{}.{}".format(database, table),
        "load": {
            "mode": "scd2",
            "keys": ["cust_id"],
            "trackedColumns": ["email", "acct_type"],
            "effectiveFrom": "updated_dt",
            "deletedFlag": "is_deleted",
            "deletes": {"detectedBy": "operation", "operationColumn": "op", "codes": ["D"]},
        },
    })


def deleting_dimension(spark, database):
    return sorted(
        (
            (row.cust_id, row.email, row.updated_dt, row.op, row.effective_to, row.is_current, row.is_deleted)
            for row in spark.table("{}.dim".format(database)).collect()
        ),
        key=str,
    )


def test_a_delete_event_closes_the_open_version_and_marks_it_deleted(spark, warehouse, tmp_path) -> None:
    seed(spark, "{}.dim".format(warehouse), DELETING_DIMENSION_SCHEMA, [
        (1, "ada@example.com", "SAVINGS", "2026-07-01", "I", None, True, False),
        (2, "bob@example.com", "SAVINGS", "2026-07-01", "I", None, True, False),
    ])
    incoming = spark.createDataFrame([(1, None, None, "2026-07-31", "D")], DELETING_INCOMING_SCHEMA)

    writer(spark, tmp_path).write(incoming, deleting_target(warehouse))

    # The delete row is not written and opens nothing; the closed version keeps
    # the values it held and ends where the delete began.
    assert deleting_dimension(spark, warehouse) == [
        (1, "ada@example.com", "2026-07-01", "I", "2026-07-31", False, True),
        (2, "bob@example.com", "2026-07-01", "I", None, True, False),
    ]


def test_a_key_comes_back_as_a_new_version_after_its_delete(spark, warehouse, tmp_path) -> None:
    seed(spark, "{}.dim".format(warehouse), DELETING_DIMENSION_SCHEMA, [
        (1, "ada@example.com", "SAVINGS", "2026-07-01", "I", "2026-07-31", False, True),
    ])
    incoming = spark.createDataFrame(
        [(1, "ada@example.com", "SAVINGS", "2026-08-15", "I")], DELETING_INCOMING_SCHEMA
    )

    writer(spark, tmp_path).write(incoming, deleting_target(warehouse))

    assert deleting_dimension(spark, warehouse) == [
        (1, "ada@example.com", "2026-07-01", "I", "2026-07-31", False, True),
        (1, "ada@example.com", "2026-08-15", "I", None, True, False),
    ]


def test_a_delete_for_a_key_with_no_open_version_changes_nothing(spark, warehouse, tmp_path) -> None:
    seed(spark, "{}.dim".format(warehouse), DELETING_DIMENSION_SCHEMA, [
        (1, "ada@example.com", "SAVINGS", "2026-07-01", "I", "2026-07-31", False, True),
    ])
    incoming = spark.createDataFrame(
        [(1, None, None, "2026-08-01", "D"), (9, None, None, "2026-08-01", "D")], DELETING_INCOMING_SCHEMA
    )

    writer(spark, tmp_path).write(incoming, deleting_target(warehouse))

    assert deleting_dimension(spark, warehouse) == [
        (1, "ada@example.com", "2026-07-01", "I", "2026-07-31", False, True),
    ]


def test_the_merge_statement_records_the_deletion_on_the_closed_version() -> None:
    from etl_engine.targets.scd2 import merge_statement, resolve_columns

    statement = merge_statement("`t`", "staged", resolve_columns(deleting_target("db").load), ["cust_id", "op"])

    assert "s.`__scd2_action` IN ('close', 'delete')" in statement
    assert "t.`is_deleted` = (s.`__scd2_action` = 'delete')" in statement


def test_the_staged_rows_of_a_delete_close_the_open_version_and_insert_nothing(spark) -> None:
    from etl_engine.targets.scd2 import resolve_columns

    current = spark.createDataFrame(
        [(1, "ada@example.com", "SAVINGS", "2026-07-01", "I", None, True, False)],
        DELETING_DIMENSION_SCHEMA,
    )

    class Session:
        def __getattr__(self, name):
            return getattr(spark, name)

        def table(self, name):
            return current

    columns = resolve_columns(deleting_target("db").load)
    incoming = spark.createDataFrame(
        [(1, None, None, "2026-07-31", "D"), (2, "bob@example.com", "SAVINGS", "2026-07-31", "I")],
        DELETING_INCOMING_SCHEMA,
    )
    view = Scd2TargetWriter(Session())._stage(incoming, columns, "db.dim")
    staged = sorted((row["cust_id"], row["__scd2_action"]) for row in spark.table(view).collect())

    assert staged == [(1, "delete"), (2, "insert")]


# --- CDC soft deletes against a real table ------------------------------------

SOFT_ORDERS_SCHEMA = "order_id bigint, region_cd string, is_deleted boolean"


def soft_target(database):
    document = cdc_target(database).to_dict()
    document["load"]["deleteMode"] = "soft"
    return TargetSpec.parse(document)


def soft_orders(spark, database):
    return sorted(
        (row.order_id, row.region_cd, row.is_deleted)
        for row in spark.table("{}.orders".format(database)).collect()
    )


def test_a_soft_delete_keeps_the_row_and_sets_the_flag(spark, warehouse, tmp_path) -> None:
    seed(spark, "{}.orders".format(warehouse), SOFT_ORDERS_SCHEMA, [(1, "NA", False), (2, "EU", False)])
    events = spark.createDataFrame([(1, None, "D", 5)], EVENTS_SCHEMA)

    cdc_writer(spark, tmp_path).write(events, soft_target(warehouse))

    # The values are the table's own; a delete event from a narrow replica
    # identity says nothing about them.
    assert soft_orders(spark, warehouse) == [(1, "NA", True), (2, "EU", False)]


def test_an_insert_brings_a_soft_deleted_key_back(spark, warehouse, tmp_path) -> None:
    seed(spark, "{}.orders".format(warehouse), SOFT_ORDERS_SCHEMA, [(1, "NA", True)])
    events = spark.createDataFrame([(1, "EU", "I", 6)], EVENTS_SCHEMA)

    cdc_writer(spark, tmp_path).write(events, soft_target(warehouse))

    assert soft_orders(spark, warehouse) == [(1, "EU", False)]


def test_a_new_key_is_inserted_live_under_soft_deletes(spark, warehouse, tmp_path) -> None:
    seed(spark, "{}.orders".format(warehouse), SOFT_ORDERS_SCHEMA, [(1, "NA", False)])
    events = spark.createDataFrame([(2, "EU", "I", 7)], EVENTS_SCHEMA)

    cdc_writer(spark, tmp_path).write(events, soft_target(warehouse))

    assert soft_orders(spark, warehouse) == [(1, "NA", False), (2, "EU", False)]


def test_the_soft_merge_statement_flags_instead_of_deleting() -> None:
    from etl_engine.targets.cdc import CdcColumns, merge_statement

    columns = CdcColumns(("order_id",), "_op", "_sequence", {"insert": ("I",), "update": ("U",), "delete": ("D",)}, "soft")
    statement = merge_statement("`t`", "staged", columns, ["order_id", "region_cd"])

    assert "THEN DELETE" not in statement
    assert "THEN UPDATE SET t.`is_deleted` = true" in statement
    assert "t.`is_deleted` = false" in statement
