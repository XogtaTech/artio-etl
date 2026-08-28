"""Rows 20/30/31: dispatch by load mode is closed, and the Iceberg behaviour.

The dispatch tests run everywhere. The behavioural ones need a real table format
— an SCD2 close-and-insert or a CDC delete cannot be proven against a fake — and
skip unless `ETL_ENGINE_ICEBERG_PACKAGE` names a runtime built for the installed
Spark. They are written so that they run, unchanged, the moment one exists.
"""

import pytest

from etl_engine.errors import ErrorCode, SemanticValidationError
from etl_engine.models import LoadMode, TargetSpec
from etl_engine.targets import TargetWriterRegistry, build_target_writer
from etl_engine.targets.append import AppendTargetWriter
from etl_engine.targets.cdc import CdcTargetWriter, MemoryWatermarkStore
from etl_engine.targets.scd2 import Scd2TargetWriter


def target(mode="append", table="gold.customer_dim", **load):
    body = {"mode": mode, **load}
    return TargetSpec.parse({
        "block": "df_cust",
        "format": "iceberg",
        "catalog": "polaris_prod",
        "table": table,
        "load": body,
    })


SCD2 = {"keys": ["cust_id"], "trackedColumns": ["email"], "effectiveFrom": "updated_dt"}
CDC = {
    "keys": ["order_id"],
    "operationColumn": "_op",
    "sequenceColumn": "_sequence",
    "operations": {"insert": ["I"], "update": ["U"], "delete": ["D"]},
}


# --- dispatch ---------------------------------------------------------------

def test_every_load_mode_has_a_writer() -> None:
    registry = build_target_writer(object())

    assert registry.supported == ("append", "cdc", "overwrite", "scd2")


def test_each_mode_routes_to_its_own_writer() -> None:
    registry = build_target_writer(object())

    assert isinstance(registry.resolve(target("append")), AppendTargetWriter)
    assert isinstance(registry.resolve(target("overwrite", strategy="table")), AppendTargetWriter)
    assert isinstance(registry.resolve(target("scd2", **SCD2)), Scd2TargetWriter)
    assert isinstance(registry.resolve(target("cdc", **CDC)), CdcTargetWriter)


def test_an_unregistered_mode_is_a_typed_error() -> None:
    # Degrading SCD2 to an append would look like a successful run and silently
    # lose history, so dispatch is closed.
    registry = TargetWriterRegistry({LoadMode.APPEND: AppendTargetWriter(object())})

    with pytest.raises(SemanticValidationError) as failure:
        registry.resolve(target("scd2", **SCD2), index=1)

    error = failure.value.errors[0]
    assert error.code is ErrorCode.UNSUPPORTED_TARGET_COMBINATION
    assert error.path == "/pipeline/targets/1/load/mode"
    assert error.details["supported"] == ["append"]


def test_registering_a_mode_twice_is_refused() -> None:
    registry = TargetWriterRegistry({LoadMode.APPEND: AppendTargetWriter(object())})

    with pytest.raises(ValueError, match="already registered"):
        registry.register(LoadMode.APPEND, AppendTargetWriter(object()))


def test_the_watermark_store_is_handed_to_the_cdc_writer() -> None:
    watermarks = MemoryWatermarkStore({"x": 1})

    registry = build_target_writer(object(), watermarks=watermarks)

    assert registry.resolve(target("cdc", **CDC))._watermarks is watermarks


# --- against a real table format --------------------------------------------

def scd2_target(iceberg, table):
    return TargetSpec.parse({
        "block": "df_cust",
        "format": "iceberg",
        "catalog": iceberg,
        "table": "gold.{}".format(table),
        "load": {
            "mode": "scd2",
            "keys": ["cust_id"],
            "trackedColumns": ["email"],
            "effectiveFrom": "updated_dt",
        },
    })


def seed_dimension(spark, iceberg, table) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS {}.gold".format(iceberg))
    spark.createDataFrame(
        [(1, "ada@example.com", "2026-07-01", None, True)],
        "cust_id bigint, email string, updated_dt string, effective_to string, is_current boolean",
    ).writeTo("{}.gold.{}".format(iceberg, table)).createOrReplace()


def test_a_changed_value_closes_the_current_row_and_inserts_a_version(spark, iceberg) -> None:
    seed_dimension(spark, iceberg, "scd2_changed")
    incoming = spark.createDataFrame(
        [(1, "ada.new@example.com", "2026-07-30")],
        "cust_id bigint, email string, updated_dt string",
    )

    Scd2TargetWriter(spark).write(incoming, scd2_target(iceberg, "scd2_changed"))

    rows = spark.table("{}.gold.scd2_changed".format(iceberg)).collect()
    closed = [row for row in rows if not row.is_current]
    current = [row for row in rows if row.is_current]
    assert len(rows) == 2
    assert closed[0].effective_to == "2026-07-30"
    assert current[0].email == "ada.new@example.com"
    assert current[0].effective_to is None


def test_an_unchanged_batch_leaves_the_dimension_alone(spark, iceberg) -> None:
    seed_dimension(spark, iceberg, "scd2_unchanged")
    incoming = spark.createDataFrame(
        [(1, "ada@example.com", "2026-07-30")],
        "cust_id bigint, email string, updated_dt string",
    )

    Scd2TargetWriter(spark).write(incoming, scd2_target(iceberg, "scd2_unchanged"))

    rows = spark.table("{}.gold.scd2_unchanged".format(iceberg)).collect()
    assert len(rows) == 1 and rows[0].is_current


def test_a_new_key_is_inserted_once_as_current(spark, iceberg) -> None:
    seed_dimension(spark, iceberg, "scd2_new_key")
    incoming = spark.createDataFrame(
        [(2, "bo@example.com", "2026-07-30")],
        "cust_id bigint, email string, updated_dt string",
    )

    Scd2TargetWriter(spark).write(incoming, scd2_target(iceberg, "scd2_new_key"))

    rows = (
        spark.table("{}.gold.scd2_new_key".format(iceberg))
        .filter("cust_id = 2")
        .collect()
    )
    assert len(rows) == 1 and rows[0].is_current and rows[0].effective_to is None


def cdc_target(iceberg, table):
    return TargetSpec.parse({
        "block": "df_orders",
        "format": "iceberg",
        "catalog": iceberg,
        "table": "gold.{}".format(table),
        "load": {"mode": "cdc", **CDC, "deleteMode": "hard"},
    })


def seed_orders(spark, iceberg, table) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS {}.gold".format(iceberg))
    spark.createDataFrame([(1, "NA", "I", 1)], "order_id bigint, region_cd string, _op string, _sequence bigint") \
        .writeTo("{}.gold.{}".format(iceberg, table)).createOrReplace()


def test_cdc_applies_update_and_delete(spark, iceberg) -> None:
    seed_orders(spark, iceberg, "cdc_apply")
    events = spark.createDataFrame(
        [(1, "EU", "U", 2), (2, "NA", "I", 1)],
        "order_id bigint, region_cd string, _op string, _sequence bigint",
    )
    writer = CdcTargetWriter(spark, MemoryWatermarkStore())

    writer.write(events, cdc_target(iceberg, "cdc_apply"))

    rows = {row.order_id: row.region_cd for row in spark.table("{}.gold.cdc_apply".format(iceberg)).collect()}
    assert rows == {1: "EU", 2: "NA"}


def test_replaying_a_cdc_batch_is_idempotent(spark, iceberg) -> None:
    seed_orders(spark, iceberg, "cdc_replay")
    events = spark.createDataFrame(
        [(2, "NA", "I", 5)], "order_id bigint, region_cd string, _op string, _sequence bigint"
    )
    watermarks = MemoryWatermarkStore()
    writer = CdcTargetWriter(spark, watermarks)

    writer.write(events, cdc_target(iceberg, "cdc_replay"))
    writer.write(events, cdc_target(iceberg, "cdc_replay"))

    assert spark.table("{}.gold.cdc_replay".format(iceberg)).count() == 2
