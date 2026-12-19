"""The PySpark 4.0 calls the engine makes, on whichever Spark is installed.

On Spark 4.2 each name is PySpark's own; on Spark 3.5 (Cloudera Base on
premises 7.3.1 SP3) it is the equivalent in etl_engine.compat. The answers
must be the same.
"""

from __future__ import annotations

import datetime
from decimal import Decimal

from etl_engine import compat


def one(spark, column):
    return spark.range(1).select(column.alias("v")).collect()[0]["v"]


def test_timestamp_add_and_diff(spark) -> None:
    from pyspark.sql import functions as F  # noqa: N812

    start = F.lit("2026-01-01 00:00:00").cast("timestamp")
    end = F.lit("2026-01-02 06:00:00").cast("timestamp")
    assert one(spark, compat.timestamp_add("DAY", F.lit(2), start)) == datetime.datetime(2026, 1, 3)
    assert one(spark, compat.timestamp_diff("HOUR", start, end)) == 30


def test_try_cast_yields_null_instead_of_failing(spark) -> None:
    from pyspark.sql import functions as F  # noqa: N812

    assert one(spark, compat.try_cast(F.lit("7"), "int")) == 7
    assert one(spark, compat.try_cast(F.lit("seven"), "int")) is None
    assert one(spark, compat.try_cast(F.lit("12.50"), "decimal(12,2)")) == Decimal("12.50")

