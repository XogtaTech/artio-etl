"""The newer-Spark calls the engine makes, on whichever Spark is installed.

On Spark 4.2 each name is PySpark's own; on Spark 3.3 (Cloudera Runtime 7.1.9)
it is the equivalent in etl_engine.compat. The answers must be the same.
"""

from __future__ import annotations

import datetime
from decimal import Decimal

from etl_engine import compat


def one(spark, column):
    return spark.range(1).select(column.alias("v")).collect()[0]["v"]


def test_call_function_reaches_built_in_functions(spark) -> None:
    from pyspark.sql import functions as F  # noqa: N812

    assert one(spark, compat.call_function("upper", F.lit("ada"))) == "ADA"
    assert one(spark, compat.call_function("coalesce", F.lit(None).cast("int"), F.lit(3))) == 3


def test_array_compact_drops_nulls_only(spark) -> None:
    from pyspark.sql import functions as F  # noqa: N812

    values = F.array(F.lit(1), F.lit(None).cast("int"), F.lit(2))
    assert one(spark, compat.array_compact(values)) == [1, 2]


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


def test_version_checks() -> None:
    class Session:
        def __init__(self, version):
            self.version = version

    assert not compat.spark_at_least(Session("3.3.2"), 3, 4)
    assert compat.spark_at_least(Session("3.5.10"), 3, 4)
    assert compat.spark_at_least(Session("4.2.1"), 3, 4)
    assert compat.spark_at_least(object(), 3, 4)
