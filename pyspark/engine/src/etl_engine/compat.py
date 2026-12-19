"""PySpark 4.0 calls the engine makes, on Spark 3.5 too.

The floor is Spark 3.5.4 (Cloudera Base on premises 7.3.1 SP3), on Python
3.11 and Java 17. `Column.try_cast`, `functions.timestamp_add` and
`functions.timestamp_diff` arrived in PySpark 4.0; on 3.5 the same Catalyst
expressions are built directly, so the rest of the engine is written once
against the 4.0 spelling.
"""

from __future__ import annotations

from typing import Any


def _functions():
    from pyspark.sql import functions as F  # noqa: N812

    return F


def _jvm_column(build) -> Any:
    """A Column over the JVM expression `build(jvm)` returns."""
    from pyspark import SparkContext
    from pyspark.sql import Column

    jvm = SparkContext._active_spark_context._jvm
    return Column(jvm.org.apache.spark.sql.Column(build(jvm)))


def _none(jvm) -> Any:
    return jvm.scala.Option.empty()


def timestamp_add(unit: str, quantity: Any, timestamp: Any) -> Any:
    """`F.timestamp_add` (Spark 4.0): SQL's TIMESTAMPADD."""
    F = _functions()
    if hasattr(F, "timestamp_add"):
        return F.timestamp_add(unit, quantity, timestamp)
    return _jvm_column(lambda jvm: jvm.org.apache.spark.sql.catalyst.expressions.TimestampAdd(
        unit, quantity._jc.expr(), timestamp._jc.expr(), _none(jvm)))


def timestamp_diff(unit: str, start: Any, end: Any) -> Any:
    """`F.timestamp_diff` (Spark 4.0): SQL's TIMESTAMPDIFF."""
    F = _functions()
    if hasattr(F, "timestamp_diff"):
        return F.timestamp_diff(unit, start, end)
    return _jvm_column(lambda jvm: jvm.org.apache.spark.sql.catalyst.expressions.TimestampDiff(
        unit, start._jc.expr(), end._jc.expr(), _none(jvm)))


def try_cast(column: Any, target: str) -> Any:
    """`Column.try_cast` (Spark 4.0): a cast that yields null instead of failing."""
    # Asked of the class: a Column answers any attribute as a struct field.
    if hasattr(type(column), "try_cast"):
        return column.try_cast(target)

    def build(jvm):
        expressions = jvm.org.apache.spark.sql.catalyst.expressions
        data_type = jvm.org.apache.spark.sql.types.DataType.fromDDL(target)
        return expressions.Cast(column._jc.expr(), data_type, _none(jvm), expressions.EvalMode.TRY())

    return _jvm_column(build)
