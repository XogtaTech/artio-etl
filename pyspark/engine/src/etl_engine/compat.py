"""What the engine needs from PySpark that its floor does not ship.

The floor is what Cloudera Runtime 7.1.9 ships: Spark 3.3.2 (3.5 from SP2
CHF4), on Python 3.11 and Java 17. Each name here is the newer API where it
exists and a behaviour-for-behaviour equivalent where it does not, so the rest
of the engine is written once against the newer spelling.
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

    sc = SparkContext._active_spark_context
    jvm = sc._jvm
    return Column(jvm.org.apache.spark.sql.Column(build(jvm)))


def _seq(columns) -> Any:
    from pyspark import SparkContext
    from pyspark.sql.column import _to_java_column, _to_seq

    return _to_seq(SparkContext._active_spark_context, columns, _to_java_column)


def call_function(name: str, *columns: Any) -> Any:
    """`F.call_function` (Spark 3.5): call a catalog function by name.

    On older Spark, `call_udf` builds the same unresolved function, which the
    analyzer resolves against built-in functions as well as registered ones.
    """
    F = _functions()
    if hasattr(F, "call_function"):
        return F.call_function(name, *columns)
    from pyspark import SparkContext
    from pyspark.sql import Column

    jf = SparkContext._active_spark_context._jvm.org.apache.spark.sql.functions
    return Column(jf.call_udf(name, _seq(columns)))


def array_compact(column: Any) -> Any:
    """`F.array_compact` (Spark 3.4): the array without its nulls."""
    F = _functions()
    if hasattr(F, "array_compact"):
        return F.array_compact(column)
    return F.filter(column, lambda item: item.isNotNull())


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
        try:  # Spark 3.3: its own expression
            return expressions.TryCast(column._jc.expr(), data_type, _none(jvm))
        except Exception:  # Spark 3.4-3.5: Cast in TRY mode
            return expressions.Cast(column._jc.expr(), data_type, _none(jvm), expressions.EvalMode.TRY())

    return _jvm_column(build)


def spark_at_least(spark: Any, major: int, minor: int) -> bool:
    """Whether the session is Spark `major.minor` or later.

    A session without a readable version (a test double) counts as current.
    """
    version = getattr(spark, "version", None)
    if not isinstance(version, str):
        return True
    try:
        found = tuple(int(part) for part in version.split(".")[:2])
    except ValueError:
        return True
    return found >= (major, minor)


def catalog_takes_qualified_names(spark: Any) -> bool:
    """Whether `spark.catalog.tableExists` parses `catalog.db.table` (Spark 3.4+).

    Spark 3.3 takes the whole string as one table name in the current database,
    so a qualified name that exists is reported missing.
    """
    return spark_at_least(spark, 3, 4)


def merge_source(spark: Any, frame: Any) -> Any:
    """A MERGE source Spark 3.3 can analyse.

    On Spark 3.3 with Iceberg's row-level MERGE, a source view whose plan reads
    the target table fails analysis with `requirement failed` (AddMetadataColumns
    rebuilding the view). Cutting the lineage avoids it, so the staged rows are
    materialised there; Spark 3.4 and later take the plan as it is.
    """
    if spark_at_least(spark, 3, 4):
        return frame
    return frame.localCheckpoint()


def python_functions_serialise(spark: Any) -> bool:
    """Whether this PySpark can send a Python function to the JVM.

    Spark 3.3's bundled cloudpickle predates Python 3.11 and cannot pickle a
    3.11 function, so every path that ships one fails there: a Python UDF, and
    `createDataFrame` from local rows (which maps over a Python RDD).
    """
    import sys

    return sys.version_info < (3, 11) or spark_at_least(spark, 3, 4)


def create_dataframe(spark: Any, data: Any, schema: Any = None) -> Any:
    """`spark.createDataFrame(data, schema)` for local rows, on any supported Spark.

    Where Python functions cannot be sent (see python_functions_serialise) the
    rows are built from literals on the JVM instead: one literal row per input
    row, cast to the schema, then given the schema exactly as createDataFrame
    would (names, types and nullability). Meant for the small row sets the
    engine builds locally (fixtures, key sets), not bulk data.
    """
    if python_functions_serialise(spark) or not isinstance(data, (list, tuple)):
        return spark.createDataFrame(data, schema)

    from pyspark.sql import DataFrame
    from pyspark.sql import functions as F  # noqa: N812
    from pyspark.sql.types import ArrayType, DataType, MapType, Row, StructField, StructType

    rows = list(data)
    if isinstance(schema, str):
        from pyspark.sql.types import _parse_datatype_string

        schema = _parse_datatype_string(schema)
    if schema is None or isinstance(schema, (list, tuple)):
        schema = spark._inferSchemaFromList(rows, names=list(schema) if schema else None)
    if isinstance(schema, DataType) and not isinstance(schema, StructType):
        schema = StructType([StructField("value", schema, True)])
        rows = [(value,) for value in rows]

    def values_of(row: Any) -> list:
        if isinstance(row, dict):
            return [row.get(field.name) for field in schema.fields]
        if isinstance(row, Row) and hasattr(row, "__fields__"):
            return [row[field.name] for field in schema.fields]
        return list(row)

    def literal(value: Any, data_type: DataType) -> Any:
        if value is None:
            return F.lit(None).cast(data_type)
        if isinstance(data_type, StructType):
            items = values_of(value)
            return F.struct(*[
                literal(item, field.dataType).alias(field.name)
                for item, field in zip(items, data_type.fields)
            ])
        if isinstance(data_type, ArrayType):
            return F.array(*[literal(item, data_type.elementType) for item in value]).cast(data_type)
        if isinstance(data_type, MapType):
            pairs = []
            for key, item in value.items():
                pairs.extend([literal(key, data_type.keyType), literal(item, data_type.valueType)])
            return F.create_map(*pairs).cast(data_type)
        return F.lit(value).cast(data_type)

    if rows:
        built = F.array(*[literal(row, schema) for row in rows])
        frame = spark.range(1).select(F.explode(built).alias("r")).select("r.*")
    else:
        frame = spark.range(0).select(*[
            F.lit(None).cast(field.dataType).alias(field.name) for field in schema.fields
        ])
    jschema = spark._jsparkSession.parseDataType(schema.json())
    return DataFrame(spark._jsparkSession.createDataFrame(frame._jdf.rdd(), jschema), spark)
