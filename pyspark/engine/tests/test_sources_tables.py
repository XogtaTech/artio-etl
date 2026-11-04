"""Catalog table source reads preserve zone identity and stay closed."""

from types import SimpleNamespace

import pytest

from etl_engine.errors import RuntimeExecutionError, SemanticValidationError
from etl_engine.models import BlockSpec
from etl_engine.sources.tables import TableSourceReader, build_read_plan


def block(kind="iceberg", catalog="bronze", table="sales.orders", options=None):
    source = {"kind": kind, "catalog": catalog, "table": table}
    if options:
        source["options"] = options
    return BlockSpec.parse({"name": "df_orders", "source": source})


def test_read_plan_quotes_catalog_namespace_and_table() -> None:
    plan = build_read_plan(block(options={"snapshot-id": 42}).source)

    assert plan.table == "`bronze`.`sales`.`orders`"
    assert plan.options == {"snapshot-id": "42"}


@pytest.mark.parametrize("catalog,table", [("bad.name", "sales.orders"), ("bronze", "bad`name")])
def test_read_plan_rejects_unsafe_identifier_parts(catalog, table) -> None:
    with pytest.raises(SemanticValidationError):
        build_read_plan(block(catalog=catalog, table=table).source)


def test_reader_calls_spark_catalog_table_with_options() -> None:
    calls = []

    class Reader:
        def options(self, **options):
            calls.append(("options", options))
            return self

        def table(self, table):
            calls.append(("table", table))
            return "frame"

    spark = SimpleNamespace(read=Reader())

    assert TableSourceReader(spark).read(block("delta", options={"versionAsOf": 3}), {}) == "frame"
    assert calls == [
        ("options", {"versionAsOf": "3"}),
        ("table", "`bronze`.`sales`.`orders`"),
    ]


def test_reader_wraps_catalog_failures_without_losing_table_identity() -> None:
    class Reader:
        def options(self, **options):
            return self

        def table(self, table):
            raise OSError("catalog unavailable")

    with pytest.raises(RuntimeExecutionError) as raised:
        TableSourceReader(SimpleNamespace(read=Reader())).read(block(), {})

    assert raised.value.errors[0].details == {
        "dataframe": "df_orders",
        "catalog": "bronze",
        "table": "sales.orders",
    }


def test_reader_loads_a_real_iceberg_catalog_table(spark, iceberg) -> None:
    table = "bronze.source_orders"
    qualified = "{}.{}".format(iceberg, table)
    spark.sql("CREATE NAMESPACE IF NOT EXISTS {}.bronze".format(iceberg))
    spark.sql("DROP TABLE IF EXISTS {}".format(qualified))
    try:
        spark.createDataFrame([(1001, "silver")], "order_id bigint, next_zone string").writeTo(
            qualified
        ).create()

        frame = TableSourceReader(spark).read(block(catalog=iceberg, table=table), {})

        assert [(row.order_id, row.next_zone) for row in frame.collect()] == [(1001, "silver")]
    finally:
        spark.sql("DROP TABLE IF EXISTS {}".format(qualified))