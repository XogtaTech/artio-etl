from etl_engine.partition_aggregates import (
    PartitionSlice,
    SparkHivePartitionMetadata,
    parquet_footer_partitions,
    resolve_partition_aggregate,
)


PARTITIONS = (
    PartitionSlice({"business_date": "2026-08-01", "region": "ca"}, 40),
    PartitionSlice({"business_date": "2026-08-02", "region": "us"}, 60),
)


def test_partition_min_max_and_count_resolve_without_rows() -> None:
    minimum = resolve_partition_aggregate(PARTITIONS, {"business_date", "region"}, "min", "business_date", "parquet")
    maximum = resolve_partition_aggregate(PARTITIONS, {"business_date", "region"}, "max", "business_date", "hive")
    count = resolve_partition_aggregate(PARTITIONS, {"business_date", "region"}, "count", "region", "parquet")

    assert (minimum.resolved, minimum.value) == (True, "2026-08-01")
    assert (maximum.resolved, maximum.value) == (True, "2026-08-02")
    assert (count.resolved, count.value, count.metadata_units) == (True, 100, 2)


def test_unsupported_missing_stats_and_iceberg_return_safe_fallbacks() -> None:
    assert resolve_partition_aggregate(PARTITIONS, {"region"}, "sum", "region", "parquet").resolved is False
    assert resolve_partition_aggregate(PARTITIONS, {"region"}, "min", "amount", "parquet").reason == "column is not partitioned"
    missing = (PartitionSlice({"region": "ca"}, None),)
    assert resolve_partition_aggregate(missing, {"region"}, "count", "region", "parquet").reason == "row-count metadata is unavailable"
    iceberg = resolve_partition_aggregate(PARTITIONS, {"region"}, "max", "region", "iceberg")
    assert iceberg.resolved is False
    assert iceberg.reason.startswith("not applicable")


def test_raw_parquet_uses_partition_paths_and_footer_row_counts() -> None:
    slices = parquet_footer_partitions((
        ("s3://raw/orders/business_date=2026-08-01/part-1.parquet", 12),
        ("s3://raw/orders/business_date=2026-08-02/part-2.parquet", 18),
    ))

    result = resolve_partition_aggregate(slices, {"business_date"}, "count", "business_date", "parquet")

    assert result.value == 30


def test_hive_provider_reads_show_partitions_and_describe_statistics_only() -> None:
    class Result:
        def __init__(self, rows):
            self._rows = rows

        def collect(self):
            return self._rows

    class Spark:
        queries = []

        def sql(self, statement):
            self.queries.append(statement)
            if statement.startswith("SHOW PARTITIONS"):
                return Result([("business_date=2026-08-01",), ("business_date=2026-08-02",)])
            return Result([("Statistics", "1024 bytes, 25 rows")])

    spark = Spark()
    slices = SparkHivePartitionMetadata(spark).partitions("`hive`.`sales`.`orders`")

    assert [item.row_count for item in slices] == [25, 25]
    assert len(spark.queries) == 3
    assert all("SELECT" not in query for query in spark.queries)

def test_a_hostile_partition_column_name_stays_one_identifier() -> None:
    # The partition column name comes from the metastore (escaped in the
    # SHOW PARTITIONS path), not from the pipeline: a backtick in it must be
    # doubled, never close the identifier and become SQL.
    class Result:
        def __init__(self, rows):
            self._rows = rows

        def collect(self):
            return self._rows

    class Spark:
        queries = []

        def sql(self, statement):
            self.queries.append(statement)
            if statement.startswith("SHOW PARTITIONS"):
                return Result([("d%60%2C (SELECT 1) AS %60y=2026-08-01",)])
            return Result([("Statistics", "1024 bytes, 25 rows")])

    spark = Spark()
    SparkHivePartitionMetadata(spark).partitions("`hive`.`sales`.`orders`")

    describe = spark.queries[1]
    assert describe == (
        "DESCRIBE EXTENDED `hive`.`sales`.`orders` PARTITION "
        "(`d``, (SELECT 1) AS ``y`='2026-08-01')"
    ), describe
