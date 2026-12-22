"""Metadata-only min/max/count for partition columns."""

import re
from dataclasses import dataclass
from typing import Any, Iterable, Mapping, Optional, Sequence, Tuple
from urllib.parse import unquote


SUPPORTED = frozenset(("min", "max", "count"))
_ROWS = re.compile(r"(?:^|,\s*)(\d+)\s+rows(?:,|$)")


@dataclass(frozen=True, slots=True)
class PartitionSlice:
    values: Mapping[str, str]
    row_count: Optional[int]


@dataclass(frozen=True, slots=True)
class PartitionAggregate:
    resolved: bool
    operation: str
    column: str
    value: Optional[Any]
    reason: str
    metadata_units: int = 0


def resolve_partition_aggregate(
    partitions: Sequence[PartitionSlice],
    partition_columns: Iterable[str],
    operation: str,
    column: str,
    source_format: str,
) -> PartitionAggregate:
    normalized = operation.lower()
    if source_format.lower() == "iceberg":
        return PartitionAggregate(
            False, normalized, column, None,
            "not applicable: Iceberg resolves aggregates from manifests",
        )
    if normalized not in SUPPORTED:
        return PartitionAggregate(False, normalized, column, None, "unsupported aggregate")
    if column not in frozenset(partition_columns):
        return PartitionAggregate(False, normalized, column, None, "column is not partitioned")
    if not partitions:
        return PartitionAggregate(True, normalized, column, 0 if normalized == "count" else None, "empty metadata")
    if any(column not in item.values for item in partitions):
        return PartitionAggregate(False, normalized, column, None, "partition value metadata is incomplete")
    if normalized == "count":
        if any(item.row_count is None for item in partitions):
            return PartitionAggregate(False, normalized, column, None, "row-count metadata is unavailable")
        return PartitionAggregate(
            True,
            normalized,
            column,
            sum(item.row_count or 0 for item in partitions),
            "resolved from partition row-count metadata",
            len(partitions),
        )
    values = [item.values[column] for item in partitions]
    value = min(values) if normalized == "min" else max(values)
    return PartitionAggregate(
        True,
        normalized,
        column,
        value,
        "resolved from partition value metadata",
        len(partitions),
    )


def parse_hive_partition(specification: str) -> Mapping[str, str]:
    values = {}
    for component in specification.split("/"):
        name, separator, value = component.partition("=")
        if not separator or not name:
            raise ValueError("invalid Hive partition specification")
        values[unquote(name)] = unquote(value)
    return values


def parse_partition_path(path: str) -> Mapping[str, str]:
    return parse_hive_partition("/".join(
        component for component in path.rstrip("/").split("/") if "=" in component
    ))


def parquet_footer_partitions(
    footers: Iterable[Tuple[str, int]],
) -> Tuple[PartitionSlice, ...]:
    partitions = []
    for path, row_count in footers:
        if row_count < 0:
            raise ValueError("Parquet footer row count cannot be negative")
        values = parse_partition_path(path)
        partitions.append(PartitionSlice(values, row_count))
    return tuple(partitions)


class SparkHivePartitionMetadata:
    """Reads Hive partition values and persisted row counts without table scans."""

    def __init__(self, spark: Any) -> None:
        self._spark = spark

    def partitions(self, table: str) -> Tuple[PartitionSlice, ...]:
        specifications = [row[0] for row in self._spark.sql("SHOW PARTITIONS {}".format(table)).collect()]
        result = []
        for specification in specifications:
            values = parse_hive_partition(specification)
            predicate = ", ".join(
                "`{}`='{}'".format(name.replace("`", "``"), value.replace("'", "''"))
                for name, value in values.items()
            )
            rows = self._spark.sql(
                "DESCRIBE EXTENDED {} PARTITION ({})".format(table, predicate)
            ).collect()
            statistics = next(
                (row[1] for row in rows if str(row[0]).strip().lower() == "statistics"),
                "",
            )
            match = _ROWS.search(str(statistics))
            result.append(PartitionSlice(values, int(match.group(1)) if match else None))
        return tuple(result)