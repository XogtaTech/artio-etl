"""Iceberg and Delta sources addressed by configured catalog table identity."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Mapping

from etl_engine.errors import (
    ErrorCode,
    RuntimeExecutionError,
    SemanticValidationError,
    ValidationError,
    pointer,
)
from etl_engine.models import BlockSpec, SourceKind, TableSource
from etl_engine.sources.options import option_errors, render_options

TABLE_KINDS = frozenset({SourceKind.ICEBERG, SourceKind.DELTA})
IDENTIFIER_PART = re.compile(r"^[A-Za-z_][A-Za-z_0-9\-]*$")


@dataclass(frozen=True, slots=True)
class TableRead:
    table: str
    options: Mapping[str, str]


def qualified_table_name(source: TableSource, index: int = 0) -> str:
    parts = (source.catalog, *source.table.split("."))
    errors = []
    for part in parts:
        if not IDENTIFIER_PART.match(part):
            errors.append(ValidationError(
                ErrorCode.UNSUPPORTED_SOURCE_COMBINATION,
                pointer("pipeline", "blocks", index, "source", "table"),
                "Table identifier part {!r} is not a plain identifier.".format(part),
                {"part": part, "table": source.table, "catalog": source.catalog},
            ))
    if errors:
        raise SemanticValidationError(errors)
    return ".".join("`{}`".format(part.replace("`", "``")) for part in parts)


def build_read_plan(source: TableSource, path: str = "") -> TableRead:
    errors = list(option_errors(source, path))
    if errors:
        raise SemanticValidationError(errors)
    return TableRead(qualified_table_name(source), render_options(source))


class TableSourceReader:
    """Reads a prior zone's Iceberg or Delta table through its Spark catalog."""

    def __init__(self, spark: Any) -> None:
        self._spark = spark

    def read(self, block: BlockSpec, artifacts: Mapping[str, bytes]) -> Any:
        source = block.source
        if not isinstance(source, TableSource):
            raise TypeError("TableSourceReader received a {} source".format(type(source).__name__))
        if source.kind not in TABLE_KINDS:
            raise SemanticValidationError([
                ValidationError(
                    ErrorCode.UNSUPPORTED_SOURCE_COMBINATION,
                    pointer("pipeline", "blocks"),
                    "Table source kind {!r} is not supported.".format(str(source.kind)),
                    {"kind": str(source.kind), "dataframe": block.name},
                )
            ])

        plan = build_read_plan(source)
        try:
            return self._spark.read.options(**plan.options).table(plan.table)
        except Exception as failure:  # noqa: BLE001 - re-raised as a typed error
            raise RuntimeExecutionError([
                ValidationError(
                    ErrorCode.CONNECTION_UNAVAILABLE,
                    pointer("pipeline", "blocks"),
                    "Reading {!r} from {} table {} failed: {}".format(
                        block.name, source.kind, source.table, str(failure).splitlines()[0][:500]
                    ),
                    {"dataframe": block.name, "catalog": source.catalog, "table": source.table},
                )
            ]) from failure