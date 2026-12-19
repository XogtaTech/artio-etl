"""Append and overwrite writers (blueprint row 20, §3.5).

These are the two load modes that need no row-level reconciliation: append adds
the incoming rows, overwrite replaces the table's contents. SCD2 and CDC arrive
in rows 30 and 31 and are refused here rather than silently degraded to an
append, which would look like a successful run and quietly lose history.

Writes go through the `DataFrameWriterV2` API (`df.writeTo(...)`), which is the
native path for Iceberg and Delta and commits through the table format's own
transaction rather than through a file-system rename.

Table creation is **not** implicit by default. A target names a governed catalog
(`polaris_prod`), where DDL is managed outside the pipeline; a writer that
created a table on demand would let a typo in `table` silently produce a new one
instead of failing. `create_missing=True` exists for dry runs and local
development, where the opposite default is the useful one.
"""

from __future__ import annotations

import re
from typing import Any, Mapping, Optional, Tuple

from etl_engine import compat
from etl_engine.errors import (
    ErrorCode,
    RuntimeExecutionError,
    SemanticValidationError,
    ValidationError,
    pointer,
)
from etl_engine.interpreter.execute import WriteResult
from etl_engine.models import LoadMode, TargetFormat, TargetSpec
from etl_engine.parameters import render_sql
from etl_engine.targets.iceberg import (
    committed_snapshot_evidence,
    supports_snapshot_metadata,
)

#: Modes this writer implements. Anything else is refused, not approximated.
SUPPORTED_MODES = frozenset({LoadMode.APPEND, LoadMode.OVERWRITE})

#: v1 supports full-table overwrite only; dynamic partition overwrite is a
#: future schema addition (blueprint §3.5).
SUPPORTED_OVERWRITE_STRATEGIES = frozenset({"table"})

SUPPORTED_FORMATS = frozenset({TargetFormat.ICEBERG, TargetFormat.DELTA})

V1_WRITE_MARKERS = (
    "cannot write into v1 table",
    "does not support replace table as select",
    # Spark 3.3's wording for the same refusal.
    "is only supported with v2 tables",
)

#: One part of a table identifier. Parts are backtick-quoted, so a backtick or a
#: dot inside a part cannot be expressed and is rejected instead.
IDENTIFIER_PART = re.compile(r"^[A-Za-z_][A-Za-z_0-9\-]*$")


def qualified_name(target: TargetSpec, index: int = 0) -> str:
    """Build the quoted `catalog`.`namespace`.`table` identifier.

    The catalog is a separate field, so the pipeline never has to repeat it in
    `table`; the two are joined here and every part is validated before it
    reaches a SQL-shaped API.
    """
    parts: Tuple[str, ...] = (target.catalog, *target.table.split("."))
    errors = []
    for part in parts:
        if not IDENTIFIER_PART.match(part):
            errors.append(ValidationError(
                ErrorCode.UNSUPPORTED_TARGET_COMBINATION,
                pointer("pipeline", "targets", index, "table"),
                "Table identifier part {!r} is not a plain identifier.".format(part),
                {"part": part, "table": target.table, "catalog": target.catalog},
            ))
    if errors:
        raise SemanticValidationError(errors)
    return ".".join("`{}`".format(part) for part in parts)


def check_supported(target: TargetSpec, index: int = 0) -> None:
    """Refuse a target this writer cannot honour exactly."""
    errors = []
    path = pointer("pipeline", "targets", index)

    if target.format not in SUPPORTED_FORMATS:
        errors.append(ValidationError(
            ErrorCode.UNSUPPORTED_TARGET_COMBINATION,
            path + pointer("format"),
            "Target format {!r} is not supported.".format(str(target.format)),
            {"format": str(target.format)},
        ))
    if target.load.mode not in SUPPORTED_MODES:
        errors.append(ValidationError(
            ErrorCode.UNSUPPORTED_TARGET_COMBINATION,
            path + pointer("load", "mode"),
            "Load mode {!r} is not handled by the append writer.".format(str(target.load.mode)),
            {"mode": str(target.load.mode)},
        ))
    if (
        target.load.mode is LoadMode.OVERWRITE
        and target.load.strategy not in SUPPORTED_OVERWRITE_STRATEGIES
    ):
        errors.append(ValidationError(
            ErrorCode.UNSUPPORTED_TARGET_COMBINATION,
            path + pointer("load", "strategy"),
            "Overwrite strategy {!r} is not supported; v1 supports full-table overwrite.".format(
                target.load.strategy
            ),
            {"strategy": target.load.strategy},
        ))
    if errors:
        raise SemanticValidationError(errors)


class AppendTargetWriter:
    """Writes append and overwrite targets through the table format."""

    def __init__(
        self, spark: Any, create_missing: bool = False, parameters: Optional[Mapping[str, Any]] = None
    ) -> None:
        self._spark = spark
        self._create_missing = create_missing
        self._parameters = parameters or {}

    def _rendered_filter(self, target: TargetSpec, index: int) -> str:
        return render_sql(
            target.load.overwrite_filter, self._parameters,
            pointer("pipeline", "targets", index, "load", "overwriteFilter"),
        )

    def write(self, dataframe: Any, target: TargetSpec, index: int = 0) -> WriteResult:
        check_supported(target, index)
        name = qualified_name(target, index)
        exists = self._table_exists(name)

        capture_snapshot = target.format is TargetFormat.ICEBERG and (
            not exists or supports_snapshot_metadata(self._spark, name)
        )

        if not exists and not self._create_missing:
            raise RuntimeExecutionError([
                ValidationError(
                    ErrorCode.TARGET_WRITE_FAILED,
                    pointer("pipeline", "targets", index, "table"),
                    "Target table {} does not exist; create it in the catalog first.".format(name),
                    {"table": target.table, "catalog": target.catalog},
                )
            ])

        from pyspark.sql import functions as F  # noqa: N812 - lazy, as elsewhere

        writer = dataframe.writeTo(name)
        try:
            if not exists:
                writer.create()
                action = "create"
            elif target.load.mode is LoadMode.APPEND:
                writer.append()
                action = "append"
            elif target.load.overwrite_filter:
                # Only the rows the predicate names are replaced: the day's rows,
                # not the table. The predicate is SQL text with ${name} expanded
                # from the run's typed parameters as escaped literals, exactly as
                # a join filter is.
                writer.overwrite(F.expr(self._rendered_filter(target, index)))
                action = "overwrite-filter"
            else:
                # Full-table replace, committed by the table format rather than by
                # deleting files and hoping the next read sees the new ones.
                writer.replace()
                action = "replace"
        except Exception as failure:  # noqa: BLE001 - capability mismatch is inspected below
            if not (self._create_missing and exists and _is_v1_write_failure(failure)):
                raise
            legacy = dataframe.write.mode(
                "append" if target.load.mode is LoadMode.APPEND else "overwrite"
            )
            legacy.insertInto(name)
            action = "append-v1-local" if target.load.mode is LoadMode.APPEND else "overwrite-v1-local"

        details = {"table": name, "mode": str(target.load.mode), "action": action}
        if capture_snapshot:
            details.update(committed_snapshot_evidence(self._spark, name))
        return WriteResult(
            rows_written=None,
            details=details,
        )

    def _table_exists(self, name: str) -> bool:
        catalog = getattr(self._spark, "catalog", None)
        exists = getattr(catalog, "tableExists", None) if catalog is not None else None
        if not callable(exists):
            return True
        try:
            if bool(exists(name)):
                return True
            if not compat.catalog_takes_qualified_names(self._spark):
                # Spark 3.3 reads `db.table` as one table name and answers False.
                self._spark.table(name).schema  # noqa: B018 - resolving is the check
                return True
            return False
        except Exception:  # noqa: BLE001 - an unreachable catalog fails on write
            return False


def _is_v1_write_failure(failure: BaseException) -> bool:
    message = str(failure).lower()
    return any(marker in message for marker in V1_WRITE_MARKERS)


def writer_for(target: TargetSpec) -> Optional[str]:
    """Name the writer that owns a target, for dispatch and error messages."""
    if target.load.mode in SUPPORTED_MODES:
        return "append"
    return None
