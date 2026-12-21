"""File source readers (blueprint row 17, §8).

Parquet, ORC and Avro carry their own schema, so a read is a location plus
options. CSV does not, and inferring one would make a run's output schema depend
on the rows that happened to arrive that day — so the block's declared columns
become an explicit Spark schema, and `inferSchema` is refused outright by the
option allowlist.

Mainframe formats (`ebcdic`, `fixed`) are deliberately absent. They are read
through Cobrix (blueprint row 32), and until that lands, dispatch reports an
unsupported combination rather than falling back to a text read that would
produce a dataframe full of mojibake.

As in the JDBC reader, the rules live in a pure function — `build_read_plan`
takes a source and a connection and returns everything Spark is asked for — so
path resolution, schema construction and option handling are tested without a
JVM.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Dict, Mapping, Optional, Tuple

from etl_engine.errors import (
    ErrorCode,
    ResolutionError,
    RuntimeExecutionError,
    SemanticValidationError,
    ValidationError,
    pointer,
)
from etl_engine.models import BlockSpec, ColumnSpec, FileFormat, FileSource
from etl_engine.parameters import TypedValue, render_path
from etl_engine.sources.connections import Connection, ConnectionResolver
from etl_engine.sources.options import option_errors, render_options
from etl_engine.type_names import SAFE_TYPE, type_parameter_error

#: Formats with a native Spark reader in v1.
NATIVE_FORMATS: Tuple[FileFormat, ...] = (
    FileFormat.PARQUET,
    FileFormat.ORC,
    FileFormat.AVRO,
    FileFormat.CSV,
)

#: Formats whose schema comes from the file rather than the block.
SELF_DESCRIBING = frozenset({FileFormat.PARQUET, FileFormat.ORC, FileFormat.AVRO})

# A column type is pasted into a DDL string, so it is restricted (SAFE_TYPE) to
# a simple named type with optional numeric parameters: `string`, `decimal(12,2)`.
# Anything richer is rejected rather than trusted to Spark's DDL parser, which
# would happily accept `int, injected string` as two columns.

#: Backtick-quoting makes any other character safe, but a backtick or a control
#: character in a column name cannot be quoted at all.
UNSAFE_NAME = re.compile(r"[`\x00-\x1f\x7f]")

SCHEME = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*://")


@dataclass(frozen=True, slots=True)
class FileRead:
    """Everything Spark is asked for, decided before Spark is involved."""

    format: str
    location: str
    options: Mapping[str, str]
    schema: Optional[str] = None


def build_read_plan(
    source: FileSource,
    connection: Connection,
    parameters: Optional[Mapping[str, TypedValue]] = None,
    path: str = "",
    columns: Tuple[ColumnSpec, ...] = (),
) -> FileRead:
    """Resolve a file source to a location, options and (for CSV) a schema."""
    errors = list(option_errors(source, path))
    if errors:
        raise SemanticValidationError(errors)

    location = resolve_location(source, connection, parameters, path)
    schema = None
    if source.format not in SELF_DESCRIBING:
        schema = build_schema_ddl(columns, path)
    return FileRead(
        format=str(source.format),
        location=location,
        options=render_options(source),
        schema=schema,
    )


def resolve_location(
    source: FileSource,
    connection: Connection,
    parameters: Optional[Mapping[str, TypedValue]] = None,
    path: str = "",
) -> str:
    """Render the declared path and anchor it to the connection's base location.

    A path *is* a template context, so placeholders render as plain text after
    `render_path` has rejected control characters, absolute values and traversal
    segments. The joined result is checked again: the base location is the
    boundary of what a connection may read, and a `..` that survived into the
    literal part of the declared path would step outside it.
    """
    rendered = render_path(source.path, dict(parameters or {}), path + pointer("path"))
    location = _join(connection.location, rendered)
    if any(segment == ".." for segment in re.split(r"[\\/]", location)):
        raise SemanticValidationError([
            ValidationError(
                ErrorCode.UNSUPPORTED_SOURCE_COMBINATION,
                path + pointer("path"),
                "A source path may not contain '..' traversal segments.",
                {"path": source.path},
            )
        ])
    return location


def _join(base: str, relative: str) -> str:
    """Join a base location and a path without inventing or losing separators."""
    if not base:
        return relative
    if SCHEME.match(relative) or relative.startswith("/"):
        # Already fully qualified; the connection base does not apply.
        return relative
    return "{}/{}".format(base.rstrip("/"), relative.lstrip("/"))


def build_schema_ddl(columns: Tuple[ColumnSpec, ...], path: str = "") -> str:
    """Build a Spark DDL schema from the block's declared columns.

    Every declared column is included, dropped ones too: the file still contains
    them, and a schema that omits a column would shift every later field in a
    positional format.
    """
    if not columns:
        raise ResolutionError([
            ValidationError(
                ErrorCode.SOURCE_SCHEMA_MISMATCH,
                path + pointer("format"),
                "This format has no schema of its own; the block must declare columns.",
                {},
            )
        ])

    errors = []
    fields = []
    for index, column in enumerate(columns):
        column_path = pointer("columns", index)
        if UNSAFE_NAME.search(column.name):
            errors.append(ValidationError(
                ErrorCode.SOURCE_SCHEMA_MISMATCH,
                column_path + pointer("name"),
                "Column name {!r} cannot be quoted safely.".format(column.name),
                {"column": column.name},
            ))
            continue
        if not SAFE_TYPE.match(column.data_type.strip()):
            errors.append(ValidationError(
                ErrorCode.SOURCE_SCHEMA_MISMATCH,
                column_path + pointer("type"),
                "Column type {!r} is not a supported Spark type.".format(column.data_type),
                {"column": column.name, "type": column.data_type},
            ))
            continue
        problem = type_parameter_error(column.data_type)
        if problem is not None:
            errors.append(ValidationError(
                ErrorCode.SOURCE_SCHEMA_MISMATCH,
                column_path + pointer("type"),
                "Column type {!r}: {}".format(column.data_type, problem),
                {"column": column.name, "type": column.data_type},
            ))
            continue
        fields.append("`{}` {}".format(column.name.replace("`", "``"), column.data_type.strip()))
    if errors:
        raise ResolutionError(errors)
    return ", ".join(fields)


class FileSourceReader:
    """Reads a file source through Spark's native readers."""

    def __init__(
        self,
        spark: Any,
        connections: ConnectionResolver,
        parameters: Optional[Mapping[str, TypedValue]] = None,
    ) -> None:
        self._spark = spark
        self._connections = connections
        self._parameters = dict(parameters or {})

    def read(self, block: BlockSpec, artifacts: Mapping[str, bytes]) -> Any:
        source = block.source
        if not isinstance(source, FileSource):
            raise TypeError("FileSourceReader received a {} source".format(type(source).__name__))
        if source.format not in NATIVE_FORMATS:
            raise SemanticValidationError([
                ValidationError(
                    ErrorCode.UNSUPPORTED_SOURCE_COMBINATION,
                    pointer("pipeline", "blocks"),
                    "Format {!r} has no native reader; it is read through Cobrix.".format(
                        str(source.format)
                    ),
                    {"format": str(source.format), "dataframe": block.name},
                )
            ])

        connection = self._connections.resolve(source.connection)
        plan = build_read_plan(source, connection, self._parameters, columns=block.columns)

        reader = self._spark.read.format(plan.format).options(**plan.options)
        if plan.schema is not None:
            reader = reader.schema(plan.schema)
        try:
            return reader.load(plan.location)
        except Exception as failure:  # noqa: BLE001 - re-raised as a typed error
            raise RuntimeExecutionError([
                ValidationError(
                    ErrorCode.CONNECTION_UNAVAILABLE,
                    pointer("pipeline", "blocks"),
                    "Reading {!r} from {} failed: {}".format(
                        block.name, plan.format, str(failure).splitlines()[0][:500]
                    ),
                    {"dataframe": block.name, "connection": source.connection},
                )
            ]) from failure


def register(registry, reader: FileSourceReader) -> None:
    """Register `reader` for every format it can actually read."""
    registry.register_file(reader, NATIVE_FORMATS)


def reader_options(plan: FileRead) -> Dict[str, str]:
    """The options Spark receives; separated out for logging and manifests."""
    return dict(plan.options)
