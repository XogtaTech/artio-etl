"""Immutable domain model for a pipeline definition.

Parsing happens once, after structural validation, and converts an untrusted
dictionary into frozen dataclasses. Everything downstream — planner, executor,
dry-run — reads these types rather than raw dictionaries, so a typo becomes an
attribute error at import time instead of a silent `None` at run time.

Two properties matter beyond convenience:

* **Immutability.** A plan is derived from a definition and cached; a mutable
  definition would let one stage's edit leak into another's view of the same
  pipeline.
* **Round-trip fidelity.** `to_dict(parse(document)) == document` for every
  valid document, including `design`, which the engine preserves but ignores.
  The UI reads back what it wrote.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from typing import Any, Mapping, Optional, Sequence, Tuple

JsonValue = Any


class SourceKind(StrEnum):
    JDBC = "jdbc"
    ODBC = "odbc"
    FILE = "file"
    ICEBERG = "iceberg"
    DELTA = "delta"
    #: Contract 1.9. Read as a log of changes by a resident stream; this engine
    #: parses it so it can refuse it by name rather than fail on an unknown tag.
    CDC = "cdc"


class DatabaseMode(StrEnum):
    TABLE = "table"
    SQL = "sql"


class FileFormat(StrEnum):
    EBCDIC = "ebcdic"
    CSV = "csv"
    FIXED = "fixed"
    AVRO = "avro"
    PARQUET = "parquet"
    ORC = "orc"


class LayoutKind(StrEnum):
    COPYBOOK = "copybook"
    FILE_LAYOUT = "file-layout"
    EXTRACTED = "extracted"


class ArgumentKind(StrEnum):
    LITERAL = "literal"
    COLUMN = "column"


class JoinType(StrEnum):
    """How a derived dataframe is built.

    `PASSTHROUGH` is the odd one: it reads a single input and passes through
    the rows its predicates admit. It lives here rather than in a node kind of
    its own because `joins` is the list of dataframes derived from other
    dataframes, and a passthrough derives one (ADR 0007).
    """

    INNER = "inner"
    LEFT = "left"
    RIGHT = "right"
    FULL = "full"
    CROSS = "cross"
    SEMI = "semi"
    ANTI = "anti"
    PASSTHROUGH = "passthrough"


class TargetFormat(StrEnum):
    ICEBERG = "iceberg"
    DELTA = "delta"


class LoadMode(StrEnum):
    APPEND = "append"
    OVERWRITE = "overwrite"
    SCD2 = "scd2"
    CDC = "cdc"


class DeleteMode(StrEnum):
    HARD = "hard"
    SOFT = "soft"


class RuleKind(StrEnum):
    NOT_NULL = "notNull"
    UNIQUE = "unique"
    IN_SET = "inSet"
    BETWEEN = "between"
    MATCHES = "matches"
    MAX_LENGTH = "maxLength"


class GuardKind(StrEnum):
    """What a `when` guard interrogates — and therefore when it can be answered.

    `PARAMETER` is known before the run starts, so the planner resolves it and
    the plan already shows which branch executes. `ROW_COUNT` is a fact about
    data, so it cannot be settled until the counted dataframe exists. Keeping
    them as separate tags is the point: an author reading a plan can see whether
    a decision has been made or is still open (ADR 0006).
    """

    PARAMETER = "parameter"
    ROW_COUNT = "rowCount"


class GuardOperator(StrEnum):
    EQUALS = "equals"
    NOT_EQUALS = "notEquals"
    IN = "in"
    NOT_IN = "notIn"
    GREATER_THAN = "greaterThan"
    GREATER_OR_EQUAL = "greaterOrEqual"
    LESS_THAN = "lessThan"
    LESS_OR_EQUAL = "lessOrEqual"


class FailureAction(StrEnum):
    """What a failed rule does to the run.

    `FAIL` stops before the write; rejected rows still reach the dead-letter
    table, because the rows that broke a load are the ones an operator needs.
    """

    FAIL = "fail"
    WARN = "warn"
    QUARANTINE = "quarantine"


def _freeze(value: JsonValue) -> JsonValue:
    """Deep-freeze parsed JSON so a definition cannot be mutated in place."""
    if isinstance(value, dict):
        return MappingProxyType({key: _freeze(item) for key, item in value.items()})
    if isinstance(value, list):
        return tuple(_freeze(item) for item in value)
    return value


def _thaw(value: JsonValue) -> JsonValue:
    """Inverse of `_freeze`, for serialisation back to plain JSON types."""
    if isinstance(value, (MappingProxyType, dict)):
        return {key: _thaw(item) for key, item in value.items()}
    if isinstance(value, tuple):
        return [_thaw(item) for item in value]
    return value


@dataclass(frozen=True, slots=True)
class ParameterSpec:
    name: str
    type: str
    description: Optional[str] = None

    @staticmethod
    def parse(document: Mapping[str, JsonValue]) -> "ParameterSpec":
        return ParameterSpec(
            name=document["name"],
            type=document["type"],
            description=document.get("description"),
        )

    def to_dict(self) -> dict:
        result = {"name": self.name, "type": self.type}
        if self.description is not None:
            result["description"] = self.description
        return result


@dataclass(frozen=True, slots=True)
class TransformArgument:
    kind: ArgumentKind
    value: JsonValue

    @staticmethod
    def parse(document: Mapping[str, JsonValue]) -> "TransformArgument":
        return TransformArgument(kind=ArgumentKind(document["kind"]), value=document["value"])

    def to_dict(self) -> dict:
        return {"kind": str(self.kind), "value": self.value}


@dataclass(frozen=True, slots=True)
class WindowOrder:
    column: str
    desc: bool = False

    def to_dict(self) -> dict:
        result: dict = {"column": self.column}
        if self.desc:
            result["desc"] = True
        return result


@dataclass(frozen=True, slots=True)
class WindowSpec:
    """An OVER clause (contract 1.6): `partitionBy` and `orderBy` over source columns."""

    order_by: Tuple[WindowOrder, ...] = ()
    partition_by: Tuple[str, ...] = ()

    @staticmethod
    def parse(document: Mapping[str, JsonValue]) -> "WindowSpec":
        return WindowSpec(
            order_by=tuple(
                WindowOrder(item["column"], bool(item.get("desc", False)))
                for item in document.get("orderBy", ())
            ),
            partition_by=tuple(document.get("partitionBy", ())),
        )

    def to_dict(self) -> dict:
        result: dict = {}
        if self.partition_by:
            result["partitionBy"] = list(self.partition_by)
        result["orderBy"] = [item.to_dict() for item in self.order_by]
        return result


@dataclass(frozen=True, slots=True)
class TransformSpec:
    function: str
    arguments: Tuple[TransformArgument, ...] = ()
    window: Optional[WindowSpec] = None

    @staticmethod
    def parse(document: Mapping[str, JsonValue]) -> "TransformSpec":
        window = document.get("window")
        return TransformSpec(
            function=document["fn"],
            arguments=tuple(TransformArgument.parse(item) for item in document.get("args", ())),
            window=WindowSpec.parse(window) if window is not None else None,
        )

    def to_dict(self) -> dict:
        result: dict = {"fn": self.function}
        if self.arguments:
            result["args"] = [argument.to_dict() for argument in self.arguments]
        if self.window is not None:
            result["window"] = self.window.to_dict()
        return result


@dataclass(frozen=True, slots=True)
class RevealSpec:
    """Contract 1.12: reveal a protected column where it is read.

    The vault that protected the value decides, per purpose, whether a grant
    covers the request (artio-ingest ADR 0004). The document names no
    endpoint, credential or key; those come from the engine's environment.
    """

    protection: str
    purpose: str
    data_class: str
    column: Optional[str] = None
    subject_column: Optional[str] = None
    subject_type: Optional[str] = None

    @staticmethod
    def parse(document: Mapping[str, JsonValue]) -> "RevealSpec":
        return RevealSpec(
            protection=document["protection"],
            purpose=document["purpose"],
            data_class=document["class"],
            column=document.get("column"),
            subject_column=document.get("subjectColumn"),
            subject_type=document.get("subjectType"),
        )

    def to_dict(self) -> dict:
        result: dict = {"protection": self.protection, "purpose": self.purpose, "class": self.data_class}
        if self.column is not None:
            result["column"] = self.column
        if self.subject_column is not None:
            result["subjectColumn"] = self.subject_column
        if self.subject_type is not None:
            result["subjectType"] = self.subject_type
        return result


@dataclass(frozen=True, slots=True)
class ColumnSpec:
    name: str
    data_type: str
    keep: bool
    alias: Optional[str] = None
    transform: Optional[TransformSpec] = None
    reveal: Optional[RevealSpec] = None

    @property
    def output_name(self) -> str:
        """The projected name. Blueprint §3.3: the output name is alias ?? name."""
        return self.alias or self.name

    @staticmethod
    def parse(document: Mapping[str, JsonValue]) -> "ColumnSpec":
        transform = document.get("transform")
        return ColumnSpec(
            name=document["name"],
            data_type=document["type"],
            keep=document["keep"],
            alias=document.get("alias"),
            transform=TransformSpec.parse(transform) if transform is not None else None,
            reveal=RevealSpec.parse(document["reveal"]) if document.get("reveal") is not None else None,
        )

    def to_dict(self) -> dict:
        result: dict = {"name": self.name, "type": self.data_type, "keep": self.keep}
        if self.alias is not None:
            result["alias"] = self.alias
        if self.transform is not None:
            result["transform"] = self.transform.to_dict()
        if self.reveal is not None:
            result["reveal"] = self.reveal.to_dict()
        return result


@dataclass(frozen=True, slots=True)
class LayoutSpec:
    kind: LayoutKind
    ref: Optional[str] = None

    @staticmethod
    def parse(document: Mapping[str, JsonValue]) -> "LayoutSpec":
        return LayoutSpec(kind=LayoutKind(document["kind"]), ref=document.get("ref"))

    def to_dict(self) -> dict:
        result: dict = {"kind": str(self.kind)}
        if self.ref is not None:
            result["ref"] = self.ref
        return result


@dataclass(frozen=True, slots=True)
class DatabaseSource:
    kind: SourceKind
    connection: str
    mode: DatabaseMode
    table: Optional[str] = None
    sql: Optional[str] = None
    options: Mapping[str, JsonValue] = field(default_factory=dict)

    @staticmethod
    def parse(document: Mapping[str, JsonValue]) -> "DatabaseSource":
        return DatabaseSource(
            kind=SourceKind(document["kind"]),
            connection=document["connection"],
            mode=DatabaseMode(document["mode"]),
            table=document.get("table"),
            sql=document.get("sql"),
            options=_freeze(document.get("options", {})),
        )

    def to_dict(self) -> dict:
        result: dict = {
            "kind": str(self.kind),
            "connection": self.connection,
            "mode": str(self.mode),
        }
        if self.table is not None:
            result["table"] = self.table
        if self.sql is not None:
            result["sql"] = self.sql
        if self.options:
            result["options"] = _thaw(self.options)
        return result


@dataclass(frozen=True, slots=True)
class FileSource:
    kind: SourceKind
    connection: str
    format: FileFormat
    path: str
    layout: Optional[LayoutSpec] = None
    options: Mapping[str, JsonValue] = field(default_factory=dict)

    @staticmethod
    def parse(document: Mapping[str, JsonValue]) -> "FileSource":
        layout = document.get("layout")
        return FileSource(
            kind=SourceKind(document["kind"]),
            connection=document["connection"],
            format=FileFormat(document["format"]),
            path=document["path"],
            layout=LayoutSpec.parse(layout) if layout is not None else None,
            options=_freeze(document.get("options", {})),
        )

    def to_dict(self) -> dict:
        result: dict = {
            "kind": str(self.kind),
            "connection": self.connection,
            "format": str(self.format),
            "path": self.path,
        }
        if self.layout is not None:
            result["layout"] = self.layout.to_dict()
        if self.options:
            result["options"] = _thaw(self.options)
        return result


@dataclass(frozen=True, slots=True)
class TableSource:
    kind: SourceKind
    catalog: str
    table: str
    options: Mapping[str, JsonValue] = field(default_factory=dict)

    @staticmethod
    def parse(document: Mapping[str, JsonValue]) -> "TableSource":
        return TableSource(
            kind=SourceKind(document["kind"]),
            catalog=document["catalog"],
            table=document["table"],
            options=_freeze(document.get("options", {})),
        )

    def to_dict(self) -> dict:
        result: dict = {
            "kind": str(self.kind),
            "catalog": self.catalog,
            "table": self.table,
        }
        if self.options:
            result["options"] = _thaw(self.options)
        return result


@dataclass(frozen=True, slots=True)
class CdcSource:
    """A table read as a log of changes (contract 1.9).

    Only the identity is modelled. Everything else (slots, offsets, snapshot
    modes, ...) belongs to the resident stream under `artio-etl serve`, and this
    engine refuses the block before it would read any of it
    (CDC_REQUIRES_SERVE).
    """

    kind: SourceKind
    connection: str
    driver: str
    settings: Mapping[str, JsonValue] = field(default_factory=dict)

    @staticmethod
    def parse(document: Mapping[str, JsonValue]) -> "CdcSource":
        rest = {key: value for key, value in document.items() if key not in {"kind", "connection", "driver"}}
        return CdcSource(
            kind=SourceKind.CDC,
            connection=document["connection"],
            driver=document["driver"],
            settings=_freeze(rest),
        )

    def to_dict(self) -> dict:
        result: dict = {"kind": "cdc", "connection": self.connection, "driver": self.driver}
        result.update(_thaw(self.settings))
        return result


def parse_source(document: Mapping[str, JsonValue]):
    """Dispatch on the discriminator, matching the schema's if/then encoding."""
    kind = SourceKind(document["kind"])
    if kind is SourceKind.CDC:
        return CdcSource.parse(document)
    if kind is SourceKind.FILE:
        return FileSource.parse(document)
    if kind in {SourceKind.ICEBERG, SourceKind.DELTA}:
        return TableSource.parse(document)
    return DatabaseSource.parse(document)


@dataclass(frozen=True, slots=True)
class GuardSpec:
    """One comparison deciding whether a node runs at all (ADR 0006).

    Deliberately not an expression language. The planner must stay free of
    Spark, so a parameter guard has to be answerable in Python; and a
    hand-rolled expression evaluator would be both a new dialect to document and
    a new place for injection. A comparison also type-checks against the
    parameter's declared type at validation time rather than at 3am.
    """

    kind: GuardKind
    operator: GuardOperator
    value: JsonValue
    #: Set for `PARAMETER` guards; the parameter this pipeline declares.
    parameter: Optional[str] = None
    #: Set for `ROW_COUNT` guards; the dataframe whose rows are counted.
    dataframe: Optional[str] = None

    @staticmethod
    def parse(document: Mapping[str, JsonValue]) -> "GuardSpec":
        return GuardSpec(
            kind=GuardKind(document["kind"]),
            operator=GuardOperator(document["operator"]),
            value=_freeze(document["value"]),
            parameter=document.get("parameter"),
            dataframe=document.get("dataframe"),
        )

    def to_dict(self) -> dict:
        result: dict = {"kind": str(self.kind)}
        if self.parameter is not None:
            result["parameter"] = self.parameter
        if self.dataframe is not None:
            result["dataframe"] = self.dataframe
        result["operator"] = str(self.operator)
        result["value"] = _thaw(self.value)
        return result

    @property
    def subject(self) -> str:
        """What is being compared, for messages and plan output."""
        if self.kind is GuardKind.PARAMETER:
            return "parameter {!r}".format(self.parameter)
        return "row count of {!r}".format(self.dataframe)

    def describe(self) -> str:
        """`parameter 'load_mode' equals 'full'` — one readable clause."""
        return "{} {} {}".format(self.subject, str(self.operator), json.dumps(_thaw(self.value)))


#: Spark's row-expanding generators a block may declare (contract 1.7).
GENERATOR_FUNCTIONS = (
    "explode", "explode_outer", "posexplode", "posexplode_outer", "inline", "inline_outer",
)


@dataclass(frozen=True, slots=True)
class GeneratorSpec:
    """`explode`/`posexplode`/`inline` (and `_outer`) over one projected column."""

    function: str
    column: str
    aliases: Tuple[str, ...] = ()
    drop_input: bool = False

    @property
    def outer(self) -> bool:
        return self.function.endswith("_outer")

    @staticmethod
    def parse(document: Mapping[str, JsonValue]) -> "GeneratorSpec":
        return GeneratorSpec(
            function=document["fn"],
            column=document["column"],
            aliases=tuple(document.get("as", ())),
            drop_input=bool(document.get("dropInput", False)),
        )

    def to_dict(self) -> dict:
        result: dict = {"fn": self.function, "column": self.column}
        if self.aliases:
            result["as"] = list(self.aliases)
        if self.drop_input:
            result["dropInput"] = True
        return result


@dataclass(frozen=True, slots=True)
class BlockSpec:
    name: str
    source: Any
    columns: Tuple[ColumnSpec, ...] = ()
    cache: Optional[bool] = None
    quality: Optional["QualitySpec"] = None
    when: Optional[GuardSpec] = None
    #: Contract 1.7. Predicates over the block's source columns (before the
    #: projection), and a cap on the rows it yields. With a generator the cap
    #: counts generated rows and filters naming a generated column run after the
    #: expansion; see `transforms.block`.
    filters: Tuple[str, ...] = ()
    limit: Optional[int] = None
    generator: Optional[GeneratorSpec] = None
    #: Contract 1.11 (`preserveOrder`): whether rows leave a block with window
    #: columns in the order they were read. Accepted and without effect on
    #: Spark, which keeps no input order through a window either way.
    preserve_order: bool = False

    @staticmethod
    def parse(document: Mapping[str, JsonValue]) -> "BlockSpec":
        return BlockSpec(
            name=document["name"],
            source=parse_source(document["source"]),
            columns=tuple(ColumnSpec.parse(item) for item in document.get("columns", ())),
            cache=document.get("cache"),
            quality=QualitySpec.parse(document["quality"]) if "quality" in document else None,
            when=GuardSpec.parse(document["when"]) if "when" in document else None,
            filters=tuple(document.get("filters", ())),
            limit=document.get("limit"),
            generator=(
                GeneratorSpec.parse(document["generator"]) if "generator" in document else None
            ),
            preserve_order=bool(document.get("preserveOrder", False)),
        )

    def to_dict(self) -> dict:
        result: dict = {"name": self.name, "source": self.source.to_dict()}
        if self.filters:
            result["filters"] = list(self.filters)
        if self.limit is not None:
            result["limit"] = self.limit
        if self.generator is not None:
            result["generator"] = self.generator.to_dict()
        if self.columns:
            result["columns"] = [column.to_dict() for column in self.columns]
        if self.cache is not None:
            result["cache"] = self.cache
        if self.quality is not None:
            result["quality"] = self.quality.to_dict()
        if self.when is not None:
            result["when"] = self.when.to_dict()
        if self.preserve_order:
            result["preserveOrder"] = True
        return result


@dataclass(frozen=True, slots=True)
class AggregateSpec:
    """One aggregation over the rows of a group.

    The owning column is the implicit and only argument, mirroring how a block
    transform owns its column (blueprint §3.3). There are therefore no `args`
    here: an aggregate that needed a second argument — `percentile`, `corr` —
    is outside this model rather than half-expressed by it (ADR 0008).

    Contract 1.7 made that room: `arguments` carries what follows the owning
    column, and `distinct` is `fn(DISTINCT column)`.
    """

    column: str
    function: str
    alias: Optional[str] = None
    #: Contract 1.7: arguments beyond the owning column (a percentage, the second
    #: column of corr/max_by, a listagg delimiter, ignoreNulls), `DISTINCT`, and
    #: `WITHIN GROUP`, which is declarable so that its refusal is typed.
    arguments: Tuple[TransformArgument, ...] = ()
    distinct: bool = False
    within_group: Tuple[str, ...] = ()

    @property
    def output_name(self) -> str:
        """The projected name: `alias ?? fn_column`.

        Spark's own default would be `sum(amount)`, which is legal as a column
        name but awkward everywhere downstream — a target's column list, a
        quality rule, a `having` predicate. `sum_amount` is an identifier.
        """
        return self.alias or "{}_{}".format(self.function, self.column)

    @staticmethod
    def parse(document: Mapping[str, JsonValue]) -> "AggregateSpec":
        return AggregateSpec(
            column=document["column"],
            function=document["fn"],
            alias=document.get("alias"),
            arguments=tuple(TransformArgument.parse(item) for item in document.get("args", ())),
            distinct=bool(document.get("distinct", False)),
            within_group=tuple(document.get("withinGroup", ())),
        )

    def to_dict(self) -> dict:
        result: dict = {"column": self.column, "fn": self.function}
        if self.alias is not None:
            result["alias"] = self.alias
        if self.arguments:
            result["args"] = [argument.to_dict() for argument in self.arguments]
        if self.distinct:
            result["distinct"] = True
        if self.within_group:
            result["withinGroup"] = list(self.within_group)
        return result


@dataclass(frozen=True, slots=True)
class JoinSpec:
    name: str
    left: str
    type: JoinType
    #: Absent for a `passthrough`, which reads one input. Others have two.
    right: Optional[str] = None
    using: Tuple[str, ...] = ()
    #: Predicates over the derived rows, applied *before* grouping — SQL's
    #: `WHERE`. `having` is the post-grouping half (ADR 0008).
    filters: Tuple[str, ...] = ()
    group_by: Tuple[str, ...] = ()
    aggregates: Tuple["AggregateSpec", ...] = ()
    #: Predicates over the grouped rows, applied *after* aggregation — SQL's
    #: `HAVING`. These may name group keys and aggregate output names.
    having: Tuple[str, ...] = ()
    when: Optional[GuardSpec] = None

    @staticmethod
    def parse(document: Mapping[str, JsonValue]) -> "JoinSpec":
        return JoinSpec(
            name=document["name"],
            left=document["left"],
            right=document.get("right"),
            type=JoinType(document["type"]),
            using=tuple(document.get("using", ())),
            filters=tuple(document.get("filters", ())),
            group_by=tuple(document.get("groupBy", ())),
            aggregates=tuple(
                AggregateSpec.parse(item) for item in document.get("aggregates", ())
            ),
            having=tuple(document.get("having", ())),
            when=GuardSpec.parse(document["when"]) if "when" in document else None,
        )

    @property
    def is_passthrough(self) -> bool:
        return self.type is JoinType.PASSTHROUGH

    @property
    def is_aggregating(self) -> bool:
        """Whether this node reduces its rows.

        The contract keeps `groupBy` and `aggregates` together, so either field
        answers this; asking here means the rest of the engine never has to pick
        which one to trust.
        """
        return bool(self.group_by) or bool(self.aggregates)

    def grouped_output(self) -> Tuple[str, ...]:
        """Output columns after grouping: the keys, then the aggregates.

        Grouping is the one derivation that *narrows* what a node produces, so
        this deliberately does not begin from the input columns.
        """
        return tuple(self.group_by) + tuple(
            aggregate.output_name for aggregate in self.aggregates
        )

    @property
    def inputs(self) -> Tuple[str, ...]:
        """Every dataframe this node reads: one for a passthrough, two otherwise.

        Planning, cycle detection, column resolution, lineage and the canvas all
        ask here rather than reaching for `right`, so arity is decided once
        instead of in six places that could disagree (ADR 0007).
        """
        return (self.left,) if self.right is None else (self.left, self.right)

    def to_dict(self) -> dict:
        result: dict = {
            "name": self.name,
            "left": self.left,
        }
        if self.right is not None:
            result["right"] = self.right
        result["type"] = str(self.type)
        if self.using:
            result["using"] = list(self.using)
        if self.filters:
            result["filters"] = list(self.filters)
        if self.group_by:
            result["groupBy"] = list(self.group_by)
        if self.aggregates:
            result["aggregates"] = [item.to_dict() for item in self.aggregates]
        if self.having:
            result["having"] = list(self.having)
        if self.when is not None:
            result["when"] = self.when.to_dict()
        return result


@dataclass(frozen=True, slots=True)
class LoadSpec:
    """One variant per load mode; only the fields the mode defines are set."""

    mode: LoadMode
    strategy: Optional[str] = None
    keys: Tuple[str, ...] = ()
    tracked_columns: Tuple[str, ...] = ()
    effective_from: Optional[str] = None
    effective_to: Optional[str] = None
    current_flag: Optional[str] = None
    operation_column: Optional[str] = None
    sequence_column: Optional[str] = None
    operations: Mapping[str, Tuple[str, ...]] = field(default_factory=dict)
    delete_mode: Optional[DeleteMode] = None
    #: overwrite (contract 1.6+): only the rows this predicate names are replaced.
    overwrite_filter: Optional[str] = None
    #: scd2 (contract 1.6): the target column a deletion is recorded in, and how a
    #: deletion reaches the load. Parsed so that what this engine cannot do is
    #: refused by name instead of ignored.
    deleted_flag: Optional[str] = None
    deletes: Optional[Mapping[str, JsonValue]] = None

    @staticmethod
    def parse(document: Mapping[str, JsonValue]) -> "LoadSpec":
        mode = LoadMode(document["mode"])
        operations = document.get("operations")
        return LoadSpec(
            mode=mode,
            strategy=document.get("strategy"),
            keys=tuple(document.get("keys", ())),
            tracked_columns=tuple(document.get("trackedColumns", ())),
            effective_from=document.get("effectiveFrom"),
            effective_to=document.get("effectiveTo"),
            current_flag=document.get("currentFlag"),
            operation_column=document.get("operationColumn"),
            sequence_column=document.get("sequenceColumn"),
            operations=MappingProxyType(
                {key: tuple(value) for key, value in operations.items()}
            ) if operations is not None else MappingProxyType({}),
            delete_mode=DeleteMode(document["deleteMode"]) if "deleteMode" in document else None,
            overwrite_filter=document.get("overwriteFilter"),
            deleted_flag=document.get("deletedFlag"),
            deletes=_freeze(document["deletes"]) if "deletes" in document else None,
        )

    def to_dict(self) -> dict:
        result: dict = {"mode": str(self.mode)}
        if self.strategy is not None:
            result["strategy"] = self.strategy
        if self.keys:
            result["keys"] = list(self.keys)
        if self.tracked_columns:
            result["trackedColumns"] = list(self.tracked_columns)
        if self.effective_from is not None:
            result["effectiveFrom"] = self.effective_from
        if self.effective_to is not None:
            result["effectiveTo"] = self.effective_to
        if self.current_flag is not None:
            result["currentFlag"] = self.current_flag
        if self.operation_column is not None:
            result["operationColumn"] = self.operation_column
        if self.sequence_column is not None:
            result["sequenceColumn"] = self.sequence_column
        if self.operations:
            result["operations"] = {key: list(value) for key, value in self.operations.items()}
        if self.delete_mode is not None:
            result["deleteMode"] = str(self.delete_mode)
        if self.overwrite_filter is not None:
            result["overwriteFilter"] = self.overwrite_filter
        if self.deleted_flag is not None:
            result["deletedFlag"] = self.deleted_flag
        if self.deletes is not None:
            result["deletes"] = _thaw(self.deletes)
        return result


@dataclass(frozen=True, slots=True)
class DeadLetterSpec:
    """Where rejected rows go. Mandatory wherever quality rules exist."""

    format: TargetFormat
    catalog: str
    table: str

    @staticmethod
    def parse(document: Mapping[str, JsonValue]) -> "DeadLetterSpec":
        return DeadLetterSpec(
            format=TargetFormat(document["format"]),
            catalog=document["catalog"],
            table=document["table"],
        )

    def to_dict(self) -> dict:
        return {"format": str(self.format), "catalog": self.catalog, "table": self.table}


@dataclass(frozen=True, slots=True)
class ColumnRule:
    """A constraint on one column's values."""

    column: str
    kind: RuleKind
    values: Tuple[JsonValue, ...] = ()
    minimum: Optional[float] = None
    maximum: Optional[float] = None
    pattern: Optional[str] = None
    length: Optional[int] = None
    #: Fraction of rows allowed to fail before the rule does. Zero by default:
    #: a threshold nobody chose is not a threshold anyone should rely on.
    tolerance: float = 0.0

    @property
    def name(self) -> str:
        return "{}_{}".format(self.column, str(self.kind))

    @staticmethod
    def parse(document: Mapping[str, JsonValue]) -> "ColumnRule":
        return ColumnRule(
            column=document["column"],
            kind=RuleKind(document["kind"]),
            values=tuple(document.get("values", ())),
            minimum=document.get("minimum"),
            maximum=document.get("maximum"),
            pattern=document.get("pattern"),
            length=document.get("length"),
            tolerance=document.get("tolerance", 0.0),
        )

    def to_dict(self) -> dict:
        result: dict = {"column": self.column, "kind": str(self.kind)}
        if self.values:
            result["values"] = list(self.values)
        if self.minimum is not None:
            result["minimum"] = self.minimum
        if self.maximum is not None:
            result["maximum"] = self.maximum
        if self.pattern is not None:
            result["pattern"] = self.pattern
        if self.length is not None:
            result["length"] = self.length
        if self.tolerance:
            result["tolerance"] = self.tolerance
        return result


@dataclass(frozen=True, slots=True)
class RowRule:
    """A predicate every row must satisfy."""

    name: str
    expression: str
    tolerance: float = 0.0

    @staticmethod
    def parse(document: Mapping[str, JsonValue]) -> "RowRule":
        return RowRule(
            name=document["name"],
            expression=document["expression"],
            tolerance=document.get("tolerance", 0.0),
        )

    def to_dict(self) -> dict:
        result: dict = {"name": self.name, "expression": self.expression}
        if self.tolerance:
            result["tolerance"] = self.tolerance
        return result


@dataclass(frozen=True, slots=True)
class QualitySpec:
    """Rules, and where the rows that break them go."""

    dead_letter: DeadLetterSpec
    on_failure: FailureAction = FailureAction.FAIL
    columns: Tuple[ColumnRule, ...] = ()
    rows: Tuple[RowRule, ...] = ()

    @property
    def rule_names(self) -> Tuple[str, ...]:
        return tuple(rule.name for rule in self.columns) + tuple(rule.name for rule in self.rows)

    @staticmethod
    def parse(document: Mapping[str, JsonValue]) -> "QualitySpec":
        return QualitySpec(
            dead_letter=DeadLetterSpec.parse(document["deadLetter"]),
            on_failure=FailureAction(document.get("onFailure", "fail")),
            columns=tuple(ColumnRule.parse(item) for item in document.get("columns", ())),
            rows=tuple(RowRule.parse(item) for item in document.get("rows", ())),
        )

    def to_dict(self) -> dict:
        result: dict = {"deadLetter": self.dead_letter.to_dict()}
        if self.on_failure is not FailureAction.FAIL:
            result["onFailure"] = str(self.on_failure)
        if self.columns:
            result["columns"] = [rule.to_dict() for rule in self.columns]
        if self.rows:
            result["rows"] = [rule.to_dict() for rule in self.rows]
        return result


@dataclass(frozen=True, slots=True)
class TargetSpec:
    block: str
    format: TargetFormat
    catalog: str
    table: str
    load: LoadSpec
    quality: Optional[QualitySpec] = None
    when: Optional[GuardSpec] = None
    #: Contract 1.8: properties the target must have, answered before a write.
    guarantees: Tuple[str, ...] = ()
    #: Contract 1.10: table maintenance between the batches of a resident cdc
    #: stream. Kept verbatim; this engine refuses it (see validation/semantic.py).
    maintenance: Optional[Mapping[str, JsonValue]] = None
    #: Contract 1.13: a delivery to a database, file or Kafka topic outside the
    #: lake, run by the Go engine (artio-etl). Kept verbatim so validation can
    #: refuse it by name; a delivery target has no format, catalog, table or
    #: load, and those fields are None on it.
    deliver: Optional[Mapping[str, JsonValue]] = None

    @property
    def is_delivery(self) -> bool:
        return self.deliver is not None

    @staticmethod
    def parse(document: Mapping[str, JsonValue]) -> "TargetSpec":
        if "deliver" in document:
            return TargetSpec(
                block=document["block"],
                format=None,  # type: ignore[arg-type]
                catalog=None,  # type: ignore[arg-type]
                table=None,  # type: ignore[arg-type]
                load=None,  # type: ignore[arg-type]
                when=GuardSpec.parse(document["when"]) if "when" in document else None,
                deliver=_freeze(document["deliver"]),
            )
        return TargetSpec(
            block=document["block"],
            format=TargetFormat(document["format"]),
            catalog=document["catalog"],
            table=document["table"],
            load=LoadSpec.parse(document["load"]),
            quality=QualitySpec.parse(document["quality"]) if "quality" in document else None,
            when=GuardSpec.parse(document["when"]) if "when" in document else None,
            guarantees=tuple(document.get("guarantees", ())),
            maintenance=_freeze(document["maintenance"]) if "maintenance" in document else None,
        )

    def to_dict(self) -> dict:
        if self.deliver is not None:
            delivery: dict = {"block": self.block, "deliver": _thaw(self.deliver)}
            if self.when is not None:
                delivery["when"] = self.when.to_dict()
            return delivery
        result = {
            "block": self.block,
            "format": str(self.format),
            "catalog": self.catalog,
            "table": self.table,
            "load": self.load.to_dict(),
        }
        if self.quality is not None:
            result["quality"] = self.quality.to_dict()
        if self.when is not None:
            result["when"] = self.when.to_dict()
        if self.guarantees:
            result["guarantees"] = list(self.guarantees)
        if self.maintenance is not None:
            result["maintenance"] = _thaw(self.maintenance)
        return result


@dataclass(frozen=True, slots=True)
class PipelineDefinition:
    version: str
    name: str
    description: Optional[str] = None
    parameters: Tuple[ParameterSpec, ...] = ()
    blocks: Tuple[BlockSpec, ...] = ()
    joins: Tuple[JoinSpec, ...] = ()
    targets: Tuple[TargetSpec, ...] = ()
    design: Optional[Mapping[str, JsonValue]] = None

    @staticmethod
    def parse(document: Mapping[str, JsonValue]) -> "PipelineDefinition":
        pipeline = document["pipeline"]
        design = pipeline.get("design")
        return PipelineDefinition(
            version=document["version"],
            name=pipeline["name"],
            description=pipeline.get("description"),
            parameters=tuple(ParameterSpec.parse(item) for item in pipeline.get("parameters", ())),
            blocks=tuple(BlockSpec.parse(item) for item in pipeline.get("blocks", ())),
            joins=tuple(JoinSpec.parse(item) for item in pipeline.get("joins", ())),
            targets=tuple(TargetSpec.parse(item) for item in pipeline.get("targets", ())),
            # Preserved verbatim; planning ignores it (blueprint §3.1).
            design=_freeze(design) if design is not None else None,
        )

    def to_dict(self) -> dict:
        pipeline: dict = {"name": self.name}
        if self.description is not None:
            pipeline["description"] = self.description
        if self.design is not None:
            pipeline["design"] = _thaw(self.design)
        if self.parameters:
            pipeline["parameters"] = [item.to_dict() for item in self.parameters]
        pipeline["blocks"] = [item.to_dict() for item in self.blocks]
        if self.joins:
            pipeline["joins"] = [item.to_dict() for item in self.joins]
        pipeline["targets"] = [item.to_dict() for item in self.targets]
        return {"version": self.version, "pipeline": pipeline}

    def dataframe_names(self) -> Tuple[str, ...]:
        """Every produced dataframe, blocks first then joins, in declared order."""
        return tuple(block.name for block in self.blocks) + tuple(join.name for join in self.joins)


def parse_pipeline(document: Mapping[str, JsonValue]) -> PipelineDefinition:
    return PipelineDefinition.parse(document)
