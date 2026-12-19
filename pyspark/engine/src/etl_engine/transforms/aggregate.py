"""Grouping and aggregation for a derived dataframe (ADR 0008).

A join node may reduce its rows: `groupBy` names the keys, `aggregates` names
one reduction per output column, and `having` filters what survives. The output
is exactly the keys plus the aggregates — grouping is the one derivation in the
contract that *narrows* what a node produces.

Dispatch mirrors `transforms.apply`: `F.call_function` with the owning column as
its only argument, and the name taken from an allowlist. The allowlist here is
the registry's `aggregates` array, which is deliberately a different list from
its `functions` array. ADR 0002 keeps aggregates out of the transform path
because an aggregate in a block's column transform has no grouping to reduce
over; this module is the only place they are reachable, and a transform name is
just as unreachable from here.

PySpark is imported lazily, as it is in `transforms.apply`, so importing this
module stays cheap for callers that only want the pure helpers.
"""

from __future__ import annotations

import re
from typing import Any, List, Mapping, Sequence, Tuple

from etl_engine import compat
from etl_engine.errors import (
    ErrorCode,
    RegistryValidationError,
    ResolutionError,
    ValidationError,
    pointer,
)
from etl_engine.models import AggregateSpec, JoinSpec


def index_aggregates(registry: Mapping[str, Any]) -> Mapping[str, Mapping[str, Any]]:
    """Name -> aggregate entry, for the lookups below."""
    return {entry["name"]: entry for entry in registry.get("aggregates", ())}


def resolve_aggregate(
    name: str, aggregates: Mapping[str, Mapping[str, Any]], path: str
) -> Mapping[str, Any]:
    """Return the registry entry for `name`, or raise a typed registry error.

    A transform name reaches this and fails as unknown, which is the intended
    answer: the two vocabularies are separate lists precisely so that neither
    can be reached from the other's position in the document.
    """
    entry = aggregates.get(name)
    if entry is None:
        raise RegistryValidationError([
            ValidationError(
                ErrorCode.UNKNOWN_AGGREGATE,
                path,
                "Aggregate {!r} is not in the registry.".format(name),
                {"aggregate": name},
            )
        ])
    if not entry.get("enabled", True):
        raise RegistryValidationError([
            ValidationError(
                ErrorCode.AGGREGATE_DISABLED,
                path,
                "Aggregate {!r} is disabled: {}.".format(
                    name, entry.get("disabledReason", "unsafe")
                ),
                {"aggregate": name, "reason": entry.get("disabledReason")},
            )
        ])
    return entry


def _column_module():
    from pyspark.sql import functions as F  # noqa: N812 - Spark's own convention

    return F


_NAME = re.compile(r"^[a-z_][a-z0-9_]*$")


def _quote(identifier: str) -> str:
    """A Spark identifier, quoted: a backtick inside it is doubled."""
    return "`{}`".format(identifier.replace("`", "``"))


def _sql_literal(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return repr(value)
    return "'{}'".format(str(value).replace("\\", "\\\\").replace("'", "\\'"))


def aggregate_expression(
    aggregate: AggregateSpec,
    aggregates: Mapping[str, Mapping[str, Any]],
    path: str = "",
    set_distinct: bool = False,
) -> Any:
    """The Column expression for one aggregate, aliased to its output name.

    The owning column is the first argument; contract 1.7 adds the rest as tagged
    values, so a literal is `F.lit` and a column is `F.col` and nothing reaches
    Spark as text. The one exception is DISTINCT: the DataFrame API has no
    generic distinct call, so that form is spelled as a SQL expression whose
    every part is controlled — the function name must match the registry and an
    identifier pattern, columns are backtick-quoted, literals are escaped.
    """
    F = _column_module()
    resolve_aggregate(aggregate.function, aggregates, path + pointer("fn"))
    problems = argument_problems(aggregate)
    if problems:
        code, message, details = problems[0]
        raise RegistryValidationError([ValidationError(code, path, message, details)])
    name = canonical_aggregate(aggregate.function)
    owner = F.col(aggregate.column)
    arguments = [
        F.col(str(argument.value)) if str(argument.kind) == "column" else F.lit(argument.value)
        for argument in aggregate.arguments
    ]
    if aggregate.distinct and set_distinct:
        # count(DISTINCT ...) as one more buffer of the same aggregation: the
        # number of distinct rows with no null in them, which is what count
        # distinct is. See `needs_set_distinct`.
        row = [owner] + arguments
        value = row[0] if len(row) == 1 else F.struct(*row)
        if len(row) > 1:
            anynull = row[0].isNull()
            for column in row[1:]:
                anynull = anynull | column.isNull()
            value = F.when(anynull, F.lit(None)).otherwise(value)
        expression = F.size(F.collect_set(value)).cast("bigint")
    elif aggregate.distinct:
        if not _NAME.match(aggregate.function):
            raise RegistryValidationError([ValidationError(
                ErrorCode.UNKNOWN_AGGREGATE, path + pointer("fn"),
                "Aggregate name is not a plain identifier.", {"aggregate": aggregate.function},
            )])
        parts = [_quote(aggregate.column)] + [
            _quote(str(argument.value)) if str(argument.kind) == "column"
            else _sql_literal(argument.value)
            for argument in aggregate.arguments
        ]
        expression = F.expr("{}(DISTINCT {})".format(aggregate.function, ", ".join(parts)))
    else:
        expression = compat.call_function(aggregate.function, owner, *arguments)
    return expression.alias(aggregate.output_name)


def referenced_columns(join: JoinSpec) -> Tuple[str, ...]:
    """Every pre-grouping column this node's grouping reads: keys and owners."""
    names: List[str] = list(join.group_by)
    for aggregate in join.aggregates:
        names.append(aggregate.column)
        names.extend(
            str(argument.value) for argument in aggregate.arguments
            if str(argument.kind) == "column"
        )
    seen = set()
    return tuple(name for name in names if not (name in seen or seen.add(name)))


def verify_grouping(join: JoinSpec, available: Sequence[str], path: str) -> None:
    """Keys and aggregated columns must exist, and outputs must not collide.

    This is the rule SQL states as "every selected column is a key or an
    aggregate". The contract enforces it structurally — the output *is* the keys
    plus the aggregates — so what is left to check is that the names on both
    sides resolve, and that two of them do not claim the same output name.
    """
    errors: List[ValidationError] = []
    present = set(available)

    for position, key in enumerate(join.group_by):
        if key not in present:
            errors.append(ValidationError(
                ErrorCode.COLUMN_NOT_FOUND,
                path + pointer("groupBy", position),
                "Group key {!r} is not present on {!r}.".format(key, join.name),
                {"column": key, "dataframe": join.name},
            ))

    for position, aggregate in enumerate(join.aggregates):
        if aggregate.column not in present:
            errors.append(ValidationError(
                ErrorCode.COLUMN_NOT_FOUND,
                path + pointer("aggregates", position, "column"),
                "Aggregate {}({!r}) on {!r} names a column the node does not produce.".format(
                    aggregate.function, aggregate.column, join.name
                ),
                {"column": aggregate.column, "dataframe": join.name},
            ))

    for position, aggregate in enumerate(join.aggregates):
        for argument_position, argument in enumerate(aggregate.arguments):
            if str(argument.kind) == "column" and str(argument.value) not in present:
                errors.append(ValidationError(
                    ErrorCode.COLUMN_NOT_FOUND,
                    path + pointer("aggregates", position, "args", argument_position),
                    "Aggregate {}({!r}, ...) on {!r} names a column the node does not produce.".format(
                        aggregate.function, aggregate.column, join.name
                    ),
                    {"column": str(argument.value), "dataframe": join.name},
                ))

    seen: dict = {}
    for position, name in enumerate(join.grouped_output()):
        if name in seen:
            errors.append(ValidationError(
                ErrorCode.DUPLICATE_OUTPUT_COLUMN,
                path + pointer("aggregates", max(position - len(join.group_by), 0)),
                "Grouping {!r} produces column {!r} more than once; alias one of them.".format(
                    join.name, name
                ),
                {"column": name, "dataframe": join.name},
            ))
        seen[name] = position

    if errors:
        raise ResolutionError(errors)


#: Aggregates whose partial buffer is a few numbers, whatever the group holds.
LIGHT_AGGREGATES = frozenset({
    "count", "sum", "avg", "mean", "min", "max", "count_if", "bool_and", "bool_or", "every",
    "some", "any", "first", "last", "any_value", "stddev", "stddev_samp", "stddev_pop",
    "variance", "var_samp", "var_pop", "corr", "covar_pop", "covar_samp",
})


def needs_set_distinct(join: JoinSpec) -> bool:
    """True when `count(DISTINCT ...)` should be computed as `size(collect_set(...))`.

    Spark plans a DISTINCT aggregate beside other aggregates by grouping on the
    keys *and* the distinct column first, then regrouping on the keys. Every
    other aggregate's partial buffer then lives once per (keys, distinct value)
    group, and with percentile, collect_set, listagg or approx_count_distinct in
    the list (a HyperLogLog buffer of 52 longs) that is millions of heavy
    buffers: aggregate_wide cost 33 s against 6 s for the same list without the
    DISTINCT. Computing the distinct count as one more buffer keeps the node a
    single partial/final aggregation. It is only chosen when a heavy aggregate
    shares the node; beside cheap ones Spark's own plan is the better one, since
    the set is bounded by the group's distinct values rather than spread over
    the shuffle.
    """
    distinct_counts = [
        a for a in join.aggregates
        if a.distinct and canonical_aggregate(a.function) == "count"
    ]
    if not distinct_counts:
        return False
    return any(
        not a.distinct and canonical_aggregate(a.function) not in LIGHT_AGGREGATES
        for a in join.aggregates
    )


def apply_grouping(
    frame: Any,
    join: JoinSpec,
    registry: Mapping[str, Any],
    path: str = "",
) -> Any:
    """Group and aggregate one derived dataframe.

    Callers apply `filters` before this and `having` after it, which is the
    whole of the WHERE/HAVING distinction.
    """
    if not join.is_aggregating:
        return frame
    verify_grouping(join, frame.columns, path)
    aggregates = index_aggregates(registry)
    set_distinct = needs_set_distinct(join)
    expressions = [
        aggregate_expression(
            aggregate, aggregates, path + pointer("aggregates", position),
            set_distinct=set_distinct and canonical_aggregate(aggregate.function) == "count",
        )
        for position, aggregate in enumerate(join.aggregates)
    ]
    return frame.groupBy(*[frame[key] for key in join.group_by]).agg(*expressions)


# --- contract 1.7: arguments and DISTINCT ------------------------------------

#: Spark's alternative names for aggregates; the arguments mean the same thing.
ALIASES = {"approx_percentile": "percentile_approx", "array_agg": "collect_list", "string_agg": "listagg"}

#: DISTINCT is refused for these, as the Go engine refuses it. Spark rejects
#: `mode` outright; for min and max the flag changes nothing; for the rest the
#: answer depends on which of several equal inputs is kept, which Spark leaves
#: to its shuffle, so a differential run could never settle it.
DISTINCT_REFUSED = frozenset(
    {"mode", "min", "max", "first", "last", "any_value", "max_by", "min_by"}
)

TWO_COLUMN = frozenset({"corr", "covar_pop", "covar_samp"})
BY_COLUMN = frozenset({"max_by", "min_by"})
NULLS_FLAG = frozenset({"first", "last", "any_value"})
DELIMITED = frozenset({"listagg"})
PERCENTILE = frozenset({"percentile_approx"})

#: Spark's default accuracy for percentile_approx.
DEFAULT_ACCURACY = 10000


def canonical_aggregate(name: str) -> str:
    return ALIASES.get(name, name)


def argument_problems(aggregate: AggregateSpec) -> List[Tuple[ErrorCode, str, dict]]:
    """What is wrong with this aggregate's arguments, without a dataframe.

    Mirrors internal/aggregate (checkSpec): the same function takes the same
    arguments and fails with the same code. What needs the column's type
    (corr on a string, count_if on an integer) is Spark's own analysis, which
    the executor maps onto DATATYPE_MISMATCH.
    """
    name = canonical_aggregate(aggregate.function)
    arguments = aggregate.arguments
    problems: List[Tuple[ErrorCode, str, dict]] = []

    def need(code: ErrorCode, message: str) -> None:
        problems.append((code, message, {"aggregate": aggregate.function}))

    if aggregate.within_group:
        need(
            ErrorCode.WITHIN_GROUP_UNSUPPORTED,
            "{}(...) WITHIN GROUP (ORDER BY {}) is not supported: the group's input has no "
            "defined order here.".format(aggregate.function, ", ".join(aggregate.within_group)),
        )
    if aggregate.distinct and name in DISTINCT_REFUSED:
        need(ErrorCode.DISTINCT_UNSUPPORTED, "{} does not take DISTINCT.".format(aggregate.function))

    def is_column(argument: Any) -> bool:
        return str(argument.kind) == "column"

    if name in PERCENTILE:
        if not arguments:
            need(ErrorCode.WRONG_NUM_ARGS,
                 "{} needs a percentage argument in [0,1].".format(aggregate.function))
        elif len(arguments) > 2:
            need(ErrorCode.WRONG_NUM_ARGS,
                 "{} takes a percentage and an optional accuracy, got {}.".format(
                     aggregate.function, len(arguments)))
        for argument in arguments:
            if is_column(argument):
                need(ErrorCode.NON_FOLDABLE_INPUT,
                     "{} takes literal arguments.".format(aggregate.function))
                return problems
        if arguments:
            percentage = arguments[0].value
            if isinstance(percentage, bool) or not isinstance(percentage, (int, float)) \
                    or not 0 <= percentage <= 1:
                need(ErrorCode.DATATYPE_MISMATCH,
                     "{} percentage must be a number in [0,1].".format(aggregate.function))
        if len(arguments) > 1:
            accuracy = arguments[1].value
            if isinstance(accuracy, bool) or not isinstance(accuracy, (int, float)) or accuracy < 1:
                need(ErrorCode.DATATYPE_MISMATCH,
                     "{} accuracy must be a number of at least 1.".format(aggregate.function))
    elif name == "count":
        if any(not is_column(argument) for argument in arguments):
            need(ErrorCode.INVALID_ARGUMENT, "count takes only column names after its first column.")
    elif name in NULLS_FLAG:
        if len(arguments) > 1:
            need(ErrorCode.WRONG_NUM_ARGS,
                 "{} takes a column and an optional ignoreNulls.".format(aggregate.function))
        elif arguments and (is_column(arguments[0]) or not isinstance(arguments[0].value, bool)):
            need(ErrorCode.INVALID_ARGUMENT,
                 "The second argument of {} must be a boolean literal.".format(aggregate.function))
    elif name in BY_COLUMN or name in TWO_COLUMN:
        if len(arguments) != 1:
            need(ErrorCode.WRONG_NUM_ARGS,
                 "{} takes the value column and one {} column.".format(
                     aggregate.function, "ordering" if name in BY_COLUMN else "second"))
        elif not is_column(arguments[0]):
            need(ErrorCode.INVALID_ARGUMENT,
                 "The second argument of {} must name a column.".format(aggregate.function))
    elif name in DELIMITED:
        if len(arguments) > 1:
            need(ErrorCode.WRONG_NUM_ARGS,
                 "listagg takes a column and an optional delimiter.")
        elif arguments:
            if is_column(arguments[0]):
                need(ErrorCode.NON_FOLDABLE_INPUT, "The delimiter of listagg must be a literal.")
            elif not isinstance(arguments[0].value, str):
                need(ErrorCode.DATATYPE_MISMATCH, "The delimiter of listagg must be a string literal.")
    elif arguments:
        need(ErrorCode.WRONG_NUM_ARGS, "{} takes no arguments.".format(aggregate.function))
    return problems
