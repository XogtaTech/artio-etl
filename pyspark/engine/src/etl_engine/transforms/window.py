"""Window functions in a block's column transform (contract 1.6, `transform.window`).

Sixteen functions, the same set the Go engine answers: the ranking family, the
navigational three, ntile, and sum, avg, count, min, max over a window. They are
not in the scalar registry and are deliberately not looked up there: a scalar
function answers one row at a time, a window function answers about a row's
position among its peers, and the document says which it means by carrying (or
not carrying) an OVER clause.

Semantics are Spark's own, which is what the Go engine matches:

* nulls order as smaller than any value (first under ASC, last under DESC);
* an ordered window's default frame is RANGE BETWEEN UNBOUNDED PRECEDING AND
  CURRENT ROW, so tied rows share one running value; with no ORDER BY the
  aggregates answer over the whole partition;
* ordering is required for everything but the five aggregates.

`partitionBy` and `orderBy` name **source** columns: the window is computed over
the rows the block reads (after its filters), in the same SELECT that projects
them.
"""

from __future__ import annotations

from typing import Any, List, Tuple

from etl_engine import compat
from etl_engine.errors import ErrorCode, ResolutionError, ValidationError
from etl_engine.models import ArgumentKind, ColumnSpec, TransformSpec

RANKING = ("row_number", "rank", "dense_rank", "percent_rank", "cume_dist")
NAVIGATIONAL = ("lag", "lead", "nth_value", "first_value", "last_value")
AGGREGATES = ("sum", "avg", "count", "min", "max")
WINDOW_FUNCTIONS = RANKING + ("ntile",) + NAVIGATIONAL + AGGREGATES


def is_window_function(name: str) -> bool:
    return name in WINDOW_FUNCTIONS


def problems(column: ColumnSpec) -> List[Tuple[ErrorCode, str, dict]]:
    """What is wrong with this column's window declaration, without a dataframe."""
    transform = column.transform
    if transform is None:
        return []
    found: List[Tuple[ErrorCode, str, dict]] = []
    name = transform.function
    if transform.window is None:
        if is_window_function(name):
            found.append((
                ErrorCode.WINDOW_INVALID,
                "Window function {!r} needs a window clause: it answers from a row's position "
                "among its peers.".format(name),
                {"function": name},
            ))
        return found
    if not is_window_function(name):
        found.append((
            ErrorCode.WINDOW_INVALID,
            "{!r} is not a window function; a window clause belongs to one of {}.".format(
                name, ", ".join(WINDOW_FUNCTIONS)
            ),
            {"function": name},
        ))
        return found
    if not transform.window.order_by and name not in AGGREGATES:
        found.append((
            ErrorCode.WINDOW_INVALID,
            "{} requires an orderBy; every window function answers a question about "
            "position.".format(name),
            {"function": name},
        ))
    arguments = transform.arguments
    if name == "ntile":
        if len(arguments) != 1 or str(arguments[0].kind) != "literal" or not _positive_int(arguments[0].value):
            found.append((ErrorCode.WRONG_NUM_ARGS, "ntile needs a positive bucket count.", {"function": name}))
    elif name in {"lag", "lead"}:
        if len(arguments) > 2:
            found.append((ErrorCode.WRONG_NUM_ARGS, "{} takes an offset and a default.".format(name), {"function": name}))
        elif arguments and (str(arguments[0].kind) != "literal" or not _non_negative_int(arguments[0].value)):
            found.append((ErrorCode.INVALID_ARGUMENT, "{} needs a non-negative offset.".format(name), {"function": name}))
    elif name == "nth_value":
        if not arguments or len(arguments) > 2 or str(arguments[0].kind) != "literal" \
                or not _positive_int(arguments[0].value):
            found.append((ErrorCode.INVALID_ARGUMENT, "nth_value needs a positive position.", {"function": name}))
        elif len(arguments) == 2 and not _boolean_literal(arguments[1]):
            found.append((ErrorCode.INVALID_ARGUMENT, "nth_value's ignoreNulls must be true or false.", {"function": name}))
    elif name in {"first_value", "last_value"}:
        if len(arguments) > 1:
            found.append((ErrorCode.WRONG_NUM_ARGS, "{} takes an optional ignoreNulls.".format(name), {"function": name}))
        elif arguments and not _boolean_literal(arguments[0]):
            found.append((ErrorCode.INVALID_ARGUMENT, "{}'s ignoreNulls must be true or false.".format(name), {"function": name}))
    elif arguments:
        found.append((ErrorCode.WRONG_NUM_ARGS, "{} takes no arguments.".format(name), {"function": name}))
    return found


def _positive_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 1


def _non_negative_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _boolean_literal(argument: Any) -> bool:
    return str(argument.kind) == "literal" and isinstance(argument.value, bool)


def window_expression(owner: Any, transform: TransformSpec, path: str = "") -> Any:
    """The Column for one window function, with its OVER clause applied."""
    from pyspark.sql import Window  # noqa: PLC0415 - lazy, as the rest of the transforms are
    from pyspark.sql import functions as F  # noqa: N812

    column = ColumnSpec("", "", True, transform=transform)
    found = problems(column)
    if found:
        code, message, details = found[0]
        raise ResolutionError([ValidationError(code, path, message, details)])

    name = transform.function
    arguments = list(transform.arguments)
    if name in RANKING:
        call = compat.call_function(name)
    elif name == "ntile":
        call = compat.call_function(name, F.lit(arguments[0].value))
    elif name in {"lag", "lead"}:
        built: List[Any] = [owner]
        if arguments:
            built.append(F.lit(arguments[0].value))
        if len(arguments) > 1:
            built.append(
                F.col(str(arguments[1].value)) if arguments[1].kind is ArgumentKind.COLUMN
                else F.lit(arguments[1].value)
            )
        call = compat.call_function(name, *built)
    elif name == "nth_value":
        call = compat.call_function(name, owner, *[F.lit(item.value) for item in arguments])
    elif name in {"first_value", "last_value"}:
        call = compat.call_function(name, owner, *[F.lit(item.value) for item in arguments])
    else:
        call = compat.call_function(name, owner)

    spec = transform.window
    ordering = [F.col(item.column).desc() if item.desc else F.col(item.column).asc() for item in spec.order_by]
    window = Window.partitionBy(*[F.col(name) for name in spec.partition_by])
    if ordering:
        window = window.orderBy(*ordering)
    return call.over(window)


def referenced_columns(column: ColumnSpec) -> Tuple[str, ...]:
    """The source columns a window clause reads: partition and order keys."""
    transform = column.transform
    if transform is None or transform.window is None:
        return ()
    return tuple(transform.window.partition_by) + tuple(item.column for item in transform.window.order_by)


__all__ = ["WINDOW_FUNCTIONS", "is_window_function", "problems", "window_expression"]
