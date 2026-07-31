"""Projection and registered transforms (blueprint row 18, §3.3 and §8).

A block declares columns; this module turns that declaration into the select
that produces the block's output dataframe:

* kept columns only, in declared order;
* the output name is `alias ?? name`;
* a transform applies to its **owning column**, which is the implicit first
  argument to the Spark function, with declared `args` following it.

Dispatch is `F.call_function` with `Column` arguments only. No executable
expression string is ever assembled from pipeline values, so a literal cannot
close a quote and become SQL. The registry is the allowlist: a function that is
absent, disabled, or reached with the wrong argument kind fails here even though
the semantic stage checked it earlier, because the executor must not depend on
having been validated first.

This is the first module that imports PySpark, and it imports it lazily so that
`import etl_engine.transforms.apply` stays cheap for callers that only need the
pure helpers.
"""

from __future__ import annotations

from typing import Any, List, Mapping, Optional, Sequence, Tuple

from etl_engine.errors import (
    ErrorCode,
    RegistryValidationError,
    ResolutionError,
    ValidationError,
    pointer,
)
from etl_engine.models import ArgumentKind, BlockSpec, ColumnSpec, TransformSpec

#: Argument kinds a registry entry may declare for a position.
LITERAL_OR_COLUMN = "literal-or-column"


def index_registry(registry: Mapping[str, Any]) -> Mapping[str, Mapping[str, Any]]:
    """Name -> function entry, for the lookups below."""
    return {function["name"]: function for function in registry.get("functions", ())}


def resolve_function(
    name: str, functions: Mapping[str, Mapping[str, Any]], path: str
) -> Mapping[str, Any]:
    """Return the registry entry for `name`, or raise a typed registry error."""
    function = functions.get(name)
    if function is None:
        raise RegistryValidationError([
            ValidationError(
                ErrorCode.UNKNOWN_TRANSFORM,
                path,
                "Transform {!r} is not in the registry.".format(name),
                {"function": name},
            )
        ])
    if not function.get("enabled", True):
        raise RegistryValidationError([
            ValidationError(
                ErrorCode.TRANSFORM_DISABLED,
                path,
                "Transform {!r} is disabled: {}.".format(
                    name, function.get("disabledReason", "unsafe")
                ),
                {"function": name, "reason": function.get("disabledReason")},
            )
        ])
    return function


def _column_module():
    from pyspark.sql import functions as F  # noqa: N812 - Spark's own convention

    return F


def build_argument(
    argument, position: int, function: Mapping[str, Any], path: str
) -> Any:
    """Turn one tagged argument into a Column.

    A literal becomes `F.lit`; a column reference becomes `F.col`. Nothing in
    between: a raw SQL fragment has no representation here, which is the point.
    """
    F = _column_module()
    declared = _declared_argument(function, position)
    if declared is not None:
        kind = declared.get("kind", LITERAL_OR_COLUMN)
        if kind != LITERAL_OR_COLUMN and str(argument.kind) != kind:
            raise RegistryValidationError([
                ValidationError(
                    ErrorCode.TRANSFORM_ARGUMENT_KIND,
                    path + pointer("args", position),
                    "Argument {} of {!r} must be a {}, not a {}.".format(
                        position + 1, function["name"], kind, argument.kind
                    ),
                    {"function": function["name"], "expected": kind, "actual": str(argument.kind)},
                )
            ])
    if argument.kind is ArgumentKind.COLUMN:
        return F.col(str(argument.value))
    return F.lit(argument.value)


def _declared_argument(function: Mapping[str, Any], position: int) -> Optional[Mapping[str, Any]]:
    """The registry entry for one argument position, honouring variadic tails.

    The custom tier carries a signature rather than argument metadata, so there
    is nothing to check for those and `None` is the correct answer.
    """
    declared: Sequence[Mapping[str, Any]] = function.get("arguments") or ()
    if not declared:
        return None
    if position < len(declared):
        return declared[position]
    last = declared[-1]
    return last if last.get("variadic") else None


def transform_expression(
    column: ColumnSpec,
    functions: Mapping[str, Mapping[str, Any]],
    path: str = "",
) -> Any:
    """The Column expression for one declared column, transform included."""
    F = _column_module()
    expression = F.col(column.name)
    if column.transform is not None:
        expression = apply_transform(expression, column.transform, functions, path + pointer("transform"))
    return expression.alias(column.output_name)


def apply_transform(
    expression: Any,
    transform: TransformSpec,
    functions: Mapping[str, Mapping[str, Any]],
    path: str = "",
) -> Any:
    """Apply one registered function to its owning column expression."""
    F = _column_module()
    function = resolve_function(transform.function, functions, path + pointer("fn"))
    arguments = [
        build_argument(argument, position, function, path)
        for position, argument in enumerate(transform.arguments)
    ]
    # The owning column is the implicit first argument (blueprint §3.3).
    return F.call_function(transform.function, expression, *arguments)


def projection(
    block: BlockSpec,
    functions: Mapping[str, Mapping[str, Any]],
    index: int = 0,
) -> Tuple[Any, ...]:
    """The select list for a block: kept columns, transformed and aliased."""
    expressions: List[Any] = []
    errors = []
    seen = set()
    for position, column in enumerate(block.columns):
        if not column.keep:
            continue
        path = pointer("pipeline", "blocks", index, "columns", position)
        if column.output_name in seen:
            # Spark would accept two columns with one name and make every later
            # reference ambiguous, so this fails here instead.
            errors.append(ValidationError(
                ErrorCode.DUPLICATE_OUTPUT_COLUMN,
                path,
                "Block {!r} produces column {!r} more than once.".format(
                    block.name, column.output_name
                ),
                {"column": column.output_name, "dataframe": block.name},
            ))
        seen.add(column.output_name)
        expressions.append(transform_expression(column, functions, path))
    if errors:
        raise ResolutionError(errors)
    return tuple(expressions)


def referenced_columns(block: BlockSpec) -> Tuple[str, ...]:
    """Every input column a block reads: owning columns plus column arguments."""
    names: List[str] = []
    for column in block.columns:
        names.append(column.name)
        if column.transform is None:
            continue
        for argument in column.transform.arguments:
            if argument.kind is ArgumentKind.COLUMN:
                names.append(str(argument.value))
    seen = set()
    return tuple(name for name in names if not (name in seen or seen.add(name)))


def verify_referenced_columns(
    block: BlockSpec, available: Sequence[str], index: int = 0
) -> None:
    """A column-kind argument must name a column the source actually produced.

    `sources.base.verify_discovered_schema` covers declared columns; this covers
    the ones only a transform mentions, which would otherwise fail as an opaque
    Spark analysis error.
    """
    present = set(available)
    errors = []
    for position, column in enumerate(block.columns):
        if column.transform is None:
            continue
        for argument_index, argument in enumerate(column.transform.arguments):
            if argument.kind is not ArgumentKind.COLUMN:
                continue
            name = str(argument.value)
            if name not in present:
                errors.append(ValidationError(
                    ErrorCode.COLUMN_NOT_FOUND,
                    pointer(
                        "pipeline", "blocks", index, "columns", position,
                        "transform", "args", argument_index,
                    ),
                    "Transform on {!r} references unknown column {!r}.".format(column.name, name),
                    {"column": name, "dataframe": block.name},
                ))
    if errors:
        raise ResolutionError(errors)


def apply_block(
    frame: Any,
    block: BlockSpec,
    registry: Mapping[str, Any],
    index: int = 0,
) -> Any:
    """Project and transform one source dataframe.

    A block with no declared columns is passed through unchanged: its schema is
    discovered at read time, and inventing a projection would drop columns the
    author never asked to drop.
    """
    if not block.columns:
        return frame
    functions = index_registry(registry)
    verify_referenced_columns(block, frame.columns, index)
    return frame.select(*projection(block, functions, index))
