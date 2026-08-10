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

from typing import Any, List, Mapping, Sequence, Tuple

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


def aggregate_expression(
    aggregate: AggregateSpec,
    aggregates: Mapping[str, Mapping[str, Any]],
    path: str = "",
) -> Any:
    """The Column expression for one aggregate, aliased to its output name."""
    F = _column_module()
    resolve_aggregate(aggregate.function, aggregates, path + pointer("fn"))
    # The owning column is the implicit and only argument, so no tagged argument
    # is assembled here and no literal can reach the expression as text.
    return F.call_function(aggregate.function, F.col(aggregate.column)).alias(
        aggregate.output_name
    )


def referenced_columns(join: JoinSpec) -> Tuple[str, ...]:
    """Every pre-grouping column this node's grouping reads: keys and owners."""
    names: List[str] = list(join.group_by)
    names.extend(aggregate.column for aggregate in join.aggregates)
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
    expressions = [
        aggregate_expression(aggregate, aggregates, path + pointer("aggregates", position))
        for position, aggregate in enumerate(join.aggregates)
    ]
    return frame.groupBy(*[frame[key] for key in join.group_by]).agg(*expressions)
