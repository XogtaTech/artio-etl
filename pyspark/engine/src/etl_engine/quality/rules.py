"""The rule vocabulary: what each rule means, and how a row satisfies it.

Predicates are built with the `Column` API, never by assembling SQL text, for
the same reason transforms are (ADR 0002): a value that reaches an expression as
a string is a value that can close a quote. Row rules are the one exception, and
follow the join-filter precedent exactly — SQL, with `${parameter}` rendered as
an escaped literal by the parameter renderer rather than pasted in.

`unique` is the odd one out: it is not a property of a row but of a row's
relationship to the rest of the dataframe, so it is evaluated with a window
rather than a predicate. Every other rule is per-row and cheap.
"""

from __future__ import annotations

from typing import Any, Mapping, Optional

from etl_engine.models import ColumnRule, RowRule, RuleKind

#: Column holding the overall per-row verdict.
ROW_VERDICT_COLUMN = "_dq_passed"

#: Column listing the rules a row broke, so a dead-letter row explains itself.
ROW_FAILURES_COLUMN = "_dq_failures"

#: Prefix for the per-rule verdict columns; dropped before anything is written.
RULE_COLUMN_PREFIX = "_dq_rule_"


def rule_column(name: str) -> str:
    return "{}{}".format(RULE_COLUMN_PREFIX, name)


def describe(rule: Any) -> str:
    """A human-readable statement of what the rule requires."""
    if isinstance(rule, RowRule):
        return "{} satisfies {}".format(rule.name, rule.expression)

    kind = rule.kind
    if kind is RuleKind.NOT_NULL:
        return "{} is never null".format(rule.column)
    if kind is RuleKind.UNIQUE:
        return "{} is unique".format(rule.column)
    if kind is RuleKind.IN_SET:
        return "{} is one of {}".format(rule.column, ", ".join(map(str, rule.values)))
    if kind is RuleKind.MATCHES:
        return "{} matches {}".format(rule.column, rule.pattern)
    if kind is RuleKind.MAX_LENGTH:
        return "{} is at most {} characters".format(rule.column, rule.length)

    bounds = []
    if rule.minimum is not None:
        bounds.append("at least {}".format(rule.minimum))
    if rule.maximum is not None:
        bounds.append("at most {}".format(rule.maximum))
    return "{} is {}".format(rule.column, " and ".join(bounds))


def column_predicate(rule: ColumnRule, frame: Any) -> Any:
    """A Column that is true for a row satisfying `rule`.

    A null fails every rule except `notNull` itself only where the rule is about
    the value: `notNull` is the rule that owns nullability, and stacking an
    implicit null check into every other rule would report one problem twice.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F  # noqa: N812

    column = F.col(rule.column)
    kind = rule.kind

    if kind is RuleKind.NOT_NULL:
        return column.isNotNull()

    if kind is RuleKind.UNIQUE:
        # Not a property of a row on its own: a row is unique with respect to
        # the rest of the dataframe, so this needs a window.
        return F.count("*").over(Window.partitionBy(column)) == 1

    if kind is RuleKind.IN_SET:
        satisfied = column.isin(list(rule.values))
    elif kind is RuleKind.MATCHES:
        satisfied = column.rlike(rule.pattern)
    elif kind is RuleKind.MAX_LENGTH:
        satisfied = F.length(column) <= F.lit(rule.length)
    else:
        satisfied = F.lit(True)
        if rule.minimum is not None:
            satisfied = satisfied & (column >= F.lit(rule.minimum))
        if rule.maximum is not None:
            satisfied = satisfied & (column <= F.lit(rule.maximum))

    # A null has no value to judge, so it passes here and fails `notNull` if the
    # author asked for that. Reporting it under both would double-count one row.
    return column.isNull() | satisfied


def row_predicate(rule: RowRule, parameters: Optional[Mapping[str, Any]] = None, path: str = "") -> Any:
    """A Column for a row rule's SQL predicate, with parameters escaped."""
    from pyspark.sql import functions as F  # noqa: N812

    from etl_engine.parameters import render_sql

    rendered = render_sql(rule.expression, dict(parameters or {}), path)
    return F.expr(rendered)


def referenced_columns(quality: Any) -> tuple:
    """Columns the rules name, for validation against what a dataframe produces."""
    return tuple(rule.column for rule in quality.columns)
