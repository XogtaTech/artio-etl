"""Evaluating `when` guards (ADR 0006).

One module owns the comparison so the planner and the executor cannot disagree
about what a guard means. That matters more than it looks: a parameter guard is
normally resolved by the planner and only falls to the executor when a plan was
built without values, and a pipeline that took different branches depending on
*which* component answered the question would be the worst kind of bug — silent,
data-dependent, and invisible in the plan.

No Spark here, and no session: `row_count` arrives as an integer the caller
already obtained. That keeps the planner pure and makes every case below
testable without a JVM.

Comparison rules worth stating:

* **Types are checked before values.** Comparing a `bigint` parameter with the
  string `"12"` is not a type error — the literal is coerced exactly as a
  supplied value would have been, by the same parser, so a guard cannot match a
  value the run could never have been given.
* **Ordering is refused on booleans.** `true > false` has an answer in Python
  and no meaning in a pipeline; an author who wrote it meant `equals`.
* **Nothing is compared across types.** A `date` parameter against `"abc"` is a
  semantic error at validation time, not a false comparison at run time.
"""

from __future__ import annotations

from typing import Any, Mapping, Optional, Sequence, Tuple

from etl_engine.models import GuardKind, GuardOperator, GuardSpec
from etl_engine.parameters import TypedValue, coerce_to_type

#: Operators taking a list on the right.
MEMBERSHIP = frozenset({GuardOperator.IN, GuardOperator.NOT_IN})

#: Operators needing an ordering, which not every declared type has.
ORDERED = frozenset({
    GuardOperator.GREATER_THAN,
    GuardOperator.GREATER_OR_EQUAL,
    GuardOperator.LESS_THAN,
    GuardOperator.LESS_OR_EQUAL,
})

#: Declared types with no meaningful order. Comparing them by `<` would answer
#: a question the author did not ask.
UNORDERED_TYPES = frozenset({"boolean"})


class GuardEvaluationError(Exception):
    """The guard cannot be answered — a defect in the guard, not a false result.

    Kept distinct from returning `False` because "this comparison is nonsense"
    and "this comparison is false" must not lead to the same outcome: the second
    skips a branch, the first has to stop the run.
    """


def compare(left: Any, operator: GuardOperator, right: Any) -> bool:
    """Apply one operator to two already-coerced operands."""
    if operator is GuardOperator.EQUALS:
        return left == right
    if operator is GuardOperator.NOT_EQUALS:
        return left != right
    if operator is GuardOperator.IN:
        return any(left == item for item in right)
    if operator is GuardOperator.NOT_IN:
        return all(left != item for item in right)
    try:
        if operator is GuardOperator.GREATER_THAN:
            return left > right
        if operator is GuardOperator.GREATER_OR_EQUAL:
            return left >= right
        if operator is GuardOperator.LESS_THAN:
            return left < right
        if operator is GuardOperator.LESS_OR_EQUAL:
            return left <= right
    except TypeError as failure:  # pragma: no cover - coercion rules out mixed types
        raise GuardEvaluationError(str(failure)) from failure
    raise GuardEvaluationError("Unsupported guard operator {!r}.".format(operator))


def coerce_operand(
    guard: GuardSpec, declared_type: str, name: str
) -> Tuple[Any, Optional[str]]:
    """Coerce a guard's literal to the declared type.

    Returns `(operand, None)` or `(None, message)`. A message rather than an
    exception because the semantic validator accumulates failures and wants them
    all, with pointers.
    """
    if guard.operator in ORDERED and declared_type in UNORDERED_TYPES:
        return None, (
            "Operator {!r} needs an ordering, and {!r} has none — use "
            "'equals' or 'notEquals'.".format(str(guard.operator), declared_type)
        )

    literals: Sequence[Any] = (
        tuple(guard.value) if guard.operator in MEMBERSHIP else (guard.value,)
    )
    coerced = []
    for literal in literals:
        try:
            coerced.append(coerce_to_type(declared_type, literal, name))
        except ValueError as failure:
            return None, str(failure)

    if guard.operator in MEMBERSHIP:
        return tuple(coerced), None
    return coerced[0], None


def evaluate(
    guard: GuardSpec,
    parameters: Mapping[str, TypedValue],
    declared_types: Mapping[str, str],
    row_count: Optional[int] = None,
) -> bool:
    """Answer a guard, raising `GuardEvaluationError` when it cannot be answered.

    `row_count` is required for a `rowCount` guard and ignored otherwise. The
    caller obtains it — this module never touches a dataframe.
    """
    if guard.kind is GuardKind.ROW_COUNT:
        if row_count is None:
            raise GuardEvaluationError(
                "Guard on {} needs a row count, and none was supplied.".format(guard.dataframe)
            )
        return compare(row_count, guard.operator, guard.value)

    name = guard.parameter or ""
    if name not in parameters:
        raise GuardEvaluationError(
            "Guard references parameter {!r}, which has no value.".format(name)
        )
    declared_type = declared_types.get(name, parameters[name].declared_type)
    operand, message = coerce_operand(guard, declared_type, name)
    if message is not None:
        raise GuardEvaluationError(message)
    return compare(parameters[name].value, guard.operator, operand)


def resolvable_at_plan_time(guard: Optional[GuardSpec]) -> bool:
    """Whether the planner can settle this guard before Spark starts."""
    return guard is not None and guard.kind is GuardKind.PARAMETER


def skip_reason(guard: GuardSpec) -> str:
    """Why a node was skipped, in the words of the guard that skipped it."""
    return "guard not met: {}".format(guard.describe())


def dependency_reason(name: str) -> str:
    """Why a node was skipped when the reason is upstream."""
    return "input {!r} was skipped".format(name)
