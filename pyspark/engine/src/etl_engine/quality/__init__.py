"""Data quality: rules, verdicts, and where rejected rows go.

Two levels, as the contract describes them:

* **column rules** constrain one column's values — not null, unique, in a set,
  within bounds, matching an expression;
* **row rules** are predicates over the whole row, written as SQL and rendered
  the way join filters are, so a `${parameter}` becomes an escaped literal and
  never pasted text.

Both produce the same thing: a per-row verdict. That is what makes a dead-letter
table possible, and a dead-letter table is what makes the whole feature honest —
a rule that rejects rows without saying where they went converts a data problem
into an invisible one. The schema requires the destination for exactly that
reason (ADR 0005).

Two evaluators implement one port. `deequ` uses Amazon Deequ, which is the
industry vocabulary for this and brings its own row-level results; `native`
computes the same verdicts with Spark aggregations and needs no jar. The choice
is explicit, never inferred, for the same reason the merge strategy is: they do
not fail the same way, and a silent substitution hides which one ran.
"""

from typing import Any, Optional

from etl_engine.quality.report import (
    QualityReport,
    RuleResult,
    VERDICT_FAILED,
    VERDICT_PASSED,
)
from etl_engine.quality.rules import (
    ROW_VERDICT_COLUMN,
    describe,
    rule_column,
)

DEEQU = "deequ"
NATIVE = "native"
EVALUATORS = (NATIVE, DEEQU)


def require_evaluator(name: str) -> str:
    if name not in EVALUATORS:
        raise ValueError(
            "unknown quality evaluator {!r}; expected one of {}".format(name, ", ".join(EVALUATORS))
        )
    return name


def build_evaluator(spark: Any, name: str = NATIVE, parameters: Optional[dict] = None):
    """Build the evaluator by name.

    Deequ is imported lazily: a deployment that never asks for it should not
    need its jar on the classpath to start.
    """
    require_evaluator(name)
    if name == DEEQU:
        from etl_engine.quality.deequ import DeequEvaluator

        return DeequEvaluator(spark, parameters)

    from etl_engine.quality.native import NativeEvaluator

    return NativeEvaluator(spark, parameters)


__all__ = [
    "DEEQU",
    "EVALUATORS",
    "NATIVE",
    "QualityReport",
    "ROW_VERDICT_COLUMN",
    "RuleResult",
    "VERDICT_FAILED",
    "VERDICT_PASSED",
    "build_evaluator",
    "describe",
    "require_evaluator",
    "rule_column",
]
