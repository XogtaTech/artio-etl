"""Quality evaluation with plain Spark.

Every rule becomes a boolean column, the columns are counted in one pass, and
the row-level verdict falls out of the same computation. No jar, no Scala
bridge, and it runs wherever the engine runs — which matters because a data
quality gate that cannot be installed is a data quality gate nobody uses.

The Deequ evaluator produces the same report from the same rules. What differs
is the machinery, not the meaning.
"""

from __future__ import annotations

from typing import Any, Dict, List, Mapping, Optional, Tuple

from etl_engine import compat
from etl_engine.models import QualitySpec
from etl_engine.quality.report import QualityReport, RuleResult, verdict_for
from etl_engine.quality.rules import (
    ROW_FAILURES_COLUMN,
    ROW_VERDICT_COLUMN,
    column_predicate,
    describe,
    row_predicate,
    rule_column,
)

EVALUATOR = "native"


class NativeEvaluator:
    """Evaluates quality rules with Spark aggregations."""

    def __init__(self, spark: Any, parameters: Optional[Mapping[str, Any]] = None) -> None:
        self._spark = spark
        self._parameters = dict(parameters or {})

    def evaluate(
        self, frame: Any, quality: QualitySpec, dataframe: str = "", path: str = ""
    ) -> Tuple[QualityReport, Any]:
        """Return the report and the frame annotated with per-row verdicts.

        The annotated frame is what makes quarantine possible: the caller splits
        it on `_dq_passed` rather than evaluating the rules a second time, which
        would be both slower and a chance for the two answers to disagree.
        """
        from pyspark.sql import functions as F  # noqa: N812

        annotated = frame
        names: List[Tuple[str, str, float]] = []

        for rule in quality.columns:
            annotated = annotated.withColumn(
                rule_column(rule.name), column_predicate(rule, frame)
            )
            names.append((rule.name, describe(rule), rule.tolerance))

        for rule in quality.rows:
            annotated = annotated.withColumn(
                rule_column(rule.name), row_predicate(rule, self._parameters, path)
            )
            names.append((rule.name, describe(rule), rule.tolerance))

        if not names:
            return QualityReport(dataframe, EVALUATOR), frame

        # A rule column can be null when its predicate touches a null; treat
        # that as a failure rather than as "unknown", so nothing slips through
        # three-valued logic unexamined.
        verdicts = [F.coalesce(F.col(rule_column(name)), F.lit(False)) for name, _, _ in names]
        passed = verdicts[0]
        for verdict in verdicts[1:]:
            passed = passed & verdict

        annotated = annotated.withColumn(ROW_VERDICT_COLUMN, passed).withColumn(
            ROW_FAILURES_COLUMN,
            compat.array_compact(F.array(*[
                F.when(~F.coalesce(F.col(rule_column(name)), F.lit(False)), F.lit(name))
                for name, _, _ in names
            ])),
        )

        # One pass for every count: the totals and each rule's failures.
        aggregates = [F.count(F.lit(1)).alias("_total")] + [
            F.sum(F.when(F.coalesce(F.col(rule_column(name)), F.lit(False)), 0).otherwise(1)).alias(
                "failed_{}".format(index)
            )
            for index, (name, _, _) in enumerate(names)
        ]
        counts = annotated.agg(*aggregates).collect()[0]
        total = int(counts["_total"])

        results = tuple(
            RuleResult(
                name=name,
                description=description,
                verdict=verdict_for(int(counts["failed_{}".format(index)] or 0), total, tolerance),
                failed_rows=int(counts["failed_{}".format(index)] or 0),
                total_rows=total,
                tolerance=tolerance,
            )
            for index, (name, description, tolerance) in enumerate(names)
        )

        report = QualityReport(
            dataframe=dataframe,
            evaluator=EVALUATOR,
            results=results,
            action=str(quality.on_failure),
            dead_letter_table="{}.{}".format(
                quality.dead_letter.catalog, quality.dead_letter.table
            ),
        )
        return report, annotated
