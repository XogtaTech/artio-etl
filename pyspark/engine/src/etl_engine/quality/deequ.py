"""Quality evaluation with Amazon Deequ.

Deequ is the established vocabulary for this — constraints, analyzers, and
row-level results that say which rows broke which constraint — so a team that
already speaks it should not have to learn a second dialect to use this engine.

Reaching it from Python means py4j, and Scala's default arguments are compiled
into `method$default$N()` accessors that Python cannot name directly, since `$`
is not a valid identifier character. Hence `_default()`. PyDeequ exists but
pins itself to Spark 3.x at import time and refuses to load on 4.x, so the JVM
API is called directly.

The jar is a deployment fact, not a code constant: it is published per Spark
line (`2.0.18-spark-4.1`), so the coordinate belongs in `ETL_ENGINE_PACKAGES`
where the installer writes it. When it is absent this evaluator says so instead
of silently producing an empty report.
"""

from __future__ import annotations

from typing import Any, List, Mapping, Optional, Tuple

from etl_engine import compat
from etl_engine.errors import (
    ErrorCode,
    RuntimeExecutionError,
    ValidationError,
    pointer,
)
from etl_engine.models import QualitySpec, RuleKind
from etl_engine.quality.report import QualityReport, RuleResult, verdict_for
from etl_engine.quality.rules import (
    ROW_FAILURES_COLUMN,
    ROW_VERDICT_COLUMN,
    describe,
    rule_column,
)

EVALUATOR = "deequ"

#: The class Deequ's presence is judged by.
PROBE_CLASS = "com.amazon.deequ.VerificationSuite"


def _default(target: Any, name: str) -> Any:
    """Call a Scala default-argument accessor, which Python cannot name."""
    return getattr(target, name)()


class DeequEvaluator:
    """Evaluates quality rules through Deequ's VerificationSuite."""

    def __init__(self, spark: Any, parameters: Optional[Mapping[str, Any]] = None) -> None:
        self._spark = spark
        self._parameters = dict(parameters or {})

    # -- availability ---------------------------------------------------------

    def _jvm(self) -> Any:
        jvm = self._spark._jvm
        try:
            # The context classloader is the one that sees jars added through
            # spark.jars.packages; Class.forName uses the caller's and would
            # report Deequ missing when it is loaded.
            jvm.Thread.currentThread().getContextClassLoader().loadClass(PROBE_CLASS)
        except Exception as failure:  # noqa: BLE001 - reported as a typed error
            raise RuntimeExecutionError([
                ValidationError(
                    ErrorCode.UNSUPPORTED_TARGET_COMBINATION,
                    pointer("pipeline", "quality"),
                    "Deequ is not on the classpath; add com.amazon.deequ:deequ:"
                    "<version>-spark-<line> to ETL_ENGINE_PACKAGES, or use the "
                    "native evaluator.",
                    {"class": PROBE_CLASS},
                )
            ]) from failure
        return jvm

    # -- evaluation -----------------------------------------------------------

    def evaluate(
        self, frame: Any, quality: QualitySpec, dataframe: str = "", path: str = ""
    ) -> Tuple[QualityReport, Any]:
        from pyspark.sql import DataFrame
        from pyspark.sql import functions as F  # noqa: N812

        jvm = self._jvm()

        # One Check per rule, named after it. Deequ collapses every constraint
        # within a Check into a single row-level column named after the check,
        # so a Check holding several rules can say a row failed but not which
        # rule it broke — and a dead-letter row that cannot name its reason is
        # most of the value gone.
        names: List[Tuple[str, str, float]] = []
        verification = jvm.com.amazon.deequ.VerificationSuite().onData(frame._jdf)

        for rule in quality.columns:
            verification = verification.addCheck(
                self._add_column_rule(self._check(jvm, rule.name), rule, jvm)
            )
            names.append((rule.name, describe(rule), rule.tolerance))
        for rule in quality.rows:
            verification = verification.addCheck(
                self._add_row_rule(self._check(jvm, rule.name), rule, jvm, path)
            )
            names.append((rule.name, describe(rule), rule.tolerance))

        if not names:
            return QualityReport(dataframe, EVALUATOR), frame

        outcome = verification.run()

        # Row-level results are the reason to use Deequ rather than only its
        # metrics: they are what a dead-letter table is built from.
        result_class = jvm.com.amazon.deequ.VerificationResult
        annotated = DataFrame(
            result_class.rowLevelResultsAsDataFrame(
                self._spark._jsparkSession, outcome, frame._jdf
            ),
            self._spark,
        )
        annotated, columns = self._normalise(annotated, frame, names)

        totals = annotated.agg(
            F.count(F.lit(1)).alias("_total"),
            *[
                F.sum(F.when(F.col(column), 0).otherwise(1)).alias("failed_{}".format(index))
                for index, column in enumerate(columns)
            ],
        ).collect()[0]
        total = int(totals["_total"])

        results = tuple(
            RuleResult(
                name=name,
                description=description,
                verdict=verdict_for(int(totals["failed_{}".format(index)] or 0), total, tolerance),
                failed_rows=int(totals["failed_{}".format(index)] or 0),
                total_rows=total,
                tolerance=tolerance,
            )
            for index, (name, description, tolerance) in enumerate(names)
        )

        return (
            QualityReport(
                dataframe=dataframe,
                evaluator=EVALUATOR,
                results=results,
                action=str(quality.on_failure),
                dead_letter_table="{}.{}".format(
                    quality.dead_letter.catalog, quality.dead_letter.table
                ),
            ),
            annotated,
        )

    def _check(self, jvm: Any, name: str) -> Any:
        """A Check named after one rule, so its verdict column is too."""
        checks = jvm.com.amazon.deequ.checks
        return checks.Check(
            checks.CheckLevel.Error(), name, _default(checks.Check, "apply$default$3")
        )

    # -- rule translation -----------------------------------------------------

    def _add_column_rule(self, check: Any, rule: Any, jvm: Any) -> Any:
        """Map a rule onto the Deequ constraint that means the same thing."""
        kind = rule.kind
        if kind is RuleKind.NOT_NULL:
            return check.isComplete(
                rule.column,
                _default(check, "isComplete$default$2"),
                _default(check, "isComplete$default$3"),
            )
        if kind is RuleKind.UNIQUE:
            return check.isUnique(
                rule.column,
                _default(check, "isUnique$default$2"),
                _default(check, "isUnique$default$3"),
            )
        if kind is RuleKind.IN_SET:
            return check.isContainedIn(
                rule.column, self._string_array([str(value) for value in rule.values])
            )

        # Everything else is a predicate. `satisfies` is Deequ's own escape
        # hatch for that, and it keeps row-level results, which hasMin/hasMax
        # (dataset-level analyzers) would not.
        return self._satisfies(check, self._predicate_sql(rule), rule.name, jvm)

    def _add_row_rule(self, check: Any, rule: Any, jvm: Any, path: str) -> Any:
        from etl_engine.parameters import render_sql

        rendered = render_sql(rule.expression, self._parameters, path)
        return self._satisfies(check, rendered, rule.name, jvm)

    def _satisfies(self, check: Any, expression: str, name: str, jvm: Any) -> Any:
        # (predicate, description, assertion, hint, columns, analyzerOptions):
        # the arity is taken from the jar rather than assumed, because py4j
        # resolves overloads by exact parameter count and type.
        return check.satisfies(
            expression,
            name,
            _default(check, "satisfies$default$3"),
            _default(check, "satisfies$default$4"),
            _default(check, "satisfies$default$5"),
            _default(check, "satisfies$default$6"),
        )

    def _predicate_sql(self, rule: Any) -> str:
        """SQL for the rules Deequ has no direct constraint for.

        The column name is an identifier the schema already constrains, and the
        values are numbers or a pattern the author wrote — the same trust
        boundary as a join filter.
        """
        column = "`{}`".format(rule.column)
        if rule.kind is RuleKind.MATCHES:
            return "{} IS NULL OR {} RLIKE '{}'".format(
                column, column, str(rule.pattern).replace("'", "''")
            )
        if rule.kind is RuleKind.MAX_LENGTH:
            return "{} IS NULL OR length({}) <= {}".format(column, column, int(rule.length))

        bounds = []
        if rule.minimum is not None:
            bounds.append("{} >= {}".format(column, rule.minimum))
        if rule.maximum is not None:
            bounds.append("{} <= {}".format(column, rule.maximum))
        return "{} IS NULL OR ({})".format(column, " AND ".join(bounds) or "true")

    # -- result shaping -------------------------------------------------------

    def _normalise(self, annotated: Any, frame: Any, names: List[Tuple[str, str, float]]) -> Tuple[Any, List[str]]:
        """Rename Deequ's verdict columns to the engine's, matching by name.

        Deequ names each check's row-level column after the check, which is why
        each rule gets its own. Matching positionally would attribute a failure
        to whichever rule happened to be evaluated in that slot — silently, and
        wrongly, in exactly the rows an operator is investigating.
        """
        from pyspark.sql import functions as F  # noqa: N812

        produced = [column for column in annotated.columns if column not in set(frame.columns)]
        columns = []
        for name, _, _ in names:
            target = rule_column(name)
            if name in produced:
                annotated = annotated.withColumnRenamed(name, target)
            else:
                # A constraint Deequ evaluated only at dataset level leaves no
                # row-level column; the rule's verdict still comes from its
                # metrics, and no row is blamed for it.
                annotated = annotated.withColumn(target, F.lit(True))
            columns.append(target)

        verdict = F.coalesce(F.col(columns[0]), F.lit(False))
        for column in columns[1:]:
            verdict = verdict & F.coalesce(F.col(column), F.lit(False))

        annotated = annotated.withColumn(ROW_VERDICT_COLUMN, verdict).withColumn(
            ROW_FAILURES_COLUMN,
            compat.array_compact(F.array(*[
                F.when(~F.coalesce(F.col(column), F.lit(False)), F.lit(name))
                for column, (name, _, _) in zip(columns, names)
            ])),
        )
        return annotated, columns

    def _string_array(self, values: List[str]) -> Any:
        """A java.lang.String[], which py4j builds through the gateway."""
        array = self._spark._sc._gateway.new_array(self._spark._jvm.java.lang.String, len(values))
        for index, value in enumerate(values):
            array[index] = value
        return array
