"""Applying a quality verdict: what gets written, what gets rejected, what stops.

The dead-letter write happens **before** the policy decides, under every action
including `fail`. A run that stops because a rule failed is exactly the run
whose rejected rows someone needs to look at; discarding them because the run
failed would leave an operator with a code and no evidence.

Rejected rows carry why they were rejected — the rules they broke, the run, and
the dataframe — because a dead-letter table nobody can interpret is a landfill.
"""

from __future__ import annotations

from typing import Any, Dict, Optional, Tuple

from etl_engine.errors import (
    ErrorCode,
    ResolutionError,
    ValidationError,
    pointer,
)
from etl_engine.models import FailureAction, QualitySpec, TargetFormat, TargetSpec
from etl_engine.quality.report import QualityReport
from etl_engine.quality.rules import ROW_FAILURES_COLUMN, ROW_VERDICT_COLUMN, rule_column

#: Columns the dead-letter table adds to the rejected row.
REJECTED_AT = "_dq_rejected_at"
REJECTED_BY = "_dq_run_id"
REJECTED_FROM = "_dq_dataframe"


def internal_columns(quality: QualitySpec) -> Tuple[str, ...]:
    """Columns the evaluation added, which no target should ever receive."""
    return tuple(
        [rule_column(name) for name in quality.rule_names]
        + [ROW_VERDICT_COLUMN, ROW_FAILURES_COLUMN]
    )


def strip(frame: Any, quality: QualitySpec) -> Any:
    """Remove the verdict columns, leaving the dataframe the pipeline declared."""
    return frame.drop(*internal_columns(quality))


def split(frame: Any, quality: QualitySpec) -> Tuple[Any, Any]:
    """(passing rows, rejected rows), both still carrying their verdicts."""
    from pyspark.sql import functions as F  # noqa: N812

    verdict = F.coalesce(F.col(ROW_VERDICT_COLUMN), F.lit(False))
    return frame.filter(verdict), frame.filter(~verdict)


def dead_letter_target(quality: QualitySpec, block: str) -> TargetSpec:
    """The dead-letter destination, as an ordinary target.

    Reusing `TargetSpec` means the dead-letter table is written by the same
    writer, with the same identifier validation and the same failure handling,
    rather than by a second write path with its own bugs.
    """
    return TargetSpec(
        block=block,
        format=TargetFormat(quality.dead_letter.format),
        catalog=quality.dead_letter.catalog,
        table=quality.dead_letter.table,
        load=_append_load(),
    )


def _append_load():
    from etl_engine.models import LoadMode, LoadSpec

    # Always append: a dead-letter table is a log, and overwriting it would
    # erase the evidence from the previous failure.
    return LoadSpec(mode=LoadMode.APPEND)


def annotate_rejected(
    frame: Any, dataframe: str, run_id: Optional[str] = None, clock: Optional[Any] = None
) -> Any:
    """Add the context that makes a rejected row diagnosable."""
    from pyspark.sql import functions as F  # noqa: N812

    stamped = frame.withColumn(REJECTED_FROM, F.lit(dataframe))
    stamped = stamped.withColumn(REJECTED_BY, F.lit(run_id) if run_id else F.lit(None).cast("string"))
    return stamped.withColumn(
        REJECTED_AT, F.lit(clock) if clock is not None else F.current_timestamp()
    )


def apply_policy(
    report: QualityReport,
    dataframe: str,
    index: int = 0,
) -> None:
    """Raise when the verdict says the run must not continue.

    `fail` stops the run; `warn` and `quarantine` do not. The rejected rows have
    already been written by the caller in every case, so this decides only
    whether the pipeline proceeds.
    """
    if report.passed or report.action != str(FailureAction.FAIL):
        return

    failures = report.failures
    raise ResolutionError([
        ValidationError(
            ErrorCode.TARGET_KEY_NOT_FOUND,
            pointer("pipeline", "targets", index, "quality"),
            "{} quality rule(s) failed on {!r}: {}. {} row(s) were written to {}.".format(
                len(failures),
                dataframe,
                ", ".join(
                    "{} ({} of {} rows)".format(result.name, result.failed_rows, result.total_rows)
                    for result in failures
                ),
                report.rejected_rows,
                report.dead_letter_table or "the dead-letter table",
            ),
            {
                "dataframe": dataframe,
                "failedRules": [result.name for result in failures],
                "rejectedRows": report.rejected_rows,
                "deadLetterTable": report.dead_letter_table,
            },
        )
    ])


def with_rejected_count(report: QualityReport, rejected: int) -> QualityReport:
    from dataclasses import replace

    return replace(report, rejected_rows=rejected)
