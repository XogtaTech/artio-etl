"""What a quality run concluded, in a shape the manifest and the API can serve.

Deliberately Spark-free: a report is data, so the policy that acts on it —
fail, warn, quarantine — is decided and tested without a session.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

VERDICT_PASSED = "passed"
VERDICT_FAILED = "failed"


@dataclass(frozen=True, slots=True)
class RuleResult:
    """One rule's verdict, and how close it came."""

    name: str
    description: str
    verdict: str
    failed_rows: int
    total_rows: int
    tolerance: float = 0.0

    @property
    def failed_fraction(self) -> float:
        return (self.failed_rows / self.total_rows) if self.total_rows else 0.0

    @property
    def passed(self) -> bool:
        return self.verdict == VERDICT_PASSED

    def to_dict(self) -> dict:
        return {
            "rule": self.name,
            "description": self.description,
            "verdict": self.verdict,
            "failedRows": self.failed_rows,
            "totalRows": self.total_rows,
            "failedFraction": round(self.failed_fraction, 6),
            "tolerance": self.tolerance,
        }


@dataclass(frozen=True, slots=True)
class QualityReport:
    """Every rule's verdict for one dataframe, plus what it cost."""

    dataframe: str
    evaluator: str
    results: Tuple[RuleResult, ...] = ()
    rejected_rows: int = 0
    dead_letter_table: Optional[str] = None
    action: str = "fail"

    @property
    def passed(self) -> bool:
        return all(result.passed for result in self.results)

    @property
    def failures(self) -> Tuple[RuleResult, ...]:
        return tuple(result for result in self.results if not result.passed)

    def to_dict(self) -> dict:
        record: Dict[str, Any] = {
            "dataframe": self.dataframe,
            "evaluator": self.evaluator,
            "verdict": VERDICT_PASSED if self.passed else VERDICT_FAILED,
            "action": self.action,
            "rejectedRows": self.rejected_rows,
            "rules": [result.to_dict() for result in self.results],
        }
        if self.dead_letter_table:
            record["deadLetterTable"] = self.dead_letter_table
        return record


def verdict_for(failed_rows: int, total_rows: int, tolerance: float) -> str:
    """A rule passes while its failures stay within the tolerance it declared.

    Tolerance defaults to zero everywhere, so one bad row fails a rule unless
    somebody deliberately allowed for more.
    """
    if failed_rows == 0:
        return VERDICT_PASSED
    if total_rows == 0:
        return VERDICT_PASSED
    return VERDICT_PASSED if (failed_rows / total_rows) <= tolerance else VERDICT_FAILED


def summarise(reports: Sequence[QualityReport]) -> Dict[str, Any]:
    """Roll several reports into one manifest entry."""
    failures: List[str] = []
    rejected = 0
    for report in reports:
        rejected += report.rejected_rows
        failures.extend(
            "{}:{}".format(report.dataframe, result.name) for result in report.failures
        )
    return {
        "verdict": VERDICT_FAILED if failures else VERDICT_PASSED,
        "rejectedRows": rejected,
        "failedRules": failures,
        "checked": [report.to_dict() for report in reports],
    }
