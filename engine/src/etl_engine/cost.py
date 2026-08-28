"""Pre-execution cost estimates and regression policy.

The estimator is deliberately transparent. Explicit source-size hints win,
measured run history is next, and documented assumptions are used only when no
measurement exists. Every report carries the confidence and assumptions needed
to decide whether it is suitable for a hard CI gate.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, List, Mapping, Optional, Sequence, Tuple

from etl_engine.allocation import ASSUMED_ROWS, Allocation, RunHistory, shuffle_stages
from etl_engine.interpreter.plan import ExecutionPlan
from etl_engine.models import PipelineDefinition

BYTES_PER_MEBIBYTE = 1024 * 1024
BYTES_PER_TEBIBYTE = 1024 ** 4
DEFAULT_ROW_BYTES = 128
DEFAULT_CORE_THROUGHPUT_BYTES_PER_SECOND = 64 * BYTES_PER_MEBIBYTE

_TYPE_WIDTHS = {
    "boolean": 1,
    "byte": 1,
    "short": 2,
    "integer": 4,
    "int": 4,
    "float": 4,
    "long": 8,
    "double": 8,
    "date": 4,
    "timestamp": 8,
    "decimal": 16,
    "string": 32,
    "binary": 64,
}


@dataclass(frozen=True, slots=True)
class EnvironmentPricing:
    """Rates for one target execution environment."""

    name: str
    executor_hour_usd: float
    driver_hour_usd: float = 0.0
    scan_per_tib_usd: float = 0.0
    shuffle_per_tib_usd: float = 0.0

    @staticmethod
    def parse(document: Mapping[str, Any]) -> "EnvironmentPricing":
        return EnvironmentPricing(
            name=str(document["name"]),
            executor_hour_usd=float(document["executorHourUsd"]),
            driver_hour_usd=float(document.get("driverHourUsd", 0.0)),
            scan_per_tib_usd=float(document.get("scanPerTiBUsd", 0.0)),
            shuffle_per_tib_usd=float(document.get("shufflePerTiBUsd", 0.0)),
        )


@dataclass(frozen=True, slots=True)
class SourceScanEstimate:
    block: str
    rows: int
    row_bytes: int
    bytes_scanned: int
    reason: str

    def to_dict(self) -> dict:
        return {
            "block": self.block,
            "rows": self.rows,
            "rowBytes": self.row_bytes,
            "bytesScanned": self.bytes_scanned,
            "reason": self.reason,
        }


@dataclass(frozen=True, slots=True)
class EnvironmentCost:
    environment: str
    estimated_usd: float
    compute_usd: float
    scan_usd: float
    shuffle_usd: float
    rate_per_executor_hour_usd: float

    def to_dict(self) -> dict:
        return {
            "environment": self.environment,
            "estimatedUsd": round(self.estimated_usd, 4),
            "computeUsd": round(self.compute_usd, 4),
            "scanUsd": round(self.scan_usd, 4),
            "shuffleUsd": round(self.shuffle_usd, 4),
            "ratePerExecutorHourUsd": self.rate_per_executor_hour_usd,
        }


@dataclass(frozen=True, slots=True)
class CostEstimate:
    pipeline: str
    bytes_scanned: int
    shuffle_bytes: int
    duration_seconds: float
    executor_count: int
    executor_cores: int
    confidence: str
    scans: Tuple[SourceScanEstimate, ...]
    environments: Tuple[EnvironmentCost, ...]
    assumptions: Tuple[str, ...]
    recommendations: Tuple[str, ...]

    def cost_for(self, environment: str) -> float:
        for estimate in self.environments:
            if estimate.environment == environment:
                return estimate.estimated_usd
        raise KeyError("unknown cost environment: {}".format(environment))

    def to_dict(self) -> dict:
        return {
            "pipeline": self.pipeline,
            "bytesScanned": self.bytes_scanned,
            "shuffleBytes": self.shuffle_bytes,
            "durationSeconds": round(self.duration_seconds, 2),
            "executorCount": self.executor_count,
            "executorCores": self.executor_cores,
            "confidence": self.confidence,
            "scans": [scan.to_dict() for scan in self.scans],
            "environments": [environment.to_dict() for environment in self.environments],
            "assumptions": list(self.assumptions),
            "recommendations": list(self.recommendations),
        }


@dataclass(frozen=True, slots=True)
class CostGatePolicy:
    max_cost_per_run_usd: float
    max_increase_percent: float = 20.0
    max_increase_usd: float = 50.0


@dataclass(frozen=True, slots=True)
class CostGateResult:
    passed: bool
    environment: str
    baseline_usd: Optional[float]
    proposed_usd: float
    delta_usd: Optional[float]
    delta_percent: Optional[float]
    reasons: Tuple[str, ...]

    def to_dict(self) -> dict:
        return {
            "passed": self.passed,
            "environment": self.environment,
            "baselineUsd": self.baseline_usd,
            "proposedUsd": round(self.proposed_usd, 4),
            "deltaUsd": None if self.delta_usd is None else round(self.delta_usd, 4),
            "deltaPercent": None if self.delta_percent is None else round(self.delta_percent, 2),
            "reasons": list(self.reasons),
        }


def estimate_cost(
    plan: ExecutionPlan,
    pipeline: PipelineDefinition,
    allocation: Allocation,
    pricing: Sequence[EnvironmentPricing],
    history: Optional[RunHistory] = None,
) -> CostEstimate:
    """Estimate scan, shuffle, runtime, and dollars before execution."""
    if not pricing:
        raise ValueError("at least one target environment pricing entry is required")

    history = history or allocation.history
    scans = tuple(_estimate_scan(block, history) for block in pipeline.blocks)
    bytes_scanned = sum(scan.bytes_scanned for scan in scans)
    shuffle_bytes = bytes_scanned * shuffle_stages(plan)
    executors = int(allocation.settings["spark.dynamicAllocation.maxExecutors"])
    cores = int(allocation.settings["spark.executor.cores"])

    assumptions: List[str] = []
    explicit_sizes = all("estimatedBytes" in (block.source.options or {}) for block in pipeline.blocks)
    if history.median_seconds is not None:
        duration_seconds = float(history.median_seconds)
        assumptions.append("runtime uses the median duration from {} successful run(s)".format(history.runs))
    else:
        work_bytes = bytes_scanned + int(shuffle_bytes * 1.5)
        throughput = max(1, executors * cores * DEFAULT_CORE_THROUGHPUT_BYTES_PER_SECOND)
        duration_seconds = max(60.0, work_bytes / throughput)
        assumptions.append(
            "runtime assumes {} MiB/s per executor core and a 1.5x shuffle penalty".format(
                DEFAULT_CORE_THROUGHPUT_BYTES_PER_SECOND // BYTES_PER_MEBIBYTE
            )
        )

    if history.median_rows is not None and history.median_seconds is not None:
        confidence = "HIGH"
    elif explicit_sizes or history.informed:
        confidence = "MEDIUM"
    else:
        confidence = "LOW"
        assumptions.append("source sizes use {} assumed rows when no hint exists".format(ASSUMED_ROWS))

    compute_hours = duration_seconds / 3600.0
    environment_costs: List[EnvironmentCost] = []
    for rate in pricing:
        compute_usd = compute_hours * (
            executors * rate.executor_hour_usd + rate.driver_hour_usd
        )
        scan_usd = bytes_scanned / BYTES_PER_TEBIBYTE * rate.scan_per_tib_usd
        shuffle_usd = shuffle_bytes / BYTES_PER_TEBIBYTE * rate.shuffle_per_tib_usd
        environment_costs.append(EnvironmentCost(
            environment=rate.name,
            estimated_usd=compute_usd + scan_usd + shuffle_usd,
            compute_usd=compute_usd,
            scan_usd=scan_usd,
            shuffle_usd=shuffle_usd,
            rate_per_executor_hour_usd=rate.executor_hour_usd,
        ))

    return CostEstimate(
        pipeline=pipeline.name,
        bytes_scanned=bytes_scanned,
        shuffle_bytes=shuffle_bytes,
        duration_seconds=duration_seconds,
        executor_count=executors,
        executor_cores=cores,
        confidence=confidence,
        scans=scans,
        environments=tuple(environment_costs),
        assumptions=tuple(assumptions),
        recommendations=allocation.recommendations,
    )


def evaluate_cost_gate(
    estimate: CostEstimate,
    environment: str,
    policy: CostGatePolicy,
    baseline_usd: Optional[float] = None,
) -> CostGateResult:
    """Apply a hard ceiling and optional absolute/percentage regression limits."""
    proposed = estimate.cost_for(environment)
    reasons: List[str] = []
    if proposed > policy.max_cost_per_run_usd:
        reasons.append(
            "estimated cost ${:.2f}/run exceeds the ${:.2f} ceiling".format(
                proposed, policy.max_cost_per_run_usd
            )
        )

    delta_usd: Optional[float] = None
    delta_percent: Optional[float] = None
    if baseline_usd is not None:
        if baseline_usd < 0:
            raise ValueError("baseline cost cannot be negative")
        delta_usd = proposed - baseline_usd
        delta_percent = (
            0.0 if baseline_usd == 0 and delta_usd <= 0
            else float("inf") if baseline_usd == 0
            else delta_usd / baseline_usd * 100.0
        )
        if delta_usd > policy.max_increase_usd:
            reasons.append(
                "estimated cost increases by ${:.2f}; limit is ${:.2f}".format(
                    delta_usd, policy.max_increase_usd
                )
            )
        if delta_percent > policy.max_increase_percent:
            reasons.append(
                "estimated cost increases by {:.1f}%; limit is {:.1f}%".format(
                    delta_percent, policy.max_increase_percent
                )
            )

    return CostGateResult(
        passed=not reasons,
        environment=environment,
        baseline_usd=baseline_usd,
        proposed_usd=proposed,
        delta_usd=delta_usd,
        delta_percent=delta_percent,
        reasons=tuple(reasons),
    )


def pricing_from_document(document: Mapping[str, Any]) -> Tuple[EnvironmentPricing, ...]:
    entries = document.get("environments")
    if not isinstance(entries, list) or not entries:
        raise ValueError("pricing document requires a non-empty environments array")
    pricing = tuple(EnvironmentPricing.parse(entry) for entry in entries)
    names = [entry.name for entry in pricing]
    if len(names) != len(set(names)):
        raise ValueError("pricing environment names must be unique")
    return pricing


def _estimate_scan(block, history: RunHistory) -> SourceScanEstimate:
    options = block.source.options or {}
    row_bytes = _row_width(block.columns)
    if "estimatedBytes" in options:
        estimated_bytes = _non_negative_int(options["estimatedBytes"], "estimatedBytes")
        rows = _rows_for(block, history)
        reason = "explicit source option estimatedBytes"
    else:
        rows = _rows_for(block, history)
        estimated_bytes = rows * row_bytes
        if "estimatedRows" in options:
            reason = "explicit source option estimatedRows times projected row width"
        elif history.median_rows is not None:
            reason = "median rows from successful manifests times projected row width"
        else:
            reason = "assumed rows times projected row width"
    return SourceScanEstimate(block.name, rows, row_bytes, estimated_bytes, reason)


def _rows_for(block, history: RunHistory) -> int:
    options = block.source.options or {}
    if "estimatedRows" in options:
        return _non_negative_int(options["estimatedRows"], "estimatedRows")
    if history.median_rows is not None:
        return int(history.median_rows)
    return ASSUMED_ROWS


def _row_width(columns) -> int:
    kept = [column for column in columns if column.keep]
    if not kept:
        return DEFAULT_ROW_BYTES
    width = 0
    for column in kept:
        normalized = column.data_type.lower().split("(", 1)[0]
        width += _TYPE_WIDTHS.get(normalized, DEFAULT_ROW_BYTES)
    return max(1, width)


def _non_negative_int(value: Any, label: str) -> int:
    parsed = int(value)
    if parsed < 0:
        raise ValueError("{} cannot be negative".format(label))
    return parsed
