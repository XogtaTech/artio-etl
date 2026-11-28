"""Pre-execution dollars and preventive cost policy."""

import json
from pathlib import Path

import pytest

from etl_engine.allocation import ClusterBudget, RunHistory, allocate
from etl_engine.cost import (
    CostGatePolicy,
    EnvironmentPricing,
    estimate_cost,
    evaluate_cost_gate,
    pricing_from_document,
)
from etl_engine.interpreter.plan import build_plan
from etl_engine.models import parse_pipeline

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
ARTIO_ROOT = Path(__file__).resolve().parents[3]


def document():
    return json.loads(
        (ARTIO_ROOT / "examples/customer_dim_load.pipeline.json").read_text()
    )


def estimate(source_document=None, history=None, pricing=None):
    pipeline = parse_pipeline(source_document or document())
    plan = build_plan(pipeline)
    allocation = allocate(
        plan,
        pipeline,
        budget=ClusterBudget(max_executors=8, executor_cores=4),
        history=history,
    )
    return estimate_cost(
        plan,
        pipeline,
        allocation,
        pricing or [EnvironmentPricing("emr-prod", 0.50, driver_hour_usd=0.25)],
        history,
    )


def test_estimate_reports_scan_shuffle_and_dollars() -> None:
    report = estimate()

    assert report.bytes_scanned > 0
    assert report.shuffle_bytes == report.bytes_scanned
    assert report.duration_seconds >= 60
    assert report.confidence == "LOW"
    assert report.cost_for("emr-prod") > 0
    assert report.to_dict()["scans"][0]["reason"]


def test_explicit_source_bytes_override_row_assumptions() -> None:
    source = document()
    source["pipeline"]["blocks"][0]["source"].setdefault("options", {})["estimatedBytes"] = 123_456
    source["pipeline"]["blocks"][1]["source"].setdefault("options", {})["estimatedBytes"] = 654_321

    report = estimate(source)

    assert report.bytes_scanned == 777_777
    assert report.confidence == "MEDIUM"
    assert all("estimatedBytes" in scan.reason for scan in report.scans)


def test_manifest_history_sets_runtime_and_high_confidence() -> None:
    history = RunHistory(runs=5, median_rows=25_000_000, median_seconds=900.0)

    report = estimate(history=history)

    assert report.duration_seconds == 900.0
    assert report.confidence == "HIGH"
    assert "median duration" in report.assumptions[0]


def test_environment_rates_produce_separate_costs() -> None:
    report = estimate(pricing=[
        EnvironmentPricing("reserved", 0.20),
        EnvironmentPricing("on-demand", 0.80),
    ])

    assert report.cost_for("on-demand") > report.cost_for("reserved")


def test_gate_rejects_hard_ceiling() -> None:
    report = estimate()
    proposed = report.cost_for("emr-prod")

    result = evaluate_cost_gate(
        report,
        "emr-prod",
        CostGatePolicy(max_cost_per_run_usd=proposed - 0.01),
    )

    assert not result.passed
    assert "ceiling" in result.reasons[0]


def test_gate_rejects_percentage_and_absolute_regression() -> None:
    report = estimate()
    proposed = report.cost_for("emr-prod")

    result = evaluate_cost_gate(
        report,
        "emr-prod",
        CostGatePolicy(
            max_cost_per_run_usd=proposed + 100,
            max_increase_percent=5,
            max_increase_usd=0.01,
        ),
        baseline_usd=proposed / 2,
    )

    assert not result.passed
    assert len(result.reasons) == 2
    assert result.delta_percent == pytest.approx(100.0)


def test_gate_passes_a_non_regression() -> None:
    report = estimate()
    proposed = report.cost_for("emr-prod")

    result = evaluate_cost_gate(
        report,
        "emr-prod",
        CostGatePolicy(
            max_cost_per_run_usd=proposed + 1,
            max_increase_percent=20,
            max_increase_usd=10,
        ),
        baseline_usd=proposed,
    )

    assert result.passed
    assert not result.reasons


def test_pricing_document_requires_unique_environments() -> None:
    with pytest.raises(ValueError, match="unique"):
        pricing_from_document({
            "environments": [
                {"name": "prod", "executorHourUsd": 0.5},
                {"name": "prod", "executorHourUsd": 0.6},
            ]
        })
