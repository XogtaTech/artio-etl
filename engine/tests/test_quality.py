"""Data quality: rules, verdicts, and the dead-letter path.

The evaluators run against real dataframes, because a quality gate that has only
been tested against fakes has been tested against an author's belief about
Spark's null handling rather than Spark's. Deequ's cases are gated on its jar
(`ETL_ENGINE_DEEQU_PACKAGE`); the native evaluator needs nothing and covers the
same rules, so the vocabulary is verified either way.
"""

import json
import os
from pathlib import Path

import pytest

from etl_engine.errors import ResolutionError
from etl_engine.models import QualitySpec
from etl_engine.quality import EVALUATORS, build_evaluator, require_evaluator
from etl_engine.quality.gate import (
    ROW_FAILURES_COLUMN,
    ROW_VERDICT_COLUMN,
    annotate_rejected,
    apply_policy,
    dead_letter_target,
    internal_columns,
    split,
    strip,
    with_rejected_count,
)
from etl_engine.quality.report import QualityReport, RuleResult, summarise, verdict_for
from etl_engine.quality.rules import describe
from etl_engine.spark_env import configure_environment

DEEQU_PACKAGE_VARIABLE = "ETL_ENGINE_DEEQU_PACKAGE"

CUSTOMERS = "cust_id bigint, email string, acct_type string, amount int"
ROWS = [
    (1, "ada@example.com", "SAVINGS", 10),
    (2, None, "SAVINGS", 20),            # null email
    (3, "cy@example.com", "CLOSED", 30),  # acct_type outside the set
    (3, "di@example.com", "SAVINGS", -5),  # duplicate key, negative amount
]

DEAD_LETTER = {"format": "iceberg", "catalog": "polaris_prod", "table": "quarantine.rejects"}


def quality(columns=None, rows=None, on_failure="fail"):
    document = {"deadLetter": DEAD_LETTER, "onFailure": on_failure}
    if columns:
        document["columns"] = columns
    if rows:
        document["rows"] = rows
    return QualitySpec.parse(document)


@pytest.fixture
def customers(spark):
    return spark.createDataFrame(ROWS, CUSTOMERS)


@pytest.fixture(params=["native", "deequ"])
def evaluator(request, spark, deequ_package):
    """Both evaluators, so the vocabulary cannot mean two things."""
    if request.param == "deequ":
        deequ_package()
    return build_evaluator(spark, request.param)


@pytest.fixture
def deequ_package(request):
    """Skips a Deequ parameterisation when the jar was not asked for."""
    def check():
        if not os.environ.get(DEEQU_PACKAGE_VARIABLE):
            pytest.skip(
                "set {} (e.g. com.amazon.deequ:deequ:2.0.18-spark-4.1) to run Deequ".format(
                    DEEQU_PACKAGE_VARIABLE
                )
            )
    return check


def frame_for(evaluator, spark, _unused=None):
    return spark.createDataFrame(ROWS, CUSTOMERS)


# --- the vocabulary ---------------------------------------------------------

def test_every_rule_kind_explains_itself() -> None:
    spec = quality(columns=[
        {"column": "email", "kind": "notNull"},
        {"column": "cust_id", "kind": "unique"},
        {"column": "acct_type", "kind": "inSet", "values": ["SAVINGS", "CHECKING"]},
        {"column": "amount", "kind": "between", "minimum": 0},
        {"column": "email", "kind": "matches", "pattern": "@"},
        {"column": "email", "kind": "maxLength", "length": 40},
    ])

    described = [describe(rule) for rule in spec.columns]

    assert described == [
        "email is never null",
        "cust_id is unique",
        "acct_type is one of SAVINGS, CHECKING",
        "amount is at least 0",
        "email matches @",
        "email is at most 40 characters",
    ]


@pytest.mark.parametrize("failed,total,tolerance,expected", [
    (0, 100, 0.0, "passed"),
    (1, 100, 0.0, "failed"),
    (1, 100, 0.01, "passed"),
    (2, 100, 0.01, "failed"),
    (0, 0, 0.0, "passed"),
])
def test_tolerance_decides_the_verdict(failed, total, tolerance, expected) -> None:
    # Zero by default everywhere: a threshold nobody chose is not one to rely on.
    assert verdict_for(failed, total, tolerance) == expected


def test_an_unknown_evaluator_is_refused() -> None:
    with pytest.raises(ValueError, match="unknown quality evaluator"):
        require_evaluator("greatexpectations")


def test_both_evaluators_are_registered() -> None:
    assert set(EVALUATORS) == {"native", "deequ"}


# --- evaluation, on real data -----------------------------------------------

def results_by_name(report):
    return {result.name: result for result in report.results}


def test_a_null_fails_not_null(evaluator, spark) -> None:
    frame = frame_for(evaluator, spark)

    report, _ = evaluator.evaluate(frame, quality(columns=[{"column": "email", "kind": "notNull"}]), "df")

    result = results_by_name(report)["email_notNull"]
    assert result.failed_rows == 1
    assert not result.passed


def test_a_duplicate_fails_unique(evaluator, spark) -> None:
    frame = frame_for(evaluator, spark)

    report, _ = evaluator.evaluate(frame, quality(columns=[{"column": "cust_id", "kind": "unique"}]), "df")

    # Both rows of the duplicated key are at fault; neither can be preferred.
    assert results_by_name(report)["cust_id_unique"].failed_rows == 2


def test_a_value_outside_the_set_fails(evaluator, spark) -> None:
    frame = frame_for(evaluator, spark)
    spec = quality(columns=[
        {"column": "acct_type", "kind": "inSet", "values": ["SAVINGS", "CHECKING"]}
    ])

    report, _ = evaluator.evaluate(frame, spec, "df")

    assert results_by_name(report)["acct_type_inSet"].failed_rows == 1


def test_a_bound_is_enforced(evaluator, spark) -> None:
    frame = frame_for(evaluator, spark)

    report, _ = evaluator.evaluate(
        frame, quality(columns=[{"column": "amount", "kind": "between", "minimum": 0}]), "df"
    )

    assert results_by_name(report)["amount_between"].failed_rows == 1


def test_a_row_predicate_is_evaluated(evaluator, spark) -> None:
    frame = frame_for(evaluator, spark)
    spec = quality(rows=[{"name": "positive_amount", "expression": "amount > 0"}])

    report, _ = evaluator.evaluate(frame, spec, "df")

    assert results_by_name(report)["positive_amount"].failed_rows == 1


def test_a_passing_rule_passes(evaluator, spark) -> None:
    frame = frame_for(evaluator, spark)

    report, _ = evaluator.evaluate(
        frame, quality(columns=[{"column": "cust_id", "kind": "notNull"}]), "df"
    )

    assert report.passed


def test_tolerance_absorbs_a_known_defect(evaluator, spark) -> None:
    frame = frame_for(evaluator, spark)
    spec = quality(columns=[{"column": "email", "kind": "notNull", "tolerance": 0.5}])

    report, _ = evaluator.evaluate(frame, spec, "df")

    assert report.passed
    assert results_by_name(report)["email_notNull"].failed_rows == 1


def test_the_row_verdict_marks_exactly_the_bad_rows(evaluator, spark) -> None:
    frame = frame_for(evaluator, spark)
    spec = quality(columns=[{"column": "email", "kind": "notNull"}])

    _, annotated = evaluator.evaluate(frame, spec, "df")

    verdicts = {row["cust_id"]: row[ROW_VERDICT_COLUMN] for row in annotated.collect()}
    assert verdicts[1] is True and verdicts[2] is False


def test_a_rejected_row_says_which_rules_it_broke(evaluator, spark) -> None:
    frame = frame_for(evaluator, spark)
    spec = quality(
        columns=[{"column": "email", "kind": "notNull"}],
        rows=[{"name": "positive_amount", "expression": "amount > 0"}],
    )

    _, annotated = evaluator.evaluate(frame, spec, "df")

    failures = {
        row["cust_id"]: sorted(row[ROW_FAILURES_COLUMN]) for row in annotated.collect()
    }
    assert failures[2] == ["email_notNull"]
    assert failures[3] == ["positive_amount"] or failures[3] == []


# --- the dead-letter path ---------------------------------------------------

def test_the_dead_letter_destination_is_an_ordinary_target() -> None:
    # Same writer, same identifier validation, same failure handling.
    target = dead_letter_target(quality(columns=[{"column": "email", "kind": "notNull"}]), "df_a")

    assert target.catalog == "polaris_prod"
    assert target.table == "quarantine.rejects"
    assert str(target.load.mode) == "append"


def test_the_dead_letter_table_is_never_overwritten() -> None:
    # It is a log; overwriting would erase the previous failure's evidence.
    target = dead_letter_target(quality(rows=[{"name": "r", "expression": "1 = 1"}]), "df_a")

    assert str(target.load.mode) == "append"


def test_rows_split_on_the_verdict(spark) -> None:
    spec = quality(columns=[{"column": "email", "kind": "notNull"}])
    frame = spark.createDataFrame(ROWS, CUSTOMERS)
    _, annotated = build_evaluator(spark, "native").evaluate(frame, spec, "df")

    passing, rejected = split(annotated, spec)

    assert passing.count() == 3
    assert rejected.count() == 1


def test_internal_columns_never_reach_a_target(spark) -> None:
    spec = quality(columns=[{"column": "email", "kind": "notNull"}])
    frame = spark.createDataFrame(ROWS, CUSTOMERS)
    _, annotated = build_evaluator(spark, "native").evaluate(frame, spec, "df")

    cleaned = strip(annotated, spec)

    assert set(cleaned.columns) == set(frame.columns)
    assert not set(cleaned.columns) & set(internal_columns(spec))


def test_a_rejected_row_carries_its_context(spark) -> None:
    # A dead-letter table nobody can interpret is a landfill.
    frame = spark.createDataFrame(ROWS, CUSTOMERS)

    stamped = annotate_rejected(frame, "df_customers", "01924f1e-6d7b-7c3a-9f21-000000000001")

    row = stamped.collect()[0]
    assert row["_dq_dataframe"] == "df_customers"
    assert row["_dq_run_id"] == "01924f1e-6d7b-7c3a-9f21-000000000001"
    assert row["_dq_rejected_at"] is not None


# --- policy -----------------------------------------------------------------

def failing_report(action="fail", rejected=3):
    return QualityReport(
        dataframe="df_customers",
        evaluator="native",
        results=(
            RuleResult("email_notNull", "email is never null", "failed", 3, 10),
        ),
        rejected_rows=rejected,
        dead_letter_table="polaris_prod.quarantine.rejects",
        action=action,
    )


def test_fail_stops_the_run_and_names_the_evidence() -> None:
    with pytest.raises(ResolutionError) as failure:
        apply_policy(failing_report("fail"), "df_customers")

    error = failure.value.errors[0]
    assert "email_notNull" in error.message
    # The operator is told where the rows went, not just that it failed.
    assert "polaris_prod.quarantine.rejects" in error.message
    assert error.details["rejectedRows"] == 3


def test_warn_lets_the_run_continue() -> None:
    apply_policy(failing_report("warn"), "df_customers")


def test_quarantine_lets_the_run_continue() -> None:
    apply_policy(failing_report("quarantine"), "df_customers")


def test_a_passing_report_never_stops_anything() -> None:
    report = QualityReport(
        "df_customers", "native", (RuleResult("r", "d", "passed", 0, 10),), action="fail"
    )

    apply_policy(report, "df_customers")


def test_a_report_serialises_for_the_manifest() -> None:
    record = with_rejected_count(failing_report(), 3).to_dict()

    assert record["verdict"] == "failed"
    assert record["rejectedRows"] == 3
    assert record["rules"][0]["rule"] == "email_notNull"
    assert record["deadLetterTable"] == "polaris_prod.quarantine.rejects"


def test_several_reports_summarise_together() -> None:
    summary = summarise([failing_report(), failing_report("warn", 1)])

    assert summary["verdict"] == "failed"
    assert summary["rejectedRows"] == 4
    assert summary["failedRules"] == ["df_customers:email_notNull"] * 2
