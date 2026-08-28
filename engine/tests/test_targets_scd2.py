"""Row 30 check: the SCD2 scenario matrix from blueprint §16.

The decisions are pure functions over rows, so every case in the matrix — new
key, unchanged including nulls, one and several tracked values changed,
duplicate input key, duplicate current target key, null key or effective-from,
late arrival, commit conflict and retry exhaustion — is exercised here without a
live catalog. What these tests cannot show is the commit itself; that needs an
Iceberg runtime built for the installed Spark (see conftest).
"""

import pytest

from etl_engine.errors import (
    ErrorCode,
    ResolutionError,
    RuntimeExecutionError,
    SemanticValidationError,
)
from etl_engine.models import TargetSpec
from etl_engine.targets.scd2 import (
    CLOSE_AND_INSERT,
    INSERT,
    UNCHANGED,
    Scd2Columns,
    Scd2TargetWriter,
    change_hash,
    check_supported,
    classify,
    input_problems,
    is_commit_conflict,
    late_arrival_problems,
    merge_statement,
    null_safe_equal,
    plan,
    resolve_columns,
    target_problems,
)

COLUMNS = Scd2Columns(
    keys=("cust_id",),
    tracked=("email", "acct_type"),
    effective_from="updated_dt",
    effective_to="effective_to",
    current_flag="is_current",
)


def row(cust_id=1, email="ada@example.com", acct_type="SAVINGS", updated_dt="2026-07-30"):
    return {
        "cust_id": cust_id,
        "email": email,
        "acct_type": acct_type,
        "updated_dt": updated_dt,
    }


def target(mode="scd2", fmt="iceberg", **load):
    body = {"mode": mode}
    if mode == "scd2":
        body.update({
            "keys": ["cust_id"],
            "trackedColumns": ["email", "acct_type"],
            "effectiveFrom": "updated_dt",
        })
    body.update(load)
    return TargetSpec.parse({
        "block": "df_cust",
        "format": fmt,
        "catalog": "polaris_prod",
        "table": "gold.customer_dim",
        "load": body,
    })


# --- classification ---------------------------------------------------------

def test_a_key_the_target_has_never_seen_is_inserted() -> None:
    assert classify(row(), None, COLUMNS.tracked) == INSERT


def test_identical_tracked_values_change_nothing() -> None:
    assert classify(row(), row(), COLUMNS.tracked) == UNCHANGED


def test_one_changed_tracked_value_closes_and_inserts() -> None:
    assert classify(row(email="new@example.com"), row(), COLUMNS.tracked) == CLOSE_AND_INSERT


def test_several_changed_tracked_values_are_still_one_new_version() -> None:
    incoming = row(email="new@example.com", acct_type="CHECKING")

    assert classify(incoming, row(), COLUMNS.tracked) == CLOSE_AND_INSERT


def test_an_untracked_change_is_not_a_new_version() -> None:
    # Only tracked columns define a version; a changed effective-from alone is
    # the same version arriving again.
    assert classify(row(updated_dt="2026-08-01"), row(), COLUMNS.tracked) == UNCHANGED


@pytest.mark.parametrize("left,right,equal", [
    (None, None, True),
    (None, "x", False),
    ("x", None, False),
    ("x", "x", True),
    (float("nan"), float("nan"), True),
])
def test_tracked_comparison_is_null_safe(left, right, equal) -> None:
    # SQL three-valued logic would make an unchanged NULL look like a change and
    # rewrite history on every run.
    assert null_safe_equal(left, right) is equal


def test_both_null_tracked_values_are_unchanged() -> None:
    assert classify(row(email=None), row(email=None), COLUMNS.tracked) == UNCHANGED


def test_null_to_value_is_a_change() -> None:
    assert classify(row(email="ada@example.com"), row(email=None), COLUMNS.tracked) == CLOSE_AND_INSERT


def test_value_to_null_is_a_change() -> None:
    assert classify(row(email=None), row(), COLUMNS.tracked) == CLOSE_AND_INSERT


# --- change hash ------------------------------------------------------------

def test_the_hash_distinguishes_null_from_the_empty_string() -> None:
    # A hash that conflated them would report an unchanged row.
    assert change_hash([None]) != change_hash([""])


def test_the_hash_is_stable_for_equal_values() -> None:
    assert change_hash(["a", 1, None]) == change_hash(["a", 1, None])


def test_the_hash_orders_values() -> None:
    assert change_hash(["a", "b"]) != change_hash(["b", "a"])


# --- planning ---------------------------------------------------------------

def test_a_plan_pairs_every_close_with_an_insert() -> None:
    result = plan([row(email="new@example.com")], [row()], COLUMNS)

    assert len(result.closes) == 1
    assert len(result.inserts) == 1
    assert result.rows_written == 2


def test_unchanged_rows_touch_nothing() -> None:
    result = plan([row()], [row()], COLUMNS)

    assert result.to_dict() == {"inserted": 0, "closed": 0, "unchanged": 1}


def test_a_mixed_batch_is_split_by_decision() -> None:
    current = [row(cust_id=1), row(cust_id=2, email="bo@example.com")]
    incoming = [
        row(cust_id=1),                                  # unchanged
        row(cust_id=2, email="bo.new@example.com"),      # changed
        row(cust_id=3, email="cy@example.com"),          # new key
    ]

    assert plan(incoming, current, COLUMNS).to_dict() == {
        "inserted": 2, "closed": 1, "unchanged": 1,
    }


# --- preconditions ----------------------------------------------------------

def test_a_duplicate_input_key_is_refused() -> None:
    # Two rows for one key have no defined order, so which became current would
    # depend on how Spark partitioned that day.
    problems = input_problems([row(), row(email="other@example.com")], COLUMNS)

    assert problems[0].code is ErrorCode.TARGET_KEY_NOT_FOUND
    assert "at most one row per key" in problems[0].message


def test_a_null_key_is_refused() -> None:
    assert input_problems([row(cust_id=None)], COLUMNS)


def test_a_null_effective_from_is_refused() -> None:
    problems = input_problems([row(updated_dt=None)], COLUMNS)

    assert any("updated_dt" in problem.message for problem in problems)


def test_a_clean_batch_has_no_problems() -> None:
    assert input_problems([row(cust_id=1), row(cust_id=2)], COLUMNS) == []


def test_two_current_rows_for_one_key_stop_the_merge() -> None:
    # An earlier run half-committed; merging into it would compound the damage.
    problems = target_problems([row(), row(email="other@example.com")], COLUMNS)

    assert problems[0].code is ErrorCode.TARGET_KEY_NOT_FOUND
    assert "more than one current row" in problems[0].message


def test_a_late_arrival_is_refused() -> None:
    current = {(1,): row(updated_dt="2026-07-30")}

    problems = late_arrival_problems([row(updated_dt="2026-07-01")], current, COLUMNS)

    assert problems and "older than the current version" in problems[0].message


def test_an_equal_effective_from_is_not_late() -> None:
    # Same instant, changed values: a legitimate correction, not a reversal.
    current = {(1,): row(updated_dt="2026-07-30")}

    assert late_arrival_problems([row(updated_dt="2026-07-30")], current, COLUMNS) == []


def test_a_new_key_cannot_be_late() -> None:
    assert late_arrival_problems([row(cust_id=9)], {}, COLUMNS) == []


# --- the merge statement ----------------------------------------------------

def test_the_merge_closes_the_current_row_and_inserts_the_new_one() -> None:
    statement = merge_statement("`c`.`s`.`t`", "staged", COLUMNS, ["cust_id", "email"])

    assert "MERGE INTO `c`.`s`.`t` t" in statement
    assert "UPDATE SET t.`effective_to` = s.`updated_dt`, t.`is_current` = false" in statement
    assert "WHEN NOT MATCHED THEN" in statement


def test_the_merge_only_matches_rows_staged_to_close() -> None:
    # A merge cannot insert a row for a key it just matched, so the insert side
    # arrives with a null merge key.
    statement = merge_statement("`t`", "staged", COLUMNS, ["cust_id"])

    assert "s.`__scd2_merge_key` IS NOT NULL" in statement


def test_the_merge_interpolates_no_data() -> None:
    statement = merge_statement("`t`", "staged", COLUMNS, ["cust_id", "email"])

    # Only identifiers and the fixed action literals; values arrive through the
    # staged dataframe.
    assert "ada@example.com" not in statement
    assert statement.count("'") == 2  # 'close'


def test_an_unquotable_column_is_refused() -> None:
    columns = Scd2Columns(("cust`id",), ("email",), "updated_dt", "effective_to", "is_current")

    with pytest.raises(SemanticValidationError):
        merge_statement("`t`", "staged", columns, ["cust_id"])


# --- supported combinations -------------------------------------------------

def test_scd2_on_iceberg_is_supported() -> None:
    check_supported(target())


def test_scd2_on_delta_is_refused() -> None:
    # Close-and-insert needs a format whose merge commits atomically; v1 proves
    # that on Iceberg only.
    with pytest.raises(SemanticValidationError) as failure:
        check_supported(target(fmt="delta"))

    assert failure.value.errors[0].code is ErrorCode.UNSUPPORTED_TARGET_COMBINATION


def test_another_mode_is_not_this_writer_s_job() -> None:
    with pytest.raises(SemanticValidationError):
        check_supported(target(mode="append"))


def test_metadata_columns_default_when_unnamed() -> None:
    columns = resolve_columns(target().load)

    assert columns.effective_to == "effective_to"
    assert columns.current_flag == "is_current"


def test_named_metadata_columns_win() -> None:
    columns = resolve_columns(target(effectiveTo="valid_to", currentFlag="active").load)

    assert columns.metadata == ("valid_to", "active")


# --- commit conflicts -------------------------------------------------------

class ConflictingSpark:
    """Fails with a commit conflict for the first `failures` attempts."""

    def __init__(self, failures: int, message: str = "CommitFailedException: commit conflict") -> None:
        self.remaining = failures
        self.message = message
        self.attempts = 0

    def sql(self, statement: str):
        self.attempts += 1
        if self.remaining > 0:
            self.remaining -= 1
            raise RuntimeError(self.message)
        return None

    def table(self, name: str):
        raise RuntimeError("no table")


@pytest.mark.parametrize("message", [
    "CommitFailedException: commit conflict detected",
    "org.apache.iceberg.exceptions.CommitFailedException",
    "ConcurrentModificationException while committing",
])
def test_commit_conflicts_are_recognised(message) -> None:
    assert is_commit_conflict(RuntimeError(message))


def test_an_unrelated_failure_is_not_a_conflict() -> None:
    # Retrying an operation whose effect is unknown is how a dimension acquires
    # duplicate versions.
    assert not is_commit_conflict(RuntimeError("Table gold.customer_dim not found"))


def test_a_conflict_is_retried_and_then_succeeds() -> None:
    spark = ConflictingSpark(failures=2)
    writer = Scd2TargetWriter(spark)

    applied = writer._commit("MERGE ...", target(), 0)

    assert spark.attempts == 3
    assert applied["attempts"] == 3


def test_retries_are_exhausted_after_two() -> None:
    spark = ConflictingSpark(failures=5)

    with pytest.raises(RuntimeExecutionError) as failure:
        Scd2TargetWriter(spark)._commit("MERGE ...", target(), 0)

    assert failure.value.errors[0].code is ErrorCode.WRITE_CONFLICT
    assert spark.attempts == 3


def test_an_unknown_write_failure_is_never_retried() -> None:
    spark = ConflictingSpark(failures=5, message="Table not found")

    with pytest.raises(RuntimeExecutionError) as failure:
        Scd2TargetWriter(spark)._commit("MERGE ...", target(), 0)

    assert failure.value.errors[0].code is ErrorCode.TARGET_WRITE_FAILED
    assert spark.attempts == 1


# --- against a real dataframe -----------------------------------------------

def customers(spark, rows=None):
    return spark.createDataFrame(
        rows or [(1, "ada@example.com", "SAVINGS", "2026-07-30")],
        "cust_id bigint, email string, acct_type string, updated_dt string",
    )


def current_customers(spark):
    return spark.createDataFrame(
        [(1, "ada.old@example.com", "SAVINGS", "2026-07-01", None, True)],
        "cust_id bigint, email string, acct_type string, updated_dt string, "
        "effective_to string, is_current boolean",
    )


class NoTableSpark:
    """A session whose target does not exist; enough to reach the checks."""

    def __init__(self, session, current=None) -> None:
        self._session = session
        self._current = current
        self.statements = []

    def sql(self, statement: str):
        if statement.startswith("SELECT snapshot_id, manifest_list"):
            class Result:
                @staticmethod
                def collect():
                    return [(918273645, "s3://warehouse/metadata/snap-918273645.avro")]

            return Result()
        self.statements.append(statement)
        return None

    def table(self, name: str):
        if self._current is not None:
            return self._current
        raise RuntimeError("no such table {}".format(name))


def test_a_duplicate_key_stops_the_write_before_any_sql(spark) -> None:
    frame = customers(spark, [
        (1, "ada@example.com", "SAVINGS", "2026-07-30"),
        (1, "ada2@example.com", "SAVINGS", "2026-07-31"),
    ])
    session = NoTableSpark(spark)

    with pytest.raises(ResolutionError) as failure:
        Scd2TargetWriter(session).write(frame, target())

    assert failure.value.errors[0].code is ErrorCode.TARGET_KEY_NOT_FOUND
    assert session.statements == []


def test_a_null_key_stops_the_write_before_any_sql(spark) -> None:
    frame = customers(spark, [(None, "ada@example.com", "SAVINGS", "2026-07-30")])
    session = NoTableSpark(spark)

    with pytest.raises(ResolutionError):
        Scd2TargetWriter(session).write(frame, target())

    assert session.statements == []


def test_a_null_effective_from_stops_the_write(spark) -> None:
    frame = customers(spark, [(1, "ada@example.com", "SAVINGS", None)])
    session = NoTableSpark(spark)

    with pytest.raises(ResolutionError):
        Scd2TargetWriter(session).write(frame, target())

    assert session.statements == []


def test_a_missing_declared_column_is_reported(spark) -> None:
    frame = spark.createDataFrame([(1, "2026-07-30")], "cust_id bigint, updated_dt string")

    with pytest.raises(ResolutionError) as failure:
        Scd2TargetWriter(NoTableSpark(spark)).write(frame, target())

    assert "email" in failure.value.errors[0].message


def test_a_clean_batch_reaches_the_merge(spark) -> None:
    session = NoTableSpark(spark, current_customers(spark))

    result = Scd2TargetWriter(session).write(customers(spark), target())

    assert len(session.statements) == 2
    assert session.statements[0].endswith(".`snapshots` LIMIT 0")
    assert "MERGE INTO `polaris_prod`.`gold`.`customer_dim`" in session.statements[1]
    assert result.details["mode"] == "scd2"


def test_the_staged_rows_carry_a_close_and_an_insert(spark) -> None:
    session = NoTableSpark(spark, current_customers(spark))
    writer = Scd2TargetWriter(session)
    from etl_engine.targets.scd2 import resolve_columns as resolve

    view = writer._stage(
        customers(spark), resolve(target().load), "`polaris_prod`.`gold`.`customer_dim`"
    )
    staged = spark.table(view).collect()

    assert sorted(row["__scd2_action"] for row in staged) == ["close", "insert"]
    # The insert side is the one with a null merge key, so the merge cannot
    # match it against the row it is inserting beside.
    assert [row["__scd2_merge_key"] for row in staged if row["__scd2_action"] == "insert"] == [None]
    assert [row["is_current"] for row in staged if row["__scd2_action"] == "insert"] == [True]
    assert [row["is_current"] for row in staged if row["__scd2_action"] == "close"] == [False]
