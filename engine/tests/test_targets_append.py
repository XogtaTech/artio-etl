"""Row 20 check: append and overwrite commit through the table format.

The write path is asserted against a fake writer builder, so the decisions —
create vs append vs replace, identifier quoting, refused modes — are covered
everywhere. The Iceberg cases prove the commit semantics and run wherever a
runtime matching the installed Spark is available (see conftest).
"""

import pytest

from etl_engine.errors import (
    ErrorCode,
    RuntimeExecutionError,
    SemanticValidationError,
)
from etl_engine.models import TargetSpec
from etl_engine.targets.append import (
    AppendTargetWriter,
    check_supported,
    qualified_name,
    writer_for,
)


def target(mode="append", table="gold.customer_dim", catalog="polaris_prod", **load):
    return TargetSpec.parse({
        "block": "df_cust_acct",
        "format": load.pop("format", "iceberg"),
        "catalog": catalog,
        "table": table,
        "load": {"mode": mode, **load},
    })


class FakeWriterBuilder:
    def __init__(self, frame) -> None:
        self.frame = frame

    def create(self):
        self.frame.actions.append("create")

    def append(self):
        self.frame.actions.append("append")

    def replace(self):
        self.frame.actions.append("replace")


class FakeFrame:
    def __init__(self) -> None:
        self.actions = []
        self.identifier = None

    def writeTo(self, name):  # noqa: N802 - mirrors Spark's API
        self.identifier = name
        return FakeWriterBuilder(self)


class FakeCatalog:
    def __init__(self, existing=()) -> None:
        self.existing = set(existing)
        self.asked = []

    def tableExists(self, name):  # noqa: N802 - mirrors Spark's API
        self.asked.append(name)
        return name in self.existing


class FakeSpark:
    def __init__(self, existing=()) -> None:
        self.catalog = FakeCatalog(existing)


QUALIFIED = "`polaris_prod`.`gold`.`customer_dim`"


# --- identifiers ------------------------------------------------------------

def test_catalog_and_table_are_joined_and_quoted() -> None:
    assert qualified_name(target()) == QUALIFIED


def test_a_single_part_table_still_qualifies() -> None:
    assert qualified_name(target(table="customer_dim")) == "`polaris_prod`.`customer_dim`"


@pytest.mark.parametrize("table", ["gold.cust`omer", "gold. customer", "gold.1customer", "gold."])
def test_an_identifier_that_cannot_be_quoted_is_refused(table) -> None:
    with pytest.raises(SemanticValidationError) as failure:
        qualified_name(target(table=table))

    assert failure.value.errors[0].code is ErrorCode.UNSUPPORTED_TARGET_COMBINATION


def test_error_names_the_offending_part() -> None:
    with pytest.raises(SemanticValidationError) as failure:
        qualified_name(target(table="gold.cust omer"), index=2)

    error = failure.value.errors[0]
    assert error.details["part"] == "cust omer"
    assert error.path == "/pipeline/targets/2/table"


# --- supported combinations -------------------------------------------------

def test_append_and_table_overwrite_are_supported() -> None:
    check_supported(target("append"))
    check_supported(target("overwrite", strategy="table"))


def test_scd2_and_cdc_are_refused_rather_than_degraded() -> None:
    # Falling back to an append here would look like a successful run and
    # silently lose history.
    for mode, extra in (
        ("scd2", {"keys": ["cust_id"], "trackedColumns": ["email"], "effectiveFrom": "updated_dt"}),
        ("cdc", {"keys": ["cust_id"], "operationColumn": "_op", "sequenceColumn": "_seq"}),
    ):
        with pytest.raises(SemanticValidationError) as failure:
            check_supported(target(mode, **extra))

        assert failure.value.errors[0].code is ErrorCode.UNSUPPORTED_TARGET_COMBINATION


def test_writer_for_names_the_owning_writer() -> None:
    assert writer_for(target("append")) == "append"
    assert writer_for(target("scd2", keys=["cust_id"], trackedColumns=["email"],
                             effectiveFrom="updated_dt")) is None


# --- write decisions --------------------------------------------------------

def test_append_to_an_existing_table_appends() -> None:
    frame, spark = FakeFrame(), FakeSpark(existing={QUALIFIED})

    result = AppendTargetWriter(spark).write(frame, target("append"))

    assert frame.actions == ["append"]
    assert frame.identifier == QUALIFIED
    assert result.details["action"] == "append"


def test_overwrite_replaces_through_the_table_format() -> None:
    # Not a delete-then-write: the format commits the replacement atomically.
    frame, spark = FakeFrame(), FakeSpark(existing={QUALIFIED})

    AppendTargetWriter(spark).write(frame, target("overwrite", strategy="table"))

    assert frame.actions == ["replace"]


def test_a_missing_table_is_a_typed_failure_by_default() -> None:
    # DDL is governed outside the pipeline; a typo in `table` must not create a
    # new one that looks like a successful run.
    frame, spark = FakeFrame(), FakeSpark()

    with pytest.raises(RuntimeExecutionError) as failure:
        AppendTargetWriter(spark).write(frame, target("append"))

    assert failure.value.errors[0].code is ErrorCode.TARGET_WRITE_FAILED
    assert frame.actions == []


def test_create_missing_creates_the_table() -> None:
    frame, spark = FakeFrame(), FakeSpark()

    result = AppendTargetWriter(spark, create_missing=True).write(frame, target("append"))

    assert frame.actions == ["create"]
    assert result.details["action"] == "create"


def test_row_counts_are_not_reported_by_default() -> None:
    # Counting would cost an extra Spark action (blueprint §12).
    frame, spark = FakeFrame(), FakeSpark(existing={QUALIFIED})

    assert AppendTargetWriter(spark).write(frame, target("append")).rows_written is None


def test_existence_is_checked_with_the_qualified_name() -> None:
    spark = FakeSpark(existing={QUALIFIED})

    AppendTargetWriter(spark).write(FakeFrame(), target("append"))

    assert spark.catalog.asked == [QUALIFIED]


# --- against a real catalog -------------------------------------------------

def customers(spark):
    return spark.createDataFrame(
        [(1, "ada@example.com"), (2, "bo@example.com")], "cust_id bigint, email string"
    )


def test_create_then_append_accumulates_rows(spark, iceberg, tmp_path) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS {}.gold".format(iceberg))
    writer = AppendTargetWriter(spark, create_missing=True)
    spec = target(catalog=iceberg, table="gold.append_target")

    writer.write(customers(spark), spec)
    writer.write(customers(spark), spec)

    assert spark.table("{}.gold.append_target".format(iceberg)).count() == 4


def test_overwrite_replaces_the_contents(spark, iceberg) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS {}.gold".format(iceberg))
    spec = target("overwrite", catalog=iceberg, table="gold.overwrite_target", strategy="table")
    AppendTargetWriter(spark, create_missing=True).write(customers(spark), spec)

    AppendTargetWriter(spark).write(customers(spark).limit(1), spec)

    assert spark.table("{}.gold.overwrite_target".format(iceberg)).count() == 1


def test_appending_to_a_missing_table_fails_before_writing(spark, iceberg) -> None:
    spec = target(catalog=iceberg, table="gold.never_created")

    with pytest.raises(RuntimeExecutionError):
        AppendTargetWriter(spark).write(customers(spark), spec)
