"""Row 18 check: projection and transforms produce the declared output.

The interesting failures here are value-level — a transform that silently keeps
the untransformed column, an alias that does not take effect, a literal that
escapes into SQL — so these run against a real Spark session rather than
inspecting expression objects.
"""

import json
from pathlib import Path

import pytest

from etl_engine.errors import (
    ErrorCode,
    RegistryValidationError,
    ResolutionError,
)
from etl_engine.models import BlockSpec
from etl_engine.transforms.apply import (
    apply_block,
    apply_transform,
    index_registry,
    referenced_columns,
    resolve_function,
    verify_referenced_columns,
)

# The curated tier (overlay + Spark catalog snapshot), pinned as a golden: the
# registry these tests were written against. The shipped registries are in
# schemas/ (see etl_engine/repository.py).
CURATED_REGISTRY = Path(__file__).resolve().parent / "golden/curated-registry.json"
REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
ARTIO_ROOT = Path(__file__).resolve().parents[3]
REGISTRY = json.loads((CURATED_REGISTRY).read_text())
FUNCTIONS = index_registry(REGISTRY)


def block(columns, name="df_customers"):
    return BlockSpec.parse({
        "name": name,
        "source": {"kind": "jdbc", "connection": "c", "mode": "table", "table": "t"},
        "columns": columns,
    })


@pytest.fixture(scope="module")
def customers(spark):
    return spark.createDataFrame(
        [("  1001  ", "ADA@Example.COM ", "2026-07-30T10:15:00", "UTC")],
        "cust_id string, email string, event_ts string, zone string",
    )


# --- projection -------------------------------------------------------------

def test_only_kept_columns_are_projected(spark, customers) -> None:
    spec = block([
        {"name": "cust_id", "type": "string", "keep": True},
        {"name": "email", "type": "string", "keep": False},
    ])

    assert apply_block(customers, spec, REGISTRY).columns == ["cust_id"]


def test_declared_order_is_the_output_order(spark, customers) -> None:
    spec = block([
        {"name": "email", "type": "string", "keep": True},
        {"name": "cust_id", "type": "string", "keep": True},
    ])

    assert apply_block(customers, spec, REGISTRY).columns == ["email", "cust_id"]


def test_alias_is_the_output_name(spark, customers) -> None:
    spec = block([{"name": "email", "type": "string", "keep": True, "alias": "email_address"}])

    assert apply_block(customers, spec, REGISTRY).columns == ["email_address"]


def test_a_block_without_columns_passes_through(spark, customers) -> None:
    # The schema is discovered at read time; inventing a projection would drop
    # columns the author never asked to drop.
    spec = BlockSpec.parse({
        "name": "df_raw",
        "source": {"kind": "jdbc", "connection": "c", "mode": "table", "table": "t"},
    })

    assert apply_block(customers, spec, REGISTRY) is customers


def test_duplicate_output_names_fail_before_the_select(spark, customers) -> None:
    spec = block([
        {"name": "cust_id", "type": "string", "keep": True, "alias": "id"},
        {"name": "email", "type": "string", "keep": True, "alias": "id"},
    ])

    with pytest.raises(ResolutionError) as failure:
        apply_block(customers, spec, REGISTRY)

    assert failure.value.errors[0].code is ErrorCode.DUPLICATE_OUTPUT_COLUMN


# --- transforms -------------------------------------------------------------

def test_transform_applies_to_its_owning_column(spark, customers) -> None:
    spec = block([{"name": "cust_id", "type": "string", "keep": True, "transform": {"fn": "trim"}}])

    assert apply_block(customers, spec, REGISTRY).collect()[0].cust_id == "1001"


def test_declared_arguments_follow_the_owning_column(spark, customers) -> None:
    # substring(email, 1, 3) — the owning column is the implicit first argument.
    spec = block([{
        "name": "email", "type": "string", "keep": True,
        "transform": {
            "fn": "substring",
            "args": [{"kind": "literal", "value": 1}, {"kind": "literal", "value": 3}],
        },
    }])

    assert apply_block(customers, spec, REGISTRY).collect()[0].email == "ADA"


def test_transform_and_alias_combine(spark, customers) -> None:
    spec = block([{
        "name": "event_ts", "type": "string", "keep": True, "alias": "event_date",
        "transform": {
            "fn": "to_date",
            "args": [{"kind": "literal", "value": "yyyy-MM-dd'T'HH:mm:ss"}],
        },
    }])

    row = apply_block(customers, spec, REGISTRY).collect()[0]

    assert str(row.event_date) == "2026-07-30"


def test_column_arguments_reference_other_columns(spark, customers) -> None:
    spec = block([{
        "name": "event_ts", "type": "string", "keep": True, "alias": "utc_ts",
        "transform": {
            "fn": "to_utc_timestamp",
            "args": [{"kind": "column", "value": "zone"}],
        },
    }])

    assert apply_block(customers, spec, REGISTRY).columns == ["utc_ts"]


def test_a_literal_cannot_escape_into_sql(spark, customers) -> None:
    # The literal is bound as a value, not concatenated into an expression, so a
    # quote in it is data.
    spec = block([{
        "name": "email", "type": "string", "keep": True,
        "transform": {
            "fn": "concat",
            "args": [{"kind": "literal", "value": "' , (SELECT 1) AS x, '"}],
        },
    }])

    result = apply_block(customers, spec, REGISTRY)

    assert result.columns == ["email"]
    assert result.collect()[0].email.endswith("' , (SELECT 1) AS x, '")


def test_transforms_do_not_leak_across_columns(spark, customers) -> None:
    spec = block([
        {"name": "cust_id", "type": "string", "keep": True, "transform": {"fn": "trim"}},
        {"name": "email", "type": "string", "keep": True},
    ])

    row = apply_block(customers, spec, REGISTRY).collect()[0]

    assert row.cust_id == "1001"
    assert row.email == "ADA@Example.COM "


# --- registry enforcement ---------------------------------------------------

def test_unknown_function_is_a_registry_error() -> None:
    with pytest.raises(RegistryValidationError) as failure:
        resolve_function("not_a_function", FUNCTIONS, "/x")

    assert failure.value.errors[0].code is ErrorCode.UNKNOWN_TRANSFORM


def test_disabled_function_is_refused_with_its_reason() -> None:
    functions = {"rand": {"name": "rand", "enabled": False, "disabledReason": "nondeterministic"}}

    with pytest.raises(RegistryValidationError) as failure:
        resolve_function("rand", functions, "/x")

    assert failure.value.errors[0].code is ErrorCode.TRANSFORM_DISABLED
    assert "nondeterministic" in failure.value.errors[0].message


def test_unsafe_functions_are_not_reachable() -> None:
    # They are absent from the registry, so dispatch cannot find them at all.
    for name in ("rand", "uuid", "current_timestamp", "reflect", "explode"):
        assert name not in FUNCTIONS


def test_argument_kind_is_enforced_at_dispatch(spark, customers) -> None:
    # substring's position is declared literal-only; a column there would change
    # what the function does.
    spec = block([{
        "name": "email", "type": "string", "keep": True,
        "transform": {
            "fn": "substring",
            "args": [
                {"kind": "column", "value": "cust_id"},
                {"kind": "literal", "value": 3},
            ],
        },
    }])

    with pytest.raises(RegistryValidationError) as failure:
        apply_block(customers, spec, REGISTRY)

    assert failure.value.errors[0].code is ErrorCode.TRANSFORM_ARGUMENT_KIND


def test_literal_or_column_arguments_accept_both(spark, customers) -> None:
    for argument in ({"kind": "literal", "value": "x"}, {"kind": "column", "value": "email"}):
        spec = block([{
            "name": "cust_id", "type": "string", "keep": True,
            "transform": {"fn": "coalesce", "args": [argument]},
        }])

        assert apply_block(customers, spec, REGISTRY).columns == ["cust_id"]


def test_custom_tier_functions_dispatch_without_argument_metadata(spark, customers) -> None:
    # The custom tier carries a signature only; there is nothing to check, and
    # inventing argument rules would reject valid calls.
    assert FUNCTIONS["acos"].get("curated") is False
    spec = block([{
        "name": "cust_id", "type": "string", "keep": True, "alias": "value",
        "transform": {"fn": "acos", "args": []},
    }])

    assert apply_block(customers, spec, REGISTRY).columns == ["value"]


# --- referenced columns -----------------------------------------------------

def test_referenced_columns_include_transform_arguments() -> None:
    spec = block([{
        "name": "event_ts", "type": "string", "keep": True,
        "transform": {"fn": "to_utc_timestamp", "args": [{"kind": "column", "value": "zone"}]},
    }])

    assert referenced_columns(spec) == ("event_ts", "zone")


def test_a_missing_argument_column_fails_before_spark(spark, customers) -> None:
    spec = block([{
        "name": "event_ts", "type": "string", "keep": True,
        "transform": {"fn": "to_utc_timestamp", "args": [{"kind": "column", "value": "absent"}]},
    }])

    with pytest.raises(ResolutionError) as failure:
        apply_block(customers, spec, REGISTRY)

    error = failure.value.errors[0]
    assert error.code is ErrorCode.COLUMN_NOT_FOUND
    assert error.path.endswith("/transform/args/0")


def test_verify_ignores_literal_arguments() -> None:
    spec = block([{
        "name": "email", "type": "string", "keep": True,
        "transform": {"fn": "substring", "args": [{"kind": "literal", "value": 1}]},
    }])

    verify_referenced_columns(spec, ["email"])


def test_dropped_columns_may_still_feed_a_transform(spark, customers) -> None:
    # A column can be read, used as an argument, and not projected.
    spec = block([
        {"name": "zone", "type": "string", "keep": False},
        {
            "name": "event_ts", "type": "string", "keep": True, "alias": "utc_ts",
            "transform": {"fn": "to_utc_timestamp", "args": [{"kind": "column", "value": "zone"}]},
        },
    ])

    assert apply_block(customers, spec, REGISTRY).columns == ["utc_ts"]


# --- slice: INT arguments ---------------------------------------------------

def slice_transform(start, length):
    return block([{
        "name": "tags", "type": "array<string>", "keep": True,
        "transform": {
            "fn": "slice",
            "args": [{"kind": "literal", "value": start}, {"kind": "literal", "value": length}],
        },
    }]).columns[0].transform


@pytest.mark.parametrize("start, length", [
    (1, 2 ** 31), (1, 2 ** 32 + 2), (1, -(2 ** 31) - 1), (2 ** 31, 1),
])
def test_slice_refuses_an_argument_outside_int(start, length) -> None:
    # Spark types start and length as INT; Spark 3.5 without ANSI would cast
    # 2**32 + 2 to 2 silently. Refused before Spark sees it, as the Go engine
    # refuses it (CAST_OVERFLOW).
    with pytest.raises(RegistryValidationError) as failure:
        apply_transform(object(), slice_transform(start, length), FUNCTIONS)
    assert failure.value.errors[0].code is ErrorCode.TRANSFORM_ARGUMENT_VALUE


def test_slice_takes_int_arguments_as_spark_does(spark) -> None:
    tags = spark.createDataFrame([(["a", "b", "c"],)], "tags array<string>")
    spec = block([{
        "name": "tags", "type": "array<string>", "keep": True,
        "transform": {
            "fn": "slice",
            "args": [{"kind": "literal", "value": 2}, {"kind": "literal", "value": 2 ** 31 - 1}],
        },
    }])
    assert apply_block(tags, spec, REGISTRY).collect()[0].tags == ["b", "c"]
