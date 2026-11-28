"""Row 9 check: the semantic matrix from blueprint §16.

Each case mutates a valid example so the defect under test is the only thing
wrong, and asserts the specific code — not merely that something failed.
"""

import copy
import json
from pathlib import Path

import pytest

from etl_engine.errors import ErrorAccumulator, ErrorCode, Stage
from etl_engine.models import ArgumentKind, TransformArgument, parse_pipeline
from etl_engine.validation.semantic import _check_argument_value, validate_semantics

# The curated tier (overlay + Spark catalog snapshot), pinned as a golden: the
# registry these tests were written against. The shipped registries are in
# schemas/ (see etl_engine/repository.py).
CURATED_REGISTRY = Path(__file__).resolve().parent / "golden/curated-registry.json"
REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
ARTIO_ROOT = Path(__file__).resolve().parents[3]
EXAMPLES = sorted((ARTIO_ROOT / "examples").glob("*.pipeline.json"))
REGISTRY = json.loads((CURATED_REGISTRY).read_text())


def load(name: str = "customer_dim_load"):
    return json.loads((ARTIO_ROOT / "examples/{}.pipeline.json".format(name)).read_text())


def report(document, **kwargs):
    return validate_semantics(parse_pipeline(document), **kwargs)


def codes(document, **kwargs):
    return {error.code for error in report(document, **kwargs).errors}


@pytest.mark.parametrize("path", EXAMPLES, ids=lambda path: path.stem)
def test_examples_are_semantically_valid(path: Path) -> None:
    result = validate_semantics(parse_pipeline(json.loads(path.read_text())), registry=REGISTRY)

    assert result.ok, [error.to_dict() for error in result.errors]


# --- names -----------------------------------------------------------------

def test_duplicate_parameter_names() -> None:
    document = load()
    document["pipeline"]["parameters"].append(dict(document["pipeline"]["parameters"][0]))

    assert ErrorCode.DUPLICATE_PARAMETER_NAME in codes(document)


def test_block_block_name_collision() -> None:
    document = load()
    document["pipeline"]["blocks"][1]["name"] = document["pipeline"]["blocks"][0]["name"]

    assert ErrorCode.DUPLICATE_DATAFRAME_NAME in codes(document)


def test_block_join_name_collision() -> None:
    document = load()
    document["pipeline"]["joins"][0]["name"] = document["pipeline"]["blocks"][0]["name"]

    assert ErrorCode.DUPLICATE_DATAFRAME_NAME in codes(document)


def test_join_join_name_collision() -> None:
    document = load()
    joins = document["pipeline"]["joins"]
    joins.append(dict(joins[0]))

    assert ErrorCode.DUPLICATE_DATAFRAME_NAME in codes(document)


# --- references and cycles -------------------------------------------------

def test_missing_join_reference() -> None:
    document = load()
    document["pipeline"]["joins"][0]["right"] = "df_absent"

    assert ErrorCode.JOIN_REFERENCE_NOT_FOUND in codes(document)


def test_missing_target_reference() -> None:
    document = load()
    document["pipeline"]["targets"][0]["block"] = "df_absent"

    assert ErrorCode.TARGET_REFERENCE_NOT_FOUND in codes(document)


def test_forward_join_reference_is_allowed() -> None:
    # Array order is presentation order, not execution order.
    document = load()
    joins = document["pipeline"]["joins"]
    joins.append({
        "name": "df_final", "left": "df_cust_acct", "right": "df_customers",
        "type": "left", "using": ["cust_id"],
    })
    document["pipeline"]["joins"] = [joins[1], joins[0]]
    document["pipeline"]["targets"][0]["block"] = "df_final"

    assert ErrorCode.JOIN_REFERENCE_NOT_FOUND not in codes(document)
    assert ErrorCode.DEPENDENCY_CYCLE not in codes(document)


def test_self_cycle() -> None:
    document = load()
    document["pipeline"]["joins"][0]["left"] = document["pipeline"]["joins"][0]["name"]

    assert ErrorCode.DEPENDENCY_CYCLE in codes(document)


def test_multi_node_cycle() -> None:
    document = load()
    document["pipeline"]["joins"] = [
        {"name": "df_a", "left": "df_customers", "right": "df_b", "type": "left", "using": ["cust_id"]},
        {"name": "df_b", "left": "df_a", "right": "df_accounts", "type": "left", "using": ["cust_id"]},
    ]
    document["pipeline"]["targets"][0]["block"] = "df_a"

    assert ErrorCode.DEPENDENCY_CYCLE in codes(document)


# --- joins -----------------------------------------------------------------

def test_join_key_absent_from_an_input() -> None:
    document = load()
    document["pipeline"]["joins"][0]["using"] = ["not_a_column"]

    assert ErrorCode.JOIN_KEY_NOT_FOUND in codes(document)


def test_duplicate_non_key_columns_fail_resolution() -> None:
    # Spark would keep both and make later references ambiguous; the contract is
    # deliberately stricter and requires an alias in the source block.
    document = load()
    document["pipeline"]["blocks"][1]["columns"].append(
        {"name": "email", "type": "string", "keep": True}
    )

    assert ErrorCode.AMBIGUOUS_JOIN_OUTPUT in codes(document)


def test_join_key_shared_by_both_inputs_is_not_ambiguous() -> None:
    assert ErrorCode.AMBIGUOUS_JOIN_OUTPUT not in codes(load())


def test_semi_join_takes_only_left_columns() -> None:
    document = load()
    document["pipeline"]["joins"][0]["type"] = "semi"
    document["pipeline"]["blocks"][1]["columns"].append(
        {"name": "email", "type": "string", "keep": True}
    )

    # A semi join emits the left side only, so a shared name is harmless.
    assert ErrorCode.AMBIGUOUS_JOIN_OUTPUT not in codes(document)


def test_duplicate_output_names_within_a_block() -> None:
    document = load()
    document["pipeline"]["blocks"][0]["columns"].append(
        {"name": "legacy_cd", "type": "string", "keep": True, "alias": "email"}
    )

    assert ErrorCode.DUPLICATE_OUTPUT_COLUMN in codes(document)


def test_dropped_columns_do_not_collide() -> None:
    document = load()
    document["pipeline"]["blocks"][0]["columns"].append(
        {"name": "other", "type": "string", "keep": False, "alias": "email"}
    )

    assert ErrorCode.DUPLICATE_OUTPUT_COLUMN not in codes(document)


# --- targets ---------------------------------------------------------------

def test_scd2_key_not_in_dataframe() -> None:
    document = load()
    document["pipeline"]["targets"][0]["load"]["keys"] = ["absent_id"]

    assert ErrorCode.TARGET_KEY_NOT_FOUND in codes(document)


def test_scd2_keys_and_tracked_columns_must_be_disjoint() -> None:
    document = load()
    document["pipeline"]["targets"][0]["load"]["trackedColumns"] = ["cust_id", "email"]

    assert ErrorCode.UNSUPPORTED_TARGET_COMBINATION in codes(document)


def test_cdc_operation_codes_must_be_disjoint() -> None:
    document = load("orders_cdc_load")
    document["pipeline"]["targets"][0]["load"]["operations"]["update"] = ["I"]

    assert ErrorCode.UNSUPPORTED_TARGET_COMBINATION in codes(document)


def test_delta_cdc_rejects_updates_and_deletes() -> None:
    document = load("orders_cdc_load")
    document["pipeline"]["targets"][0]["format"] = "delta"

    assert ErrorCode.UNSUPPORTED_TARGET_COMBINATION in codes(document)


def test_delta_cdc_accepts_inserts_only() -> None:
    document = load("orders_cdc_load")
    target = document["pipeline"]["targets"][0]
    target["format"] = "delta"
    target["load"]["operations"] = {"insert": ["I"], "update": [], "delete": []}

    assert ErrorCode.UNSUPPORTED_TARGET_COMBINATION not in codes(document)


def test_cdc_sequence_column_must_exist() -> None:
    document = load("orders_cdc_load")
    document["pipeline"]["targets"][0]["load"]["sequenceColumn"] = "absent"

    assert ErrorCode.TARGET_KEY_NOT_FOUND in codes(document)


# --- parameters and credentials -------------------------------------------

def test_placeholder_must_be_declared() -> None:
    document = load()
    document["pipeline"]["blocks"][0]["source"]["sql"] = "SELECT * FROM t WHERE d > ${undeclared}"

    assert ErrorCode.PARAMETER_NOT_DECLARED in codes(document)


def test_declared_placeholder_is_accepted() -> None:
    assert ErrorCode.PARAMETER_NOT_DECLARED not in codes(load())


def test_missing_runtime_value() -> None:
    assert ErrorCode.PARAMETER_MISSING_VALUE in codes(load(), runtime_parameters={})


def test_undeclared_runtime_value() -> None:
    supplied = {"watermark": "2026-07-31T00:00:00Z", "extra": "1"}

    assert ErrorCode.PARAMETER_NOT_DECLARED in codes(load(), runtime_parameters=supplied)


def test_matching_runtime_values_are_accepted() -> None:
    supplied = {"watermark": "2026-07-31T00:00:00Z"}

    assert codes(load(), runtime_parameters=supplied) == set()


def test_inline_credential_anywhere_is_rejected() -> None:
    # The schema guards reader options; this must catch the same name elsewhere.
    document = load()
    document["pipeline"]["blocks"][0]["source"]["options"] = {"apiKey": "abc123"}

    assert ErrorCode.INLINE_CREDENTIAL in codes(document)


# --- sources ---------------------------------------------------------------

def test_source_sql_must_be_read_only() -> None:
    # The reader enforces this too, but a pull request must fail before any
    # driver is started (blueprint §3.2).
    document = load()
    document["pipeline"]["blocks"][0]["source"]["sql"] = "SELECT 1; DROP TABLE customers"

    assert ErrorCode.SQL_NOT_READ_ONLY in codes(document)


def test_unaudited_reader_option_is_rejected() -> None:
    document = load()
    document["pipeline"]["blocks"][0]["source"]["options"] = {"sessionInitStatement": "GRANT ALL"}

    assert ErrorCode.UNSUPPORTED_READER_OPTION in codes(document)


def test_audited_reader_options_are_accepted() -> None:
    document = load()
    document["pipeline"]["blocks"][0]["source"]["options"] = {"fetchsize": 1000}

    assert ErrorCode.UNSUPPORTED_READER_OPTION not in codes(document)


def test_reader_option_error_points_at_the_key() -> None:
    document = load()
    document["pipeline"]["blocks"][0]["source"]["options"] = {"inferSchema": True}
    errors = [
        error for error in report(document).errors
        if error.code is ErrorCode.UNSUPPORTED_READER_OPTION
    ]

    assert errors[0].path == "/pipeline/blocks/0/source/options/inferSchema"


# --- registry --------------------------------------------------------------

def test_unknown_transform_is_rejected() -> None:
    document = load()
    document["pipeline"]["blocks"][0]["columns"][1]["transform"] = {"fn": "not_a_function"}

    assert ErrorCode.UNKNOWN_TRANSFORM in codes(document, registry=REGISTRY)


def test_transform_argument_count_is_checked_for_curated_functions() -> None:
    document = load()
    document["pipeline"]["blocks"][0]["columns"][1]["transform"] = {
        "fn": "substring", "args": [{"kind": "literal", "value": 1}]
    }

    assert ErrorCode.TRANSFORM_ARGUMENT_COUNT in codes(document, registry=REGISTRY)


def test_transform_argument_kind_is_checked() -> None:
    document = load()
    document["pipeline"]["blocks"][0]["columns"][1]["transform"] = {
        "fn": "substring",
        "args": [{"kind": "column", "value": "cust_id"}, {"kind": "literal", "value": 5}],
    }

    assert ErrorCode.TRANSFORM_ARGUMENT_KIND in codes(document, registry=REGISTRY)


def test_custom_tier_transform_skips_argument_checks() -> None:
    # An uncurated function has no reviewed signature, so arity cannot be known.
    document = load()
    document["pipeline"]["blocks"][0]["columns"][1]["transform"] = {
        "fn": "acos", "args": [{"kind": "literal", "value": 1}]
    }
    result = codes(document, registry=REGISTRY)

    assert ErrorCode.UNKNOWN_TRANSFORM not in result
    assert ErrorCode.TRANSFORM_ARGUMENT_COUNT not in result


def test_disabled_transform_is_rejected() -> None:
    registry = {"functions": [
        {"name": "rand", "enabled": False, "disabledReason": "nondeterministic", "curated": True}
    ]}
    document = load()
    document["pipeline"]["blocks"][0]["columns"][1]["transform"] = {"fn": "rand"}

    assert ErrorCode.TRANSFORM_DISABLED in codes(document, registry=registry)


# --- warnings --------------------------------------------------------------

def test_isolated_source_is_a_warning_not_an_error() -> None:
    document = load()
    document["pipeline"]["blocks"].append({
        "name": "df_unused",
        "source": {"kind": "file", "connection": "landing", "format": "parquet", "path": "a/*.parquet"},
    })
    result = report(document)

    assert result.ok
    assert any("never joined or written" in warning.message for warning in result.warnings)


def test_orphan_design_node_is_a_warning() -> None:
    document = load("orders_cdc_load")
    document["pipeline"]["design"]["nodes"]["df_ghost"] = {"x": 0, "y": 0}
    result = report(document)

    assert result.ok
    assert any("does not match any dataframe" in warning.message for warning in result.warnings)


def test_undeclared_block_schema_skips_column_checks() -> None:
    # A block without declared columns has an unknown schema until read; the
    # validator must not invent one and report false failures.
    document = load()
    document["pipeline"]["blocks"][1].pop("columns")
    result = report(document)

    assert result.columns["df_accounts"] is None
    assert ErrorCode.JOIN_KEY_NOT_FOUND not in {error.code for error in result.errors}


def test_resolved_columns_are_reported() -> None:
    result = report(load())

    assert result.columns["df_customers"] == ("cust_id", "email", "updated_dt")
    assert result.columns["df_cust_acct"] == (
        "cust_id", "email", "updated_dt", "acct_type", "acct_status",
    )


def test_transform_argument_type_is_checked() -> None:
    # The editor rejects this while an author types; the engine must agree.
    document = load()
    document["pipeline"]["blocks"][0]["columns"][1]["transform"] = {
        "fn": "substring",
        "args": [{"kind": "literal", "value": "one"}, {"kind": "literal", "value": 3}],
    }

    assert ErrorCode.TRANSFORM_ARGUMENT_TYPE in codes(document, registry=REGISTRY)


def test_transform_argument_below_minimum_is_rejected() -> None:
    document = load()
    document["pipeline"]["blocks"][0]["columns"][1]["transform"] = {
        "fn": "substring",
        "args": [{"kind": "literal", "value": 0}, {"kind": "literal", "value": 3}],
    }

    errors = [
        error for error in report(document, registry=REGISTRY).errors
        if error.code is ErrorCode.TRANSFORM_ARGUMENT_VALUE
    ]

    assert errors[0].path == "/pipeline/blocks/0/columns/1/transform/args/0"
    assert errors[0].details["minimum"] == 1


def test_a_boolean_is_not_an_integer_argument() -> None:
    # bool is an int in Python; accepting it would turn `true` into 1.
    document = load()
    document["pipeline"]["blocks"][0]["columns"][1]["transform"] = {
        "fn": "substring",
        "args": [{"kind": "literal", "value": True}, {"kind": "literal", "value": 3}],
    }

    assert ErrorCode.TRANSFORM_ARGUMENT_TYPE in codes(document, registry=REGISTRY)


def test_an_integer_satisfies_a_number_argument() -> None:
    specification = {"name": "scale", "kind": "literal", "types": ["number"], "required": True}
    errors = ErrorAccumulator(Stage.SEMANTIC)

    _check_argument_value(TransformArgument(ArgumentKind.LITERAL, 2), specification, "/x", errors)

    assert not errors


def test_a_column_argument_carries_no_value_to_check() -> None:
    # Whether it resolves is a resolution-stage question, against a dataframe.
    specification = {"name": "other", "kind": "literal-or-column", "types": ["string"], "required": True}
    errors = ErrorAccumulator(Stage.SEMANTIC)

    _check_argument_value(TransformArgument(ArgumentKind.COLUMN, "some_column"), specification, "/x", errors)

    assert not errors


@pytest.mark.parametrize("value,expected", [
    ("UTC", None),
    ("nowhere", ErrorCode.TRANSFORM_ARGUMENT_VALUE),
])
def test_enum_constraint_is_enforced(value, expected) -> None:
    specification = {
        "name": "zone", "kind": "literal", "types": ["string"], "required": True,
        "enum": ["UTC", "America/New_York"],
    }
    errors = ErrorAccumulator(Stage.SEMANTIC)

    _check_argument_value(TransformArgument(ArgumentKind.LITERAL, value), specification, "/x", errors)

    assert (errors.sorted_errors()[0].code if errors else None) == expected


def test_valid_example_transforms_still_pass() -> None:
    assert ErrorCode.TRANSFORM_ARGUMENT_VALUE not in codes(load(), registry=REGISTRY)
    assert ErrorCode.TRANSFORM_ARGUMENT_TYPE not in codes(load("orders_cdc_load"), registry=REGISTRY)
