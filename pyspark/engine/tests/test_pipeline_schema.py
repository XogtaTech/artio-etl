"""Row 1 check: every example validates and every negative fixture fails.

A fixture that fails for an unintended reason is worthless, so each one is
pinned to the keyword the schema is expected to reject it with.
"""

import json
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator
from jsonschema.exceptions import best_match

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SNOOK_ROOT = Path(__file__).resolve().parents[3]
SCHEMA_PATH = SNOOK_ROOT / "schemas/pipeline.schema.json"
EXAMPLES = sorted((SNOOK_ROOT / "examples").glob("*.pipeline.json"))
FIXTURES = sorted((SNOOK_ROOT / "schemas/fixtures/invalid").glob("*.json"))

# fixture stem -> (JSON Pointer the error must be reported at, rejecting keyword).
#
# The location matters as much as the failure. The source and load unions are
# discriminated with if/then precisely so an author sees "your layout is wrong"
# instead of "kind must be jdbc" from a branch they never selected, and these
# expectations are what hold that property in place.
EXPECTED_ERROR = {
    "db_table_mode_with_sql": ("/pipeline/blocks/0/source", "not"),
    "db_sql_mode_with_table": ("/pipeline/blocks/0/source", "not"),
    "db_mode_table_without_table": ("/pipeline/blocks/0/source", "required"),
    "table_source_without_catalog": ("/pipeline/blocks/0/source", "required"),
    "connection_is_a_url": ("/pipeline/blocks/0/source/connection", "not"),
    "ebcdic_without_copybook_ref": ("/pipeline/blocks/1/source/layout", "required"),
    "ebcdic_with_wrong_layout_kind": ("/pipeline/blocks/1/source/layout/kind", "const"),
    "fixed_without_layout": ("/pipeline/blocks/1/source", "required"),
    "parquet_with_layout_ref": ("/pipeline/blocks/1/source/layout", "not"),
    "csv_without_columns": ("/pipeline/blocks/1", "required"),
    "csv_with_layout": ("/pipeline/blocks/1/source", "not"),
    "option_key_is_secret_like": ("/pipeline/blocks/0/source/options", "pattern"),
    "option_key_is_private_key": ("/pipeline/blocks/0/source/options", "pattern"),
    "option_value_is_not_scalar": ("/pipeline/blocks/0/source/options/nested", "type"),
    "cross_join_with_using": ("/pipeline/joins/0/using", "maxItems"),
    "inner_join_without_using": ("/pipeline/joins/0", "required"),
    "join_using_duplicate_keys": ("/pipeline/joins/0/using", "uniqueItems"),
    "overwrite_without_strategy": ("/pipeline/targets/1/load", "required"),
    "overwrite_with_unsupported_strategy": ("/pipeline/targets/1/load/strategy", "const"),
    "append_with_extra_fields": ("/pipeline/targets/1/load", "additionalProperties"),
    "scd2_missing_effective_from": ("/pipeline/targets/0/load", "required"),
    "scd2_empty_tracked_columns": ("/pipeline/targets/0/load/trackedColumns", "minItems"),
    "cdc_missing_operations": ("/pipeline/targets/0/load", "required"),
    "cdc_empty_operation_group": ("/pipeline/targets/0/load/operations/delete", "minItems"),
    "cdc_unknown_delete_mode": ("/pipeline/targets/0/load/deleteMode", "enum"),
    "transform_arg_is_untagged": ("/pipeline/blocks/0/columns/2/transform/args/0", "oneOf"),
    "transform_arg_unknown_kind": ("/pipeline/blocks/0/columns/2/transform/args/0", "oneOf"),
    "transform_column_arg_not_string": ("/pipeline/blocks/0/columns/2/transform/args/0/kind", "const"),
    "design_zoom_out_of_range": ("/pipeline/design/viewport/zoom", "maximum"),
    "design_node_missing_coordinate": ("/pipeline/design/nodes/df_orders", "required"),
    "design_node_name_invalid": ("/pipeline/design/nodes", "pattern"),
    "unknown_pipeline_property": ("/pipeline", "additionalProperties"),
    "version_is_not_1_0": ("/version", "pattern"),
    "no_blocks": ("/pipeline/blocks", "minItems"),
    "no_targets": ("/pipeline/targets", "minItems"),
    "block_name_invalid": ("/pipeline/blocks/0/name", "pattern"),
}


def load(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def validator() -> Draft202012Validator:
    schema = load(SCHEMA_PATH)
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema)


def test_examples_are_present() -> None:
    assert EXAMPLES, "no example pipelines found"


@pytest.mark.parametrize("path", EXAMPLES, ids=lambda path: path.stem)
def test_example_validates(validator: Draft202012Validator, path: Path) -> None:
    errors = sorted(validator.iter_errors(load(path)), key=lambda error: list(error.path))
    assert not errors, "\n".join(
        "{}: {}".format("/".join(str(part) for part in error.path), error.message)
        for error in errors
    )


def test_every_fixture_is_pinned_to_an_expectation() -> None:
    # A new fixture without an expectation would silently weaken the check.
    assert {path.stem for path in FIXTURES} == set(EXPECTED_ERROR)


@pytest.mark.parametrize("path", FIXTURES, ids=lambda path: path.stem)
def test_negative_fixture_is_rejected_where_expected(
    validator: Draft202012Validator, path: Path
) -> None:
    errors = list(validator.iter_errors(load(path)))
    assert errors, "fixture unexpectedly validated"

    match = best_match(iter(errors))
    pointer = "/" + "/".join(str(part) for part in match.absolute_path)
    expected_pointer, expected_keyword = EXPECTED_ERROR[path.stem]
    assert (pointer, match.validator) == (expected_pointer, expected_keyword), (
        "reported {} at {}; expected {} at {} — message: {}".format(
            match.validator, pointer, expected_keyword, expected_pointer, match.message
        )
    )
