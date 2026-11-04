"""Row 8 check: structural validation reports the envelope, not raw validator noise.

The negative fixtures from row 1 are reused, so this exercises real documents
rather than hand-built stubs.
"""

import json
from pathlib import Path

import pytest

from etl_engine.errors import ErrorCode, StructuralValidationError
from etl_engine.validation.schema import structural_errors, validate_structure

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SNOOK_ROOT = Path(__file__).resolve().parents[3]
EXAMPLES = sorted((SNOOK_ROOT / "examples").glob("*.pipeline.json"))
FIXTURES = sorted((SNOOK_ROOT / "schemas/fixtures/invalid").glob("*.json"))


def load(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.mark.parametrize("path", EXAMPLES, ids=lambda path: path.stem)
def test_examples_have_no_structural_errors(path: Path) -> None:
    assert structural_errors(load(path)) == []
    validate_structure(load(path))


@pytest.mark.parametrize("path", FIXTURES, ids=lambda path: path.stem)
def test_every_invalid_fixture_produces_an_envelope(path: Path) -> None:
    errors = structural_errors(load(path))

    assert errors, "fixture produced no error"
    for error in errors:
        assert error.code is ErrorCode.SCHEMA_VIOLATION
        assert error.path == "" or error.path.startswith("/")
        assert error.message.endswith(".")
        assert error.details["keyword"]


def test_one_defect_is_reported_once() -> None:
    # A missing copybook ref fails several sub-schemas inside the file branch;
    # the author should see one error, at the layout.
    errors = structural_errors(load(SNOOK_ROOT / "schemas/fixtures/invalid/ebcdic_without_copybook_ref.json"))

    assert len(errors) == 1
    assert errors[0].path == "/pipeline/blocks/1/source/layout"
    assert errors[0].details["keyword"] == "required"


def test_missing_field_is_named() -> None:
    errors = structural_errors(load(SNOOK_ROOT / "schemas/fixtures/invalid/csv_without_columns.json"))

    assert errors[0].message == "Required field 'columns' is missing."
    assert errors[0].details["field"] == "columns"


def test_enum_failure_reports_the_accepted_values() -> None:
    errors = structural_errors(load(SNOOK_ROOT / "schemas/fixtures/invalid/cdc_unknown_delete_mode.json"))

    assert errors[0].path == "/pipeline/targets/0/load/deleteMode"
    assert errors[0].details["expected"] == ["hard", "soft"]


def test_errors_are_ordered_by_pointer() -> None:
    document = load(EXAMPLES[0])
    document["pipeline"]["targets"][0]["load"] = {"mode": "overwrite"}
    document["pipeline"]["blocks"][0]["name"] = "Bad-Name"

    errors = structural_errors(document)
    paths = [error.path for error in errors]

    assert paths == sorted(paths)
    assert len(errors) >= 2


def test_messages_do_not_echo_input_values() -> None:
    # A pipeline is user-authored; echoing values into logs risks printing
    # something that should not be printed.
    document = load(EXAMPLES[0])
    document["pipeline"]["blocks"][0]["source"]["connection"] = "jdbc://secret-host/db"

    errors = structural_errors(document)

    assert errors
    assert all("secret-host" not in error.message for error in errors)


def test_validate_structure_raises_with_every_error() -> None:
    document = load(EXAMPLES[0])
    document["pipeline"]["blocks"][0]["name"] = "Bad-Name"
    document["version"] = "9.9"

    with pytest.raises(StructuralValidationError) as failure:
        validate_structure(document)

    assert len(failure.value.errors) == 2
    assert failure.value.to_dict()["stage"] == "structural"


def test_schema_is_cached_between_calls() -> None:
    from etl_engine.validation.schema import load_pipeline_schema

    assert load_pipeline_schema() is load_pipeline_schema()
