"""Row 2 check: the registry meta-schema accepts a curated registry and rejects
malformed ones at the field that is actually wrong.

Two registry rules are deliberately absent here because JSON Schema cannot
express them, and the generator owns them instead (row 4): function names are
unique across the registry, and only the final argument may be variadic.
"""

import json
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator
from jsonschema.exceptions import best_match

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SNOOK_ROOT = Path(__file__).resolve().parents[3]
SCHEMA_PATH = SNOOK_ROOT / "schemas/transform-registry.schema.json"
VALID_PATH = SNOOK_ROOT / "schemas/fixtures/registry/valid.json"
FIXTURES = sorted((SNOOK_ROOT / "schemas/fixtures/registry/invalid").glob("*.json"))

EXPECTED_ERROR = {
    "version_not_1_0": ("/version", "pattern"),
    "spark_version_malformed": ("/sparkVersion", "pattern"),
    "unknown_top_level_key": ("/", "additionalProperties"),
    "function_name_not_canonical": ("/functions/0/name", "pattern"),
    "function_missing_description": ("/functions/0", "required"),
    "function_unknown_key": ("/functions/0", "additionalProperties"),
    "disabled_without_reason": ("/functions/3", "required"),
    "enabled_with_disabled_reason": ("/functions/0", "not"),
    "input_types_empty": ("/functions/0/inputTypes", "minItems"),
    "input_types_duplicated": ("/functions/0/inputTypes", "uniqueItems"),
    "argument_kind_unknown": ("/functions/0/arguments/0/kind", "enum"),
    "argument_type_not_json_facing": ("/functions/0/arguments/0/types/0", "enum"),
    "argument_types_empty": ("/functions/0/arguments/0/types", "minItems"),
    "argument_missing_required_flag": ("/functions/0/arguments/0", "required"),
    "argument_name_invalid": ("/functions/0/arguments/0/name", "pattern"),
    "argument_unknown_constraint": ("/functions/0/arguments/0", "additionalProperties"),
    "column_argument_with_enum": ("/functions/1/arguments/0", "not"),
    "column_argument_with_default": ("/functions/1/arguments/0", "not"),
    "required_argument_with_default": ("/functions/0/arguments/0", "not"),
    "enum_empty": ("/functions/2/arguments/0/enum", "minItems"),
}


def load(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def validator() -> Draft202012Validator:
    schema = load(SCHEMA_PATH)
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema)


def test_curated_registry_validates(validator: Draft202012Validator) -> None:
    errors = list(validator.iter_errors(load(VALID_PATH)))
    assert not errors, best_match(iter(errors)).message


def test_every_fixture_is_pinned_to_an_expectation() -> None:
    assert {path.stem for path in FIXTURES} == set(EXPECTED_ERROR)


@pytest.mark.parametrize("path", FIXTURES, ids=lambda path: path.stem)
def test_invalid_registry_is_rejected_where_expected(
    validator: Draft202012Validator, path: Path
) -> None:
    errors = list(validator.iter_errors(load(path)))
    assert errors, "fixture unexpectedly validated"

    match = best_match(iter(errors))
    pointer = "/" + "/".join(str(part) for part in match.absolute_path)
    assert (pointer, match.validator) == EXPECTED_ERROR[path.stem], (
        "reported {} at {} — {}".format(match.validator, pointer, match.message)
    )


def test_variadic_and_uniqueness_are_left_to_the_generator(validator: Draft202012Validator) -> None:
    # Documents the boundary: these documents are structurally valid, and row 4
    # is responsible for rejecting them.
    duplicated = load(VALID_PATH)
    duplicated["functions"].append(dict(duplicated["functions"][0]))
    assert not list(validator.iter_errors(duplicated))

    misplaced_variadic = load(VALID_PATH)
    misplaced_variadic["functions"][0]["arguments"][0]["variadic"] = True
    assert not list(validator.iter_errors(misplaced_variadic))
