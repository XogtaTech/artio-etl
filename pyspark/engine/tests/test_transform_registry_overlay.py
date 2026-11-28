"""Row 3 check: the curated overlay validates, and its curation rules hold.

The overlay is the allowlist. Anything wrong here silently widens or narrows
what pipeline authors can call, so the shape is validated and the curation
invariants the generator depends on are asserted directly.
"""

import json
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator
from jsonschema.exceptions import best_match

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
ARTIO_ROOT = Path(__file__).resolve().parents[3]
OVERLAY_SCHEMA_PATH = ARTIO_ROOT / "schemas/transform-registry.overlay.schema.json"
OVERLAY_PATH = ARTIO_ROOT / "schemas/transform-registry.overlay.json"
REGISTRY_SCHEMA_PATH = ARTIO_ROOT / "schemas/transform-registry.schema.json"


def load(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def overlay():
    return load(OVERLAY_PATH)


@pytest.fixture(scope="module")
def validator() -> Draft202012Validator:
    schema = load(OVERLAY_SCHEMA_PATH)
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema)


def test_overlay_validates(validator: Draft202012Validator, overlay) -> None:
    errors = list(validator.iter_errors(overlay))
    assert not errors, best_match(iter(errors)).message


def test_overlay_is_not_empty(overlay) -> None:
    assert len(overlay["functions"]) >= 20


def test_argument_definition_matches_the_registry_schema() -> None:
    # The two schemas intentionally inline the same argument shape so neither
    # validator needs cross-file reference resolution. Drift would let the
    # overlay accept an argument the registry rejects.
    def argument(path: Path):
        definition = dict(load(path)["$defs"]["argument"])
        definition.pop("description", None)
        return definition

    assert argument(OVERLAY_SCHEMA_PATH) == argument(REGISTRY_SCHEMA_PATH)


def test_only_the_final_argument_is_variadic(overlay) -> None:
    # JSON Schema cannot express this; the overlay is where it must hold.
    for name, function in overlay["functions"].items():
        arguments = function["arguments"]
        for position, argument in enumerate(arguments):
            if argument.get("variadic"):
                assert position == len(arguments) - 1, (
                    "{}: variadic argument {!r} is not last".format(name, argument["name"])
                )


def test_required_arguments_precede_optional_ones(overlay) -> None:
    # Positional call sites cannot skip a required argument that follows an
    # optional one, so such a signature would be unusable.
    for name, function in overlay["functions"].items():
        seen_optional = False
        for argument in function["arguments"]:
            if argument["required"]:
                assert not seen_optional, (
                    "{}: required argument {!r} follows an optional one".format(name, argument["name"])
                )
            else:
                seen_optional = True


def test_argument_names_are_unique_within_a_function(overlay) -> None:
    for name, function in overlay["functions"].items():
        names = [argument["name"] for argument in function["arguments"]]
        assert len(names) == len(set(names)), "{}: duplicate argument names".format(name)


def _matches(value, declared_types) -> bool:
    # bool is a subclass of int in Python, so an integer check must exclude it
    # explicitly or every boolean would satisfy "integer".
    for declared in declared_types:
        if declared == "string" and isinstance(value, str):
            return True
        if declared == "boolean" and isinstance(value, bool):
            return True
        if declared == "integer" and isinstance(value, int) and not isinstance(value, bool):
            return True
        if declared == "number" and isinstance(value, (int, float)) and not isinstance(value, bool):
            return True
        if declared == "null" and value is None:
            return True
    return False


def test_enum_values_match_the_declared_types(overlay) -> None:
    for name, function in overlay["functions"].items():
        for argument in function["arguments"]:
            for value in argument.get("enum", []):
                assert _matches(value, argument["types"]), (
                    "{}.{}: enum value {!r} is not one of {}".format(
                        name, argument["name"], value, argument["types"]
                    )
                )
            if "default" in argument:
                assert _matches(argument["default"], argument["types"]), (
                    "{}.{}: default {!r} is not one of {}".format(
                        name, argument["name"], argument["default"], argument["types"]
                    )
                )


def test_type_matcher_rejects_a_boolean_where_an_integer_is_declared() -> None:
    assert _matches(3, ["integer"])
    assert not _matches(True, ["integer"])
    assert not _matches(True, ["number"])
    assert _matches(True, ["boolean"])
    assert not _matches(None, ["string"])
    assert _matches(None, ["null"])
