"""Row 6 check: the error envelope serialises exactly as the contract states."""

import json

import pytest

from etl_engine.errors import (
    ErrorAccumulator,
    ErrorCode,
    EtlEngineError,
    PipelineValidationError,
    ResolutionError,
    SemanticValidationError,
    Stage,
    StructuralValidationError,
    ValidationError,
    pointer,
)


def test_envelope_matches_the_documented_shape() -> None:
    error = ValidationError(
        code=ErrorCode.JOIN_REFERENCE_NOT_FOUND,
        path="/pipeline/joins/0/right",
        message="Join 'df_cust_acct' references unknown dataframe 'df_accounts'.",
        details={"reference": "df_accounts"},
    )

    assert error.to_dict() == {
        "code": "JOIN_REFERENCE_NOT_FOUND",
        "path": "/pipeline/joins/0/right",
        "message": "Join 'df_cust_acct' references unknown dataframe 'df_accounts'.",
        "details": {"reference": "df_accounts"},
    }
    assert list(error.to_dict()) == ["code", "path", "message", "details"]


def test_envelope_is_json_serialisable() -> None:
    error = ValidationError(ErrorCode.SCHEMA_VIOLATION, "/version", "Unsupported version.")

    # The code must serialise as a plain string, not an enum repr.
    assert json.loads(json.dumps(error.to_dict()))["code"] == "SCHEMA_VIOLATION"


def test_details_default_to_an_empty_object() -> None:
    error = ValidationError(ErrorCode.DEPENDENCY_CYCLE, "/pipeline", "Cycle detected.")

    assert error.to_dict()["details"] == {}


def test_error_is_immutable() -> None:
    error = ValidationError(ErrorCode.COLUMN_NOT_FOUND, "/pipeline/blocks/0", "Missing.")

    with pytest.raises(Exception):
        error.code = ErrorCode.SCHEMA_VIOLATION  # type: ignore[misc]


@pytest.mark.parametrize("path", ["pipeline/blocks", "blocks/0", " /x"])
def test_path_must_be_a_json_pointer(path) -> None:
    with pytest.raises(ValueError, match="JSON Pointer"):
        ValidationError(ErrorCode.SCHEMA_VIOLATION, path, "message")


def test_root_pointer_is_allowed() -> None:
    assert ValidationError(ErrorCode.INVALID_JSON, "", "Bad document.").path == ""


def test_message_is_required() -> None:
    with pytest.raises(ValueError, match="message"):
        ValidationError(ErrorCode.SCHEMA_VIOLATION, "/version", "   ")


def test_pointer_builds_and_escapes() -> None:
    assert pointer("pipeline", "blocks", 0, "source") == "/pipeline/blocks/0/source"
    # RFC 6901: ~ is ~0 and / is ~1, so an odd column name cannot break the path.
    assert pointer("pipeline", "a/b") == "/pipeline/a~1b"
    assert pointer("pipeline", "a~b") == "/pipeline/a~0b"
    assert pointer() == ""


def test_accumulator_collects_and_reports_every_error() -> None:
    errors = ErrorAccumulator(Stage.SEMANTIC)
    errors.add(ErrorCode.DUPLICATE_DATAFRAME_NAME, "/pipeline/blocks/1/name", "Duplicate.", name="df_a")
    errors.add(ErrorCode.DEPENDENCY_CYCLE, "/pipeline/joins", "Cycle.", cycle=["a", "b"])

    assert len(errors) == 2
    assert bool(errors) is True
    with pytest.raises(SemanticValidationError) as failure:
        errors.raise_if_any()

    assert len(failure.value.errors) == 2
    assert failure.value.to_dict()["stage"] == "semantic"
    # Reported in pointer order, not insertion order.
    reported = failure.value.to_dict()["errors"]
    assert [item["path"] for item in reported] == ["/pipeline/blocks/1/name", "/pipeline/joins"]
    assert reported[0]["details"] == {"name": "df_a"}
    assert reported[1]["details"] == {"cycle": ["a", "b"]}


def test_accumulator_orders_output_deterministically() -> None:
    errors = ErrorAccumulator()
    errors.add(ErrorCode.COLUMN_NOT_FOUND, "/pipeline/blocks/2", "c")
    errors.add(ErrorCode.COLUMN_NOT_FOUND, "/pipeline/blocks/1", "b")
    errors.add(ErrorCode.AMBIGUOUS_JOIN_OUTPUT, "/pipeline/blocks/1", "a")

    paths = [(error.path, str(error.code)) for error in errors.sorted_errors()]

    assert paths == sorted(paths)


def test_details_may_use_envelope_field_names() -> None:
    # `code` is a plausible detail name — CDC operation codes, exit codes — so
    # it must not collide with the envelope's own `code`.
    errors = ErrorAccumulator()
    error = errors.add(
        ErrorCode.UNSUPPORTED_TARGET_COMBINATION,
        "/pipeline/targets/0/load",
        "Operation code 'I' maps to two groups.",
        code="I",
        path="ignored-as-a-detail",
        message="also-a-detail",
    )

    assert error.code is ErrorCode.UNSUPPORTED_TARGET_COMBINATION
    assert error.path == "/pipeline/targets/0/load"
    assert error.details == {"code": "I", "path": "ignored-as-a-detail", "message": "also-a-detail"}


def test_empty_accumulator_raises_nothing() -> None:
    errors = ErrorAccumulator()

    assert not errors
    errors.raise_if_any()


def test_accumulator_stage_selects_the_exception_type() -> None:
    for stage, expected in (
        (Stage.STRUCTURAL, StructuralValidationError),
        (Stage.RESOLUTION, ResolutionError),
    ):
        errors = ErrorAccumulator(stage)
        errors.add(ErrorCode.SCHEMA_VIOLATION, "/x", "boom")
        with pytest.raises(expected):
            errors.raise_if_any()


def test_every_stage_maps_to_an_exception() -> None:
    from etl_engine.errors import STAGE_EXCEPTIONS

    assert set(STAGE_EXCEPTIONS) == set(Stage)


def test_exceptions_share_one_base() -> None:
    assert issubclass(PipelineValidationError, EtlEngineError)
    for exception in (StructuralValidationError, SemanticValidationError, ResolutionError):
        assert issubclass(exception, PipelineValidationError)


def test_exception_summary_names_the_first_failure() -> None:
    single = SemanticValidationError(
        [ValidationError(ErrorCode.DEPENDENCY_CYCLE, "/pipeline/joins", "Cycle detected.")]
    )
    assert "DEPENDENCY_CYCLE" in str(single)
    assert "/pipeline/joins" in str(single)

    many = SemanticValidationError(
        [
            ValidationError(ErrorCode.DEPENDENCY_CYCLE, "/pipeline/joins", "Cycle detected."),
            ValidationError(ErrorCode.COLUMN_NOT_FOUND, "/pipeline/blocks/0", "Missing."),
        ]
    )
    assert str(many).startswith("2 semantic error(s)")


def test_an_exception_must_carry_at_least_one_error() -> None:
    with pytest.raises(ValueError):
        SemanticValidationError([])


def test_codes_are_unique_and_uppercase() -> None:
    values = [member.value for member in ErrorCode]

    assert len(values) == len(set(values))
    assert all(value == value.upper() for value in values)
    assert all(value.replace("_", "").isalnum() for value in values)
