"""Stable, typed validation errors.

Every failure the engine reports uses one envelope (blueprint §2):

    {"code": ..., "path": ..., "message": ..., "details": {...}}

`code` is machine-readable and stable across releases — the UI keys off it and
CI gates on it, so a code is renamed only by adding a new one. `path` is an
RFC 6901 JSON Pointer into the pipeline document, which is what lets the editor
highlight the offending field rather than showing a wall of text.

Errors accumulate while later checks stay meaningful; Spark execution never
begins while any validation error exists.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from typing import Iterable, Iterator, List, Mapping, Optional, Sequence

JsonValue = object


class Stage(StrEnum):
    """Where a failure was detected. Ordered from cheapest to most expensive."""

    PARSE = "parse"
    STRUCTURAL = "structural"
    SEMANTIC = "semantic"
    REGISTRY = "registry"
    RESOLUTION = "resolution"
    RUNTIME = "runtime"


class ErrorCode(StrEnum):
    """Stable machine-readable codes.

    Never reuse a retired code for a different meaning: consumers persist these.
    """

    # Parse
    INVALID_JSON = "INVALID_JSON"
    DUPLICATE_JSON_KEY = "DUPLICATE_JSON_KEY"

    # Structural
    SCHEMA_VIOLATION = "SCHEMA_VIOLATION"
    UNSUPPORTED_VERSION = "UNSUPPORTED_VERSION"
    #: A feature used by a document that does not declare the version that
    #: introduces it. The Go engine refuses the same way; an engine that
    #: predates the field would ignore it and answer a different question.
    UNDECLARED_FEATURE = "UNDECLARED_FEATURE"

    # Semantic
    DUPLICATE_PARAMETER_NAME = "DUPLICATE_PARAMETER_NAME"
    DUPLICATE_DATAFRAME_NAME = "DUPLICATE_DATAFRAME_NAME"
    DUPLICATE_OUTPUT_COLUMN = "DUPLICATE_OUTPUT_COLUMN"
    JOIN_REFERENCE_NOT_FOUND = "JOIN_REFERENCE_NOT_FOUND"
    TARGET_REFERENCE_NOT_FOUND = "TARGET_REFERENCE_NOT_FOUND"
    DEPENDENCY_CYCLE = "DEPENDENCY_CYCLE"
    JOIN_KEY_NOT_FOUND = "JOIN_KEY_NOT_FOUND"
    AMBIGUOUS_JOIN_OUTPUT = "AMBIGUOUS_JOIN_OUTPUT"
    UNSUPPORTED_SOURCE_COMBINATION = "UNSUPPORTED_SOURCE_COMBINATION"
    UNSUPPORTED_TARGET_COMBINATION = "UNSUPPORTED_TARGET_COMBINATION"
    UNSUPPORTED_READER_OPTION = "UNSUPPORTED_READER_OPTION"
    INLINE_CREDENTIAL = "INLINE_CREDENTIAL"
    SQL_NOT_READ_ONLY = "SQL_NOT_READ_ONLY"
    TARGET_KEY_NOT_FOUND = "TARGET_KEY_NOT_FOUND"
    GUARD_PARAMETER_NOT_FOUND = "GUARD_PARAMETER_NOT_FOUND"
    GUARD_REFERENCE_NOT_FOUND = "GUARD_REFERENCE_NOT_FOUND"
    GUARD_SELF_REFERENCE = "GUARD_SELF_REFERENCE"
    GUARD_VALUE_TYPE_MISMATCH = "GUARD_VALUE_TYPE_MISMATCH"
    # Contract 1.6-1.10. The names are the Go engine's (internal/contract,
    # internal/aggregate, internal/cdc), so one refusal reads the same on both.
    CDC_REQUIRES_SERVE = "CDC_REQUIRES_SERVE"
    MAINTENANCE_NEEDS_CDC = "MAINTENANCE_NEEDS_CDC"
    UNKNOWN_GUARANTEE = "UNKNOWN_GUARANTEE"
    GUARANTEE_NOT_MET = "GUARANTEE_NOT_MET"
    SCD2_DELETES_UNSUPPORTED = "SCD2_DELETES_UNSUPPORTED"
    INVALID_LIMIT = "INVALID_LIMIT"
    UNKNOWN_GENERATOR = "UNKNOWN_GENERATOR"
    GENERATOR_WITH_WINDOW = "GENERATOR_WITH_WINDOW"
    # Contract 1.12: a column's `reveal` cannot be honoured as written (its type,
    # its subject column, or a block filter that would compare protected values).
    REVEAL_INVALID = "REVEAL_INVALID"
    # Contract 1.13: a target's `deliver` (a database, file or Kafka delivery)
    # runs on the Go engine, artio-etl; this engine writes lake tables.
    DELIVERY_REQUIRES_GO_ENGINE = "DELIVERY_REQUIRES_GO_ENGINE"
    # A revealed column bound for a table whose catalog is not stated on
    # premises, and an egress setting that is neither protected nor permitted
    # (etl_engine.egress). The Go engine uses the same two codes.
    EGRESS_REFUSED = "EGRESS_REFUSED"
    EGRESS_INVALID = "EGRESS_INVALID"
    # The connections file holds a key outside its closed lists, a value of
    # the wrong type, or a secret reference this engine does not resolve
    # (etl_engine.sources.connections). The Go engine uses the same code.
    MALFORMED_CONNECTIONS = "MALFORMED_CONNECTIONS"
    WINDOW_INVALID = "WINDOW_INVALID"
    WITHIN_GROUP_UNSUPPORTED = "WITHIN_GROUP_UNSUPPORTED"
    DISTINCT_UNSUPPORTED = "DISTINCT_UNSUPPORTED"
    WRONG_NUM_ARGS = "WRONG_NUM_ARGS"
    INVALID_ARGUMENT = "INVALID_ARGUMENT"
    DATATYPE_MISMATCH = "DATATYPE_MISMATCH"
    UDTF_ALIAS_NUMBER_MISMATCH = "UDTF_ALIAS_NUMBER_MISMATCH"
    NON_FOLDABLE_INPUT = "NON_FOLDABLE_INPUT"

    # Parameters
    PARAMETER_NOT_DECLARED = "PARAMETER_NOT_DECLARED"
    PARAMETER_MISSING_VALUE = "PARAMETER_MISSING_VALUE"
    PARAMETER_TYPE_MISMATCH = "PARAMETER_TYPE_MISMATCH"
    PARAMETER_NOT_USED = "PARAMETER_NOT_USED"

    # Registry
    UNKNOWN_TRANSFORM = "UNKNOWN_TRANSFORM"
    TRANSFORM_DISABLED = "TRANSFORM_DISABLED"
    TRANSFORM_ARGUMENT_COUNT = "TRANSFORM_ARGUMENT_COUNT"
    TRANSFORM_ARGUMENT_KIND = "TRANSFORM_ARGUMENT_KIND"
    TRANSFORM_ARGUMENT_TYPE = "TRANSFORM_ARGUMENT_TYPE"
    TRANSFORM_ARGUMENT_VALUE = "TRANSFORM_ARGUMENT_VALUE"
    UNKNOWN_AGGREGATE = "UNKNOWN_AGGREGATE"
    AGGREGATE_DISABLED = "AGGREGATE_DISABLED"

    # Resolution
    COLUMN_NOT_FOUND = "COLUMN_NOT_FOUND"
    SOURCE_SCHEMA_MISMATCH = "SOURCE_SCHEMA_MISMATCH"
    SQL_PARSE_ERROR = "SQL_PARSE_ERROR"

    # Runtime
    CONNECTION_UNAVAILABLE = "CONNECTION_UNAVAILABLE"
    FETCH_FAILED = "FETCH_FAILED"
    WRITE_CONFLICT = "WRITE_CONFLICT"
    TARGET_WRITE_FAILED = "TARGET_WRITE_FAILED"
    # A vault answered a reveal with no (401, 403, 410, 422): not retried.
    REVEAL_REFUSED = "REVEAL_REFUSED"
    # A reveal could not be made (vault unreachable, a bad answer); the run
    # fails closed either way. The Go engine uses the same two codes.
    REVEAL_FAILED = "REVEAL_FAILED"


@dataclass(frozen=True, slots=True)
class ValidationError:
    """One reported failure, in the envelope shape."""

    code: ErrorCode
    path: str
    message: str
    details: Mapping[str, JsonValue] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.path.startswith("/") and self.path != "":
            raise ValueError("path must be an RFC 6901 JSON Pointer, got {!r}".format(self.path))
        if not self.message.strip():
            raise ValueError("message is required")

    def to_dict(self) -> dict:
        """Serialise to the envelope. Key order is fixed for stable diffs."""
        return {
            "code": str(self.code),
            "path": self.path,
            "message": self.message,
            "details": dict(self.details),
        }


def pointer(*parts: object) -> str:
    """Build an RFC 6901 pointer, escaping `~` and `/` as the standard requires."""
    escaped = [str(part).replace("~", "~0").replace("/", "~1") for part in parts]
    return "".join("/" + part for part in escaped)


class EtlEngineError(Exception):
    """Base class for every failure the engine raises."""


class PipelineValidationError(EtlEngineError):
    """Carries one or more envelope errors detected at a single stage."""

    stage: Stage = Stage.SEMANTIC

    def __init__(self, errors: Sequence[ValidationError]) -> None:
        if not errors:
            raise ValueError("a validation error must carry at least one error")
        self.errors: tuple = tuple(errors)
        super().__init__(self._summarise())

    def _summarise(self) -> str:
        first = self.errors[0]
        if len(self.errors) == 1:
            return "{} at {}: {}".format(first.code, first.path or "/", first.message)
        return "{} {} error(s); first: {} at {}: {}".format(
            len(self.errors), self.stage, first.code, first.path or "/", first.message
        )

    def to_dict(self) -> dict:
        return {
            "stage": str(self.stage),
            "errors": [error.to_dict() for error in self.errors],
        }


class ParseError(PipelineValidationError):
    stage = Stage.PARSE


class StructuralValidationError(PipelineValidationError):
    stage = Stage.STRUCTURAL


class SemanticValidationError(PipelineValidationError):
    stage = Stage.SEMANTIC


class RegistryValidationError(PipelineValidationError):
    stage = Stage.REGISTRY


class ResolutionError(PipelineValidationError):
    stage = Stage.RESOLUTION


class RuntimeExecutionError(PipelineValidationError):
    stage = Stage.RUNTIME


STAGE_EXCEPTIONS: Mapping[Stage, type] = {
    Stage.PARSE: ParseError,
    Stage.STRUCTURAL: StructuralValidationError,
    Stage.SEMANTIC: SemanticValidationError,
    Stage.REGISTRY: RegistryValidationError,
    Stage.RESOLUTION: ResolutionError,
    Stage.RUNTIME: RuntimeExecutionError,
}


class ErrorAccumulator:
    """Collects errors so one pass reports everything it can.

    Reporting a single error per run makes fixing a pipeline a guessing game;
    accumulating only helps if the caller still stops before Spark runs, which
    `raise_if_any` enforces.
    """

    def __init__(self, stage: Stage = Stage.SEMANTIC) -> None:
        self.stage = stage
        self._errors: List[ValidationError] = []

    def add(
        self,
        code: ErrorCode,
        path: str,
        message: str,
        /,
        **details: JsonValue,
    ) -> ValidationError:
        """Record an error. The first three are positional-only so a detail may
        legitimately be named `code`, `path` or `message` without colliding."""
        error = ValidationError(code=code, path=path, message=message, details=details)
        self._errors.append(error)
        return error

    def extend(self, errors: Iterable[ValidationError]) -> None:
        self._errors.extend(errors)

    @property
    def errors(self) -> tuple:
        return tuple(self._errors)

    def __bool__(self) -> bool:
        return bool(self._errors)

    def __len__(self) -> int:
        return len(self._errors)

    def __iter__(self) -> Iterator[ValidationError]:
        return iter(self._errors)

    def raise_if_any(self) -> None:
        if self._errors:
            raise STAGE_EXCEPTIONS[self.stage](self.sorted_errors())

    def sorted_errors(self) -> tuple:
        """Deterministic order: by pointer, then code, so output is diffable."""
        return tuple(sorted(self._errors, key=lambda error: (error.path, str(error.code))))

    def to_list(self) -> list:
        return [error.to_dict() for error in self.sorted_errors()]
