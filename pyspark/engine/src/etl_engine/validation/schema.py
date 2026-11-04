"""Structural validation against `schemas/pipeline.schema.json`.

Converts JSON Schema failures into the engine's error envelope. Two details
carry real weight:

* **One error per defect.** A validator reports every sub-schema it tried, so a
  single wrong field can produce a dozen errors. `best_match` picks the one that
  names the actual defect — which only works because the schema discriminates
  its unions on a tag (ADR 0001).
* **Messages carry no values.** A schema message can quote the offending input,
  and pipeline documents are authored by users; echoing values into logs risks
  printing something that should not be printed. The pointer says where to look.
"""

from __future__ import annotations

import functools
import json
from pathlib import Path
from typing import Any, List, Mapping, Optional, Sequence

from jsonschema import Draft202012Validator
from jsonschema.exceptions import ValidationError as JsonSchemaError
from jsonschema.exceptions import best_match

from etl_engine.repository import pipeline_schema_path
from etl_engine.errors import ErrorCode, Stage, StructuralValidationError, ValidationError

DEFAULT_SCHEMA_PATH = pipeline_schema_path()

# Keywords whose failure is better described by a purpose-built message than by
# the validator's default phrasing.
KEYWORD_MESSAGES: Mapping[str, str] = {
    "required": "A required field is missing.",
    "additionalProperties": "The document contains a field this contract does not define.",
    "type": "The value has the wrong type.",
    "enum": "The value is not one of the accepted values.",
    "const": "The value must equal the value this variant fixes.",
    "pattern": "The value does not match the required format.",
    "minItems": "The list has too few entries.",
    "maxItems": "The list has too many entries.",
    "uniqueItems": "The list contains duplicate entries.",
    "minLength": "The value is empty.",
    "minimum": "The value is below the allowed minimum.",
    "maximum": "The value is above the allowed maximum.",
    "not": "The value is present where this variant forbids it.",
    "oneOf": "The value does not match any accepted form.",
}


@functools.lru_cache(maxsize=4)
def load_pipeline_schema(schema_path: Optional[Path] = None) -> Mapping[str, Any]:
    path = schema_path or DEFAULT_SCHEMA_PATH
    schema = json.loads(path.read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    return schema


def _validator(schema_path: Optional[Path] = None) -> Draft202012Validator:
    return Draft202012Validator(load_pipeline_schema(schema_path))


def _pointer(error: JsonSchemaError) -> str:
    parts = [str(part).replace("~", "~0").replace("/", "~1") for part in error.absolute_path]
    return "".join("/" + part for part in parts)


def _message(error: JsonSchemaError) -> str:
    described = KEYWORD_MESSAGES.get(error.validator or "")
    if described is None:
        # Fall back to the validator's own wording, which may quote the input.
        return error.message
    if error.validator == "required":
        missing = _missing_property(error)
        if missing:
            return "Required field {!r} is missing.".format(missing)
    return described


def _missing_property(error: JsonSchemaError) -> Optional[str]:
    # jsonschema phrases this as "'x' is a required property".
    message = error.message
    if "'" in message and "required property" in message:
        return message.split("'")[1]
    return None


def _details(error: JsonSchemaError) -> dict:
    details: dict = {"keyword": error.validator}
    if error.validator == "required":
        missing = _missing_property(error)
        if missing:
            details["field"] = missing
    if error.validator in {"enum", "const"}:
        # The accepted set is contract data, not user input, so it is safe to
        # include and is what the editor needs to offer a correction.
        details["expected"] = error.validator_value
    return details


def structural_errors(
    document: Mapping[str, Any],
    schema_path: Optional[Path] = None,
) -> List[ValidationError]:
    """Return one envelope error per structural defect, in pointer order."""
    raw = list(_validator(schema_path).iter_errors(document))
    if not raw:
        return []

    # Group by location so a single defect that fails several sub-schemas is
    # reported once, described by the sub-error that names it best.
    grouped: dict = {}
    for error in raw:
        grouped.setdefault(_pointer(error), []).append(error)

    errors = []
    for path in sorted(grouped):
        best = best_match(iter(grouped[path])) or grouped[path][0]
        errors.append(
            ValidationError(
                code=ErrorCode.SCHEMA_VIOLATION,
                path=_pointer(best),
                message=_message(best),
                details=_details(best),
            )
        )
    return errors


def validate_structure(
    document: Mapping[str, Any],
    schema_path: Optional[Path] = None,
) -> None:
    """Raise `StructuralValidationError` if the document is not well shaped."""
    errors = structural_errors(document, schema_path)
    if errors:
        raise StructuralValidationError(errors)
