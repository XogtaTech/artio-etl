"""Staged validation.

Structural validation (this package's `schema` module) answers "is this document
shaped like a pipeline"; semantic validation answers "does it make sense". They
are separate because the first is mechanical and the second needs the parsed
model, and keeping them apart is what makes error reporting deterministic.
"""

from etl_engine.validation.schema import (
    load_pipeline_schema,
    structural_errors,
    validate_structure,
)

__all__ = ["load_pipeline_schema", "structural_errors", "validate_structure"]
