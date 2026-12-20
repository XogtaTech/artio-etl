"""Type parameters written in a contract are range-checked before Spark sees them."""

import pytest

from etl_engine.errors import ErrorCode, RegistryValidationError, ResolutionError
from etl_engine.models import ArgumentKind, ColumnSpec, TransformArgument
from etl_engine.sources.files import build_schema_ddl
from etl_engine.transforms.apply import _syntax_form
from etl_engine.type_names import type_parameter_error

OUT_OF_RANGE = [
    "decimal(4294967306,2)",  # wrapped to decimal(10,2) where narrowed to 32 bits
    "decimal(10,4294967295)",  # wrapped to a scale of -1
    "decimal(0,0)",
    "decimal(39,2)",
    "numeric(10,11)",
    "dec(99999999999999999999)",
    "varchar(4294967296)",
    "char(10,2)",
    "timestamp(6)",
]

IN_RANGE = ["decimal", "decimal(38,38)", "decimal(1,0)", "dec(5)", "varchar(50)", "char(0)", "string", "bigint"]


@pytest.mark.parametrize("text", OUT_OF_RANGE)
def test_out_of_range_parameters_are_named(text) -> None:
    assert type_parameter_error(text)


@pytest.mark.parametrize("text", IN_RANGE)
def test_in_range_parameters_pass(text) -> None:
    assert type_parameter_error(text) is None


@pytest.mark.parametrize("text", OUT_OF_RANGE)
def test_a_file_schema_refuses_out_of_range_parameters(text) -> None:
    with pytest.raises(ResolutionError) as failure:
        build_schema_ddl((ColumnSpec(name="c", data_type=text, keep=True),))
    error = failure.value.errors[0]
    assert error.code is ErrorCode.SOURCE_SCHEMA_MISMATCH
    assert error.path.endswith("/type")


@pytest.mark.parametrize("text", OUT_OF_RANGE)
@pytest.mark.parametrize("function", ["cast", "try_cast"])
def test_a_cast_refuses_out_of_range_parameters(function, text) -> None:
    pytest.importorskip("pyspark")
    arguments = (TransformArgument(ArgumentKind.LITERAL, text),)
    with pytest.raises(RegistryValidationError) as failure:
        _syntax_form(function, None, arguments, "/pipeline/blocks/0/columns/0/transform")
    error = failure.value.errors[0]
    assert error.code is ErrorCode.TRANSFORM_ARGUMENT_VALUE
    assert error.path.endswith("/args/0")
