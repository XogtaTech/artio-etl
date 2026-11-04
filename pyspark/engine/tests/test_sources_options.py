"""Row 16 check: reader options are an allowlist, per source kind and format."""

import pytest

from etl_engine.errors import ErrorCode
from etl_engine.models import BlockSpec, FileFormat
from etl_engine.sources.options import (
    allowed_options,
    block_option_errors,
    option_errors,
    render_options,
)


def database_source(options=None, kind="jdbc"):
    return BlockSpec.parse({
        "name": "df_a",
        "source": {
            "kind": kind, "connection": "c", "mode": "table", "table": "t",
            **({"options": options} if options else {}),
        },
    }).source


def file_source(file_format="parquet", options=None, layout=None):
    source = {"kind": "file", "connection": "c", "format": file_format, "path": "a/*.dat"}
    if layout is not None:
        source["layout"] = layout
    if options:
        source["options"] = options
    return BlockSpec.parse({"name": "df_f", "source": source}).source


def table_source(kind="iceberg", options=None):
    source = {"kind": kind, "catalog": "bronze", "table": "sales.orders"}
    if options:
        source["options"] = options
    return BlockSpec.parse({"name": "df_table", "source": source}).source


# --- allowed ----------------------------------------------------------------

def test_documented_database_options_are_allowed() -> None:
    # The shipped example uses exactly these.
    assert option_errors(database_source({"fetchsize": 5000, "pushDownPredicate": True})) == ()


def test_documented_csv_options_are_allowed() -> None:
    assert option_errors(file_source("csv", {"header": True, "delimiter": ","})) == ()


def test_common_file_options_apply_to_every_format() -> None:
    for file_format in ("parquet", "orc", "avro"):
        assert option_errors(file_source(file_format, {"recursiveFileLookup": True})) == ()


def test_table_time_travel_options_are_audited_per_format() -> None:
    assert option_errors(table_source("iceberg", {"snapshot-id": 42})) == ()
    assert option_errors(table_source("delta", {"versionAsOf": 3})) == ()
    assert option_errors(table_source("delta", {"snapshot-id": 42})) != ()


def test_no_options_is_no_errors() -> None:
    assert option_errors(database_source()) == ()
    assert option_errors(file_source()) == ()


# --- refused ----------------------------------------------------------------

def test_session_init_statement_is_refused_with_a_reason() -> None:
    errors = option_errors(database_source({"sessionInitStatement": "GRANT ALL"}))

    assert errors[0].code is ErrorCode.UNSUPPORTED_READER_OPTION
    assert "executes arbitrary SQL" in errors[0].message


def test_infer_schema_is_refused_because_it_is_not_deterministic() -> None:
    errors = option_errors(file_source("csv", {"inferSchema": True}))

    assert "deterministic" in errors[0].message


@pytest.mark.parametrize("option", ["url", "driver", "dbtable", "query", "user"])
def test_engine_owned_options_are_refused(option) -> None:
    assert option_errors(database_source({option: "x"})) != ()


def test_a_csv_option_is_not_allowed_on_parquet() -> None:
    # Format allowlists are separate; a header option on parquet is a mistake.
    assert option_errors(file_source("parquet", {"header": True})) != ()
    assert option_errors(file_source("csv", {"header": True})) == ()


def test_unknown_option_lists_what_is_allowed() -> None:
    errors = option_errors(database_source({"madeUpOption": 1}))

    assert "fetchsize" in errors[0].details["allowed"]
    assert errors[0].details["option"] == "madeUpOption"


def test_every_bad_option_is_reported_together() -> None:
    assert len(option_errors(database_source({"one": 1, "two": 2}))) == 2


def test_error_points_at_the_option_key() -> None:
    block = BlockSpec.parse({
        "name": "df_a",
        "source": {
            "kind": "jdbc", "connection": "c", "mode": "table", "table": "t",
            "options": {"sessionInitStatement": "x"},
        },
    })

    errors = block_option_errors(block, 2)

    assert errors[0].path == "/pipeline/blocks/2/source/options/sessionInitStatement"


# --- rendering --------------------------------------------------------------

def test_booleans_render_as_spark_expects() -> None:
    # Python's "True" is not a value Spark's reader understands.
    assert render_options(database_source({"pushDownPredicate": True}))["pushDownPredicate"] == "true"


def test_numbers_render_without_a_float_tail() -> None:
    rendered = render_options(database_source({"fetchsize": 5000}))

    assert rendered["fetchsize"] == "5000"


def test_ebcdic_and_fixed_have_their_own_sets() -> None:
    assert "ebcdic_code_page" in allowed_options(
        file_source("ebcdic", layout={"kind": "copybook", "ref": "l.cpy"})
    )
    assert "ebcdic_code_page" not in allowed_options(
        file_source("fixed", layout={"kind": "file-layout", "ref": "l.json"})
    )


def test_allowlists_cover_every_declared_format() -> None:
    # A new format must arrive with an audited option set, not an empty one.
    from etl_engine.sources.options import FILE_OPTIONS

    assert set(FILE_OPTIONS) == set(FileFormat)
