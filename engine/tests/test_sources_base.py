"""Row 15 check: dispatch is closed and schema drift is caught early.

Fake adapters throughout — dispatch has no Spark dependency and neither does
this test.
"""

import pytest

from etl_engine.errors import ErrorCode, ResolutionError, SemanticValidationError
from etl_engine.models import BlockSpec, FileFormat, SourceKind
from etl_engine.sources.base import (
    ReaderKey,
    SourceReaderRegistry,
    describe_source,
    reader_key,
    require_artifacts,
    required_artifact,
    verify_discovered_schema,
)


class FakeReader:
    def __init__(self, label: str = "fake") -> None:
        self.label = label
        self.calls = []

    def read(self, block, artifacts):
        self.calls.append((block.name, sorted(artifacts)))
        return "{}:{}".format(self.label, block.name)


def database_block(name: str = "df_a", kind: str = "jdbc") -> BlockSpec:
    return BlockSpec.parse({
        "name": name,
        "source": {"kind": kind, "connection": "c", "mode": "table", "table": "t"},
        "columns": [{"name": "id", "type": "bigint", "keep": True}],
    })


def file_block(name: str = "df_f", file_format: str = "parquet", layout=None) -> BlockSpec:
    source = {"kind": "file", "connection": "c", "format": file_format, "path": "a/*.dat"}
    if layout is not None:
        source["layout"] = layout
    return BlockSpec.parse({"name": name, "source": source})


def table_block(name: str = "df_table", kind: str = "iceberg") -> BlockSpec:
    return BlockSpec.parse({
        "name": name,
        "source": {"kind": kind, "catalog": "lake", "table": "bronze.orders"},
    })


def registry_with(*, database=None, files=None, tables=None) -> SourceReaderRegistry:
    registry = SourceReaderRegistry()
    if database is not None:
        registry.register_database(database)
    if files:
        for reader, formats in files:
            registry.register_file(reader, formats)
    if tables is not None:
        registry.register_table(tables)
    return registry


# --- dispatch ---------------------------------------------------------------

def test_database_kinds_share_one_reader() -> None:
    reader = FakeReader("db")
    registry = registry_with(database=reader)

    assert registry.read(database_block(kind="jdbc"), {}) == "db:df_a"
    assert registry.read(database_block(kind="odbc"), {}) == "db:df_a"


def test_file_formats_dispatch_separately() -> None:
    parquet, ebcdic = FakeReader("parquet"), FakeReader("ebcdic")
    registry = registry_with(files=[
        (parquet, [FileFormat.PARQUET]),
        (ebcdic, [FileFormat.EBCDIC]),
    ])

    assert registry.read(file_block(file_format="parquet"), {}) == "parquet:df_f"
    assert registry.read(
        file_block(file_format="ebcdic", layout={"kind": "copybook", "ref": "l.cpy"}),
        {"l.cpy": b"01 R."},
    ) == "ebcdic:df_f"


def test_table_kinds_share_a_closed_catalog_reader() -> None:
    reader = FakeReader("table")
    registry = registry_with(tables=reader)

    assert registry.read(table_block(kind="iceberg"), {}) == "table:df_table"
    assert registry.read(table_block(kind="delta"), {}) == "table:df_table"


def test_unsupported_combination_is_a_typed_error() -> None:
    # A fallback reader would read EBCDIC as text and produce mojibake instead
    # of failing, so dispatch is closed.
    registry = registry_with(files=[(FakeReader(), [FileFormat.PARQUET])])

    with pytest.raises(SemanticValidationError) as failure:
        registry.read(file_block(file_format="ebcdic", layout={"kind": "copybook", "ref": "l"}), {"l": b""})

    error = failure.value.errors[0]
    assert error.code is ErrorCode.UNSUPPORTED_SOURCE_COMBINATION
    assert error.details["source"] == "file/ebcdic"
    assert "file/parquet" in error.details["supported"]


def test_unregistered_database_kind_is_reported() -> None:
    registry = registry_with(files=[(FakeReader(), [FileFormat.PARQUET])])

    with pytest.raises(SemanticValidationError):
        registry.read(database_block(), {})


def test_error_points_at_the_offending_block() -> None:
    registry = SourceReaderRegistry()

    with pytest.raises(SemanticValidationError) as failure:
        registry.resolve(database_block(), index=3)

    assert failure.value.errors[0].path == "/pipeline/blocks/3/source"


def test_registering_twice_is_refused() -> None:
    registry = SourceReaderRegistry()
    registry.register(ReaderKey(SourceKind.JDBC), FakeReader())

    with pytest.raises(ValueError, match="already registered"):
        registry.register(ReaderKey(SourceKind.JDBC), FakeReader())


def test_reader_key_distinguishes_files_by_format() -> None:
    assert reader_key(database_block()) == ReaderKey(SourceKind.JDBC)
    assert reader_key(file_block(file_format="orc")) == ReaderKey(SourceKind.FILE, FileFormat.ORC)
    assert reader_key(table_block(kind="iceberg")) == ReaderKey(SourceKind.ICEBERG)


def test_supports_reports_without_raising() -> None:
    registry = registry_with(database=FakeReader())

    assert registry.supports(database_block()) is True
    assert registry.supports(file_block()) is False


# --- artifacts --------------------------------------------------------------

def test_layout_ref_is_required_before_the_adapter_runs() -> None:
    reader = FakeReader()
    registry = registry_with(files=[(reader, [FileFormat.EBCDIC])])
    block = file_block(file_format="ebcdic", layout={"kind": "copybook", "ref": "layouts/a.cpy"})

    with pytest.raises(ResolutionError) as failure:
        registry.read(block, {})

    assert failure.value.errors[0].code is ErrorCode.SOURCE_SCHEMA_MISMATCH
    # The adapter is never called with a missing copybook.
    assert reader.calls == []


def test_present_artifact_is_passed_through() -> None:
    reader = FakeReader()
    registry = registry_with(files=[(reader, [FileFormat.EBCDIC])])
    block = file_block(file_format="ebcdic", layout={"kind": "copybook", "ref": "layouts/a.cpy"})

    registry.read(block, {"layouts/a.cpy": b"01 RECORD."})

    assert reader.calls == [("df_f", ["layouts/a.cpy"])]


def test_self_describing_formats_need_no_artifact() -> None:
    assert required_artifact(file_block(file_format="parquet")) is None
    require_artifacts(file_block(file_format="parquet"), {})


def test_database_sources_need_no_artifact() -> None:
    assert required_artifact(database_block()) is None


# --- schema verification ----------------------------------------------------

def test_missing_declared_column_is_reported() -> None:
    with pytest.raises(ResolutionError) as failure:
        verify_discovered_schema(database_block(), ["other"], index=1)

    error = failure.value.errors[0]
    assert error.code is ErrorCode.COLUMN_NOT_FOUND
    assert error.path == "/pipeline/blocks/1/columns/0/name"


def test_extra_discovered_columns_are_allowed() -> None:
    # A block projects what it declares; the source may carry more.
    verify_discovered_schema(database_block(), ["id", "unused", "also_unused"])


def test_every_missing_column_is_reported_together() -> None:
    block = BlockSpec.parse({
        "name": "df_a",
        "source": {"kind": "jdbc", "connection": "c", "mode": "table", "table": "t"},
        "columns": [
            {"name": "a", "type": "string", "keep": True},
            {"name": "b", "type": "string", "keep": True},
        ],
    })

    with pytest.raises(ResolutionError) as failure:
        verify_discovered_schema(block, [])

    assert len(failure.value.errors) == 2


def test_block_without_declared_columns_skips_verification() -> None:
    verify_discovered_schema(file_block(), [])


def test_dropped_columns_are_still_verified() -> None:
    # A dropped column must exist to be dropped; a typo would otherwise pass.
    block = BlockSpec.parse({
        "name": "df_a",
        "source": {"kind": "jdbc", "connection": "c", "mode": "table", "table": "t"},
        "columns": [{"name": "legacy", "type": "string", "keep": False}],
    })

    with pytest.raises(ResolutionError):
        verify_discovered_schema(block, ["id"])


# --- description ------------------------------------------------------------

def test_description_omits_connection_and_sql() -> None:
    block = BlockSpec.parse({
        "name": "df_a",
        "source": {
            "kind": "jdbc", "connection": "oracle_crm_prod", "mode": "sql",
            "sql": "SELECT secret FROM t",
        },
    })

    described = describe_source(block)

    assert described == "jdbc (sql)"
    assert "oracle_crm_prod" not in described and "secret" not in described


def test_file_description_names_the_format() -> None:
    assert describe_source(file_block(file_format="csv")) == "file (csv)"
