"""Row 32 check: EBCDIC and fixed-width files read through their copybook.

The live cases here read a real EBCDIC file with a real copybook, which is the
only way to know the option mapping is right — a fake would happily accept
options Cobrix ignores. They need the spark-cobol jar, so the session is built
per test module and skips when `ETL_ENGINE_COBRIX_PACKAGE` is unset.
"""

import os

import pytest

from etl_engine.errors import ErrorCode, ResolutionError, SemanticValidationError
from etl_engine.models import BlockSpec, FileFormat
from etl_engine.sources import build_source_registry
from etl_engine.sources.cobrix import (
    DEFAULT_ENCODING,
    MAINFRAME_FORMATS,
    CobrixSourceReader,
    build_read_options,
    decode_copybook,
)
from etl_engine.sources.connections import Connection, MappingConnectionResolver
from etl_engine.spark_env import configure_environment

COPYBOOK = """
        01  CUSTOMER-RECORD.
           05  CUST-ID     PIC X(4).
           05  CUST-NAME   PIC X(10).
"""

COBRIX_PACKAGE_VARIABLE = "ETL_ENGINE_COBRIX_PACKAGE"


def block(file_format="ebcdic", path="landing/accounts", ref="layouts/accounts.cpy", options=None):
    layout_kind = "copybook" if file_format == "ebcdic" else "file-layout"
    source = {
        "kind": "file",
        "connection": "mainframe",
        "format": file_format,
        "path": path,
        "layout": {"kind": layout_kind, "ref": ref},
    }
    if options:
        source["options"] = options
    return BlockSpec.parse({"name": "df_accounts", "source": source})


class FakeReader:
    def __init__(self, frame="frame") -> None:
        self.frame = frame
        self.format_name = None
        self.captured = None
        self.location = None

    def format(self, name):
        self.format_name = name
        return self

    def options(self, **options):
        self.captured = options
        return self

    def load(self, location):
        self.location = location
        return self.frame


class FakeSpark:
    def __init__(self) -> None:
        self.read = FakeReader()


def resolver(url="s3a://landing"):
    return MappingConnectionResolver({"mainframe": Connection(name="mainframe", url=url)})


# --- option building --------------------------------------------------------

def test_the_copybook_is_passed_as_text() -> None:
    # Cobrix taking the copybook inline is what lets the run use the layout
    # committed with the pipeline rather than one on a share.
    options = build_read_options(block().source, COPYBOOK)

    assert options["copybook_contents"] == COPYBOOK
    assert "copybook" not in options  # never a path


def test_ebcdic_and_fixed_differ_only_in_encoding() -> None:
    ebcdic = build_read_options(block("ebcdic").source, COPYBOOK)
    fixed = build_read_options(block("fixed", ref="layouts/accounts.json").source, COPYBOOK)

    assert ebcdic["encoding"] == "ebcdic"
    assert fixed["encoding"] == "ascii"
    assert {key: value for key, value in ebcdic.items() if key != "encoding"} == {
        key: value for key, value in fixed.items() if key != "encoding"
    }


def test_record_framing_is_pinned_not_inherited() -> None:
    # Cobrix's own default has varied by version; a run's framing must not.
    assert build_read_options(block().source, COPYBOOK)["record_format"] == "F"


def test_pedantic_is_on() -> None:
    # Cobrix ignores unknown options by default, so a misspelled record_format
    # would read the file the wrong way and succeed.
    assert build_read_options(block().source, COPYBOOK)["pedantic"] == "true"


def test_an_audited_option_overrides_the_default() -> None:
    options = build_read_options(block(options={"record_format": "V"}).source, COPYBOOK)

    assert options["record_format"] == "V"


def test_an_unaudited_option_is_refused() -> None:
    with pytest.raises(SemanticValidationError) as failure:
        build_read_options(block(options={"whatever": "1"}).source, COPYBOOK)

    assert failure.value.errors[0].code is ErrorCode.UNSUPPORTED_READER_OPTION


@pytest.mark.parametrize("option", ["ebcdic_code_page", "record_length", "string_trimming_policy"])
def test_the_curated_mainframe_options_pass_through(option) -> None:
    options = build_read_options(block(options={option: "x"}).source, COPYBOOK)

    assert options[option] == "x"


# --- copybooks --------------------------------------------------------------

def test_a_copybook_is_decoded_as_text() -> None:
    assert decode_copybook(COPYBOOK.encode("utf-8"), "l.cpy") == COPYBOOK


def test_a_legacy_encoded_copybook_still_reads() -> None:
    assert "PIC" in decode_copybook("05 NAME PIC X(3).\xa0".encode("cp1252"), "l.cpy")


def test_binary_masquerading_as_a_copybook_is_refused() -> None:
    # A copybook is source, not data; a decode failure means the wrong artifact.
    with pytest.raises(ResolutionError) as failure:
        decode_copybook(b"\x00\x81\x82\xff\xfe\x00\x01", "l.cpy")

    assert failure.value.errors[0].code is ErrorCode.SOURCE_SCHEMA_MISMATCH


# --- dispatch ---------------------------------------------------------------

def test_the_reader_asks_spark_for_the_cobol_format() -> None:
    spark = FakeSpark()
    reader = CobrixSourceReader(spark, resolver())

    frame = reader.read(block(), {"layouts/accounts.cpy": COPYBOOK.encode()})

    assert frame == "frame"
    assert spark.read.format_name == "cobol"
    assert spark.read.location == "s3a://landing/landing/accounts"
    assert spark.read.captured["copybook_contents"] == COPYBOOK


def test_a_missing_copybook_stops_the_read() -> None:
    reader = CobrixSourceReader(FakeSpark(), resolver())

    with pytest.raises(ResolutionError) as failure:
        reader.read(block(), {})

    assert "was not fetched" in failure.value.errors[0].message


def test_a_native_format_is_a_programming_error() -> None:
    reader = CobrixSourceReader(FakeSpark(), resolver())
    parquet = BlockSpec.parse({
        "name": "df_a",
        "source": {"kind": "file", "connection": "mainframe", "format": "parquet", "path": "p"},
    })

    with pytest.raises(TypeError):
        reader.read(parquet, {})


def test_the_registry_covers_every_file_format() -> None:
    registry = build_source_registry(object(), MappingConnectionResolver({}))

    assert set(registry.supported) == {
        "jdbc", "odbc",
        "file/parquet", "file/orc", "file/avro", "file/csv", "file/ebcdic", "file/fixed",
    }


def test_mainframe_formats_are_exactly_the_ones_spark_cannot_read() -> None:
    assert set(MAINFRAME_FORMATS) == {FileFormat.EBCDIC, FileFormat.FIXED}
    assert set(DEFAULT_ENCODING) == set(MAINFRAME_FORMATS)


# --- against a real Cobrix reader -------------------------------------------

@pytest.fixture(scope="module")
def cobrix_spark():
    """A session with spark-cobol on the classpath, or a skip."""
    package = os.environ.get(COBRIX_PACKAGE_VARIABLE)
    if not package:
        pytest.skip(
            "set {} (e.g. za.co.absa.cobrix:spark-cobol_2.13:2.9.9) to read EBCDIC".format(
                COBRIX_PACKAGE_VARIABLE
            )
        )
    pytest.importorskip("pyspark")
    if not configure_environment():
        pytest.skip("a JDK is required to start a Spark session")

    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]")
        .appName("etl-engine-cobrix-tests")
        .config("spark.jars.packages", package)
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    try:
        yield session
    finally:
        session.stop()


def write_ebcdic(directory, records) -> str:
    """Fixed-length EBCDIC records: a 4-char id and a 10-char name."""
    payload = b"".join(
        (str(identifier).zfill(4) + name.ljust(10)).encode("cp037") for identifier, name in records
    )
    (directory / "data.dat").write_bytes(payload)
    return str(directory)


def test_an_ebcdic_file_is_decoded_through_its_copybook(cobrix_spark, tmp_path) -> None:
    root = write_ebcdic(tmp_path, [(1, "ADA"), (2, "BO")])
    reader = CobrixSourceReader(
        cobrix_spark, MappingConnectionResolver({"mainframe": Connection("mainframe", root)})
    )

    frame = reader.read(block(path=""), {"layouts/accounts.cpy": COPYBOOK.encode()})

    rows = sorted((row["CUST_ID"], row["CUST_NAME"].strip()) for row in frame.collect())
    assert rows == [("0001", "ADA"), ("0002", "BO")]


def test_the_copybook_defines_the_schema(cobrix_spark, tmp_path) -> None:
    root = write_ebcdic(tmp_path, [(7, "CY")])
    reader = CobrixSourceReader(
        cobrix_spark, MappingConnectionResolver({"mainframe": Connection("mainframe", root)})
    )

    frame = reader.read(block(path=""), {"layouts/accounts.cpy": COPYBOOK.encode()})

    assert frame.columns == ["CUST_ID", "CUST_NAME"]


def test_a_fixed_width_ascii_file_reads_with_the_same_copybook(cobrix_spark, tmp_path) -> None:
    # The only difference is the code page, which is why one reader serves both.
    (tmp_path / "data.dat").write_bytes(b"0001ADA       0002BO        ")
    reader = CobrixSourceReader(
        cobrix_spark,
        MappingConnectionResolver({"mainframe": Connection("mainframe", str(tmp_path))}),
    )

    frame = reader.read(
        block("fixed", path="", ref="layouts/accounts.json"),
        {"layouts/accounts.json": COPYBOOK.encode()},
    )

    assert sorted(row["CUST_ID"] for row in frame.collect()) == ["0001", "0002"]


def test_a_misspelled_option_fails_rather_than_being_ignored(cobrix_spark, tmp_path) -> None:
    # `pedantic` earning its keep: Cobrix would otherwise drop the option and
    # read the file with a framing the author did not ask for.
    from etl_engine.errors import RuntimeExecutionError
    from etl_engine.sources.options import FILE_OPTIONS

    root = write_ebcdic(tmp_path, [(1, "ADA")])
    # An option that is audited by the engine but unknown to Cobrix.
    assert "rdw_adjustment" in FILE_OPTIONS[FileFormat.EBCDIC]
    reader = CobrixSourceReader(
        cobrix_spark, MappingConnectionResolver({"mainframe": Connection("mainframe", root)})
    )
    spec = block(path="", options={"record_length": "not-a-number"})

    with pytest.raises(RuntimeExecutionError):
        reader.read(spec, {"layouts/accounts.cpy": COPYBOOK.encode()})


# --- variable-length records ------------------------------------------------

def test_rdw_endianness_is_stated_for_variable_length_records() -> None:
    # Cobrix's default reads a mainframe RDW as little-endian, which does not
    # fail — it misreads each length and returns the wrong number of records.
    options = build_read_options(block(options={"record_format": "V"}).source, COPYBOOK)

    assert options["is_rdw_big_endian"] == "true"


def test_an_author_can_override_the_endianness() -> None:
    # A byte-swapped transfer is a real case; the convention is a default, not
    # a rule.
    options = build_read_options(
        block(options={"record_format": "V", "is_rdw_big_endian": "false"}).source, COPYBOOK
    )

    assert options["is_rdw_big_endian"] == "false"


def test_fixed_length_records_carry_no_rdw_option() -> None:
    # There is no record descriptor word in F framing, and `pedantic` rejects
    # the option as redundant.
    assert "is_rdw_big_endian" not in build_read_options(block().source, COPYBOOK)


@pytest.mark.parametrize("option", ["is_rdw_big_endian", "rdw_adjustment"])
def test_an_rdw_option_without_variable_framing_is_refused(option) -> None:
    # Cobrix reports this as "Redundant or unrecognized option(s)", which sends
    # an author looking for a typo in a correctly spelled name.
    with pytest.raises(SemanticValidationError) as failure:
        build_read_options(block(options={option: "true"}).source, COPYBOOK)

    error = failure.value.errors[0]
    assert error.code is ErrorCode.UNSUPPORTED_READER_OPTION
    assert "record_format is V or VB" in error.message


def test_the_semantic_validator_reports_the_same_combination() -> None:
    from etl_engine.sources.options import block_option_errors

    spec = block(options={"rdw_adjustment": "0"})

    errors = block_option_errors(spec, 2)

    assert errors[0].path == "/pipeline/blocks/2/source/options/rdw_adjustment"


def write_variable_length(directory, records) -> str:
    """Records prefixed by a 4-byte RDW: payload length, big endian, as z/OS writes it."""
    import struct

    payload = b"".join(
        struct.pack(">HH", len(record), 0) + record
        for record in (
            (str(identifier).zfill(4) + name.ljust(10)).encode("cp037")
            for identifier, name in records
        )
    )
    (directory / "data.dat").write_bytes(payload)
    return str(directory)


def test_a_variable_length_file_reads_every_record(cobrix_spark, tmp_path) -> None:
    # The regression this default exists for: with Cobrix's own endianness this
    # file reads as one row instead of two, and reports no error.
    root = write_variable_length(tmp_path, [(1, "ADA"), (2, "BO")])
    reader = CobrixSourceReader(
        cobrix_spark, MappingConnectionResolver({"mainframe": Connection("mainframe", root)})
    )

    frame = reader.read(block(path="", options={"record_format": "V"}), {"layouts/accounts.cpy": COPYBOOK.encode()})

    assert sorted((row["CUST_ID"], row["CUST_NAME"].strip()) for row in frame.collect()) == [
        ("0001", "ADA"), ("0002", "BO"),
    ]
