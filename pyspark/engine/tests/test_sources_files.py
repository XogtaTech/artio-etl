"""Row 17 check: file reads resolve to a location, options and an explicit schema.

Planning is tested with fakes; the Spark cases at the end prove the plan is one
a real reader accepts, which is the part a fake cannot show.
"""

from datetime import date

import pytest

from etl_engine.errors import (
    ErrorCode,
    ResolutionError,
    RuntimeExecutionError,
    SemanticValidationError,
)
from etl_engine.models import BlockSpec, FileFormat
from etl_engine.parameters import ParameterError, TypedValue
from etl_engine.sources.connections import Connection, MappingConnectionResolver
from etl_engine.sources.files import (
    NATIVE_FORMATS,
    FileSourceReader,
    build_read_plan,
    build_schema_ddl,
    resolve_location,
)

LAKE = Connection(name="lake", url="s3a://artio-orchestra-lake/landing")

COLUMNS = [
    {"name": "region_cd", "type": "string", "keep": True},
    {"name": "region_name", "type": "string", "keep": True},
    {"name": "legacy_code", "type": "int", "keep": False},
]


def block(file_format="parquet", path="regions/*.parquet", options=None, columns=None, layout=None):
    source = {"kind": "file", "connection": "lake", "format": file_format, "path": path}
    if options:
        source["options"] = options
    if layout is not None:
        source["layout"] = layout
    document = {"name": "df_regions", "source": source}
    if columns is not None:
        document["columns"] = columns
    return BlockSpec.parse(document)


def plan(**kwargs):
    spec = block(**kwargs)
    return build_read_plan(spec.source, LAKE, columns=spec.columns)


class FakeReader:
    def __init__(self, frame) -> None:
        self.frame = frame
        self.format_name = None
        self.captured = None
        self.schema_ddl = None
        self.location = None

    def format(self, name):
        self.format_name = name
        return self

    def options(self, **options):
        self.captured = options
        return self

    def schema(self, ddl):
        self.schema_ddl = ddl
        return self

    def load(self, location):
        self.location = location
        return self.frame


class FakeSpark:
    def __init__(self, frame="dataframe") -> None:
        self.read = FakeReader(frame)


# --- locations --------------------------------------------------------------

def test_relative_path_is_anchored_to_the_connection() -> None:
    assert plan().location == "s3a://artio-orchestra-lake/landing/regions/*.parquet"


def test_separators_are_not_doubled() -> None:
    connection = Connection(name="lake", url="file:///data/")

    assert resolve_location(block(path="/regions").source, connection) == "/regions"
    assert resolve_location(block(path="regions").source, connection) == "file:///data/regions"


def test_a_fully_qualified_path_ignores_the_connection_base() -> None:
    # Explicit beats implicit; a path with a scheme is already complete.
    assert resolve_location(block(path="s3a://other/x.parquet").source, LAKE) == "s3a://other/x.parquet"


def test_a_connection_without_a_base_passes_the_path_through() -> None:
    assert resolve_location(block(path="/mnt/data/x").source, Connection(name="c")) == "/mnt/data/x"


def test_path_parameters_render_as_plain_text() -> None:
    location = resolve_location(
        block(path="regions/${run_date}").source, LAKE, {"run_date": TypedValue("date", date(2026, 7, 30))}
    )

    assert location == "s3a://artio-orchestra-lake/landing/regions/2026-07-30"


def test_traversal_in_a_parameter_is_rejected() -> None:
    with pytest.raises(ParameterError, match="traversal"):
        resolve_location(
            block(path="regions/${env}").source, LAKE, {"env": TypedValue("string", "../../etc")}
        )


def test_traversal_in_the_declared_path_is_rejected() -> None:
    # The connection base is the boundary of what a connection may read.
    with pytest.raises(SemanticValidationError) as failure:
        resolve_location(block(path="regions/../../secrets").source, LAKE)

    assert failure.value.errors[0].code is ErrorCode.UNSUPPORTED_SOURCE_COMBINATION


# --- schema -----------------------------------------------------------------

def test_self_describing_formats_carry_no_schema() -> None:
    for file_format in ("parquet", "orc", "avro"):
        assert plan(file_format=file_format, columns=COLUMNS).schema is None


def test_csv_uses_the_declared_columns_as_its_schema() -> None:
    # Inferring would make the output schema depend on the day's rows.
    assert plan(file_format="csv", path="regions/*.csv", columns=COLUMNS).schema == (
        "`region_cd` string, `region_name` string, `legacy_code` int"
    )


def test_dropped_columns_stay_in_the_read_schema() -> None:
    # The file still contains them; omitting one would shift every later field.
    assert "legacy_code" in plan(file_format="csv", columns=COLUMNS).schema


def test_csv_without_columns_is_a_resolution_error() -> None:
    with pytest.raises(ResolutionError) as failure:
        plan(file_format="csv", columns=None)

    assert failure.value.errors[0].code is ErrorCode.SOURCE_SCHEMA_MISMATCH


@pytest.mark.parametrize("data_type", ["decimal(12,2)", "varchar(50)", "timestamp", "bigint"])
def test_supported_types_build_a_schema(data_type) -> None:
    ddl = build_schema_ddl(
        block(columns=[{"name": "c", "type": data_type, "keep": True}]).columns
    )

    assert ddl == "`c` {}".format(data_type)


@pytest.mark.parametrize("data_type", [
    "int, injected string",
    "string) COMMENT 'x' (",
    "array<int>",
])
def test_a_type_that_could_inject_a_column_is_rejected(data_type) -> None:
    # The type is pasted into a DDL string, so anything beyond a named type with
    # numeric parameters is refused rather than trusted to Spark's parser.
    with pytest.raises(ResolutionError):
        build_schema_ddl(block(columns=[{"name": "c", "type": data_type, "keep": True}]).columns)


def test_an_unquotable_column_name_is_rejected() -> None:
    with pytest.raises(ResolutionError):
        build_schema_ddl(block(columns=[{"name": "a`b", "type": "string", "keep": True}]).columns)


def test_every_bad_column_is_reported_together() -> None:
    columns = [
        {"name": "a", "type": "not a type!", "keep": True},
        {"name": "b", "type": "also bad!", "keep": True},
    ]

    with pytest.raises(ResolutionError) as failure:
        build_schema_ddl(block(columns=columns).columns)

    assert len(failure.value.errors) == 2


# --- options ----------------------------------------------------------------

def test_csv_options_reach_the_reader_as_strings() -> None:
    read = plan(file_format="csv", options={"header": True, "delimiter": ";"}, columns=COLUMNS)

    assert read.options == {"delimiter": ";", "header": "true"}


def test_an_unaudited_option_is_refused_before_the_read() -> None:
    with pytest.raises(SemanticValidationError) as failure:
        plan(file_format="csv", options={"inferSchema": True}, columns=COLUMNS)

    assert failure.value.errors[0].code is ErrorCode.UNSUPPORTED_READER_OPTION


# --- dispatch ---------------------------------------------------------------

def test_reader_passes_format_schema_and_location_to_spark() -> None:
    spark = FakeSpark(frame="frame")
    reader = FileSourceReader(spark, MappingConnectionResolver({"lake": LAKE}))

    frame = reader.read(block(file_format="csv", columns=COLUMNS), {})

    assert frame == "frame"
    assert spark.read.format_name == "csv"
    assert spark.read.location == "s3a://artio-orchestra-lake/landing/regions/*.parquet"
    assert "`region_cd` string" in spark.read.schema_ddl


def test_parquet_read_sets_no_schema() -> None:
    spark = FakeSpark()
    reader = FileSourceReader(spark, MappingConnectionResolver({"lake": LAKE}))

    reader.read(block(columns=COLUMNS), {})

    assert spark.read.schema_ddl is None


def test_mainframe_formats_are_not_read_natively() -> None:
    # A text fallback would produce mojibake; Cobrix arrives in row 32.
    spark = FakeSpark()
    reader = FileSourceReader(spark, MappingConnectionResolver({"lake": LAKE}))
    spec = block(file_format="ebcdic", layout={"kind": "copybook", "ref": "l.cpy"}, columns=COLUMNS)

    with pytest.raises(SemanticValidationError) as failure:
        reader.read(spec, {"l.cpy": b""})

    assert failure.value.errors[0].code is ErrorCode.UNSUPPORTED_SOURCE_COMBINATION


def test_native_formats_exclude_mainframe_formats() -> None:
    assert set(NATIVE_FORMATS) == set(FileFormat) - {FileFormat.EBCDIC, FileFormat.FIXED}


def test_unknown_connection_is_a_typed_runtime_error() -> None:
    reader = FileSourceReader(FakeSpark(), MappingConnectionResolver({}))

    with pytest.raises(RuntimeExecutionError) as failure:
        reader.read(block(columns=COLUMNS), {})

    assert failure.value.errors[0].code is ErrorCode.CONNECTION_UNAVAILABLE


def test_a_database_source_is_a_programming_error() -> None:
    spec = BlockSpec.parse({
        "name": "df_a",
        "source": {"kind": "jdbc", "connection": "c", "mode": "table", "table": "t"},
    })

    with pytest.raises(TypeError):
        FileSourceReader(FakeSpark(), MappingConnectionResolver({})).read(spec, {})


# --- against a real Spark session -------------------------------------------

def local_connection(root) -> MappingConnectionResolver:
    return MappingConnectionResolver({"lake": Connection(name="lake", url=str(root))})


def test_parquet_round_trip(spark, tmp_path) -> None:
    frame = spark.createDataFrame(
        [("us", "United States", 1), ("in", "India", 2)],
        "region_cd string, region_name string, legacy_code int",
    )
    frame.write.mode("overwrite").parquet(str(tmp_path / "regions"))
    reader = FileSourceReader(spark, local_connection(tmp_path))

    result = reader.read(block(path="regions", columns=COLUMNS), {})

    assert sorted(row.region_cd for row in result.collect()) == ["in", "us"]


def test_csv_is_read_with_the_declared_schema(spark, tmp_path) -> None:
    target = tmp_path / "regions.csv"
    target.write_text("region_cd,region_name,legacy_code\nus,United States,7\n")
    reader = FileSourceReader(spark, local_connection(tmp_path))
    spec = block(file_format="csv", path="regions.csv", options={"header": True}, columns=COLUMNS)

    result = reader.read(spec, {})

    assert [field.dataType.simpleString() for field in result.schema.fields] == [
        "string", "string", "int",
    ]
    assert result.collect()[0].legacy_code == 7


def test_a_csv_column_missing_from_the_file_is_null_not_a_shift(spark, tmp_path) -> None:
    # Reading positionally with a declared schema is what makes this stable.
    target = tmp_path / "short.csv"
    target.write_text("region_cd,region_name\nus,United States\n")
    reader = FileSourceReader(spark, local_connection(tmp_path))
    spec = block(file_format="csv", path="short.csv", options={"header": True}, columns=COLUMNS)

    row = reader.read(spec, {}).collect()[0]

    assert row.region_name == "United States"
    assert row.legacy_code is None


def test_a_missing_path_is_a_typed_runtime_error(spark, tmp_path) -> None:
    reader = FileSourceReader(spark, local_connection(tmp_path))

    with pytest.raises(RuntimeExecutionError):
        reader.read(block(path="does-not-exist", columns=COLUMNS), {})
