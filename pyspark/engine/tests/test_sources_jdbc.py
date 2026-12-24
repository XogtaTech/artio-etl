"""Row 16 check: JDBC option building and credential containment.

Option building is a pure function, so the rules are tested without a JVM or a
database. The reader class is exercised through a fake session that records what
Spark would have been asked for.
"""

from datetime import date

import pytest

from etl_engine.errors import (
    ErrorCode,
    RuntimeExecutionError,
    SemanticValidationError,
)
from etl_engine.models import BlockSpec
from etl_engine.parameters import ParameterError, TypedValue
from etl_engine.sources.jdbc import (
    Connection,
    JdbcSourceReader,
    MappingConnectionResolver,
    build_read_options,
    redacted_options,
)

CONNECTION = Connection(
    name="oracle_crm",
    url="jdbc:oracle:thin:@crm-prod:1521/CRM",
    driver="oracle.jdbc.OracleDriver",
    properties={"user": "etl_reader", "password": "hunter2"},
)


def table_source(table="CRM.CUSTOMERS", options=None, kind="jdbc"):
    source = {"kind": kind, "connection": "oracle_crm", "mode": "table", "table": table}
    if options:
        source["options"] = options
    return BlockSpec.parse({"name": "df_customers", "source": source})


def sql_source(sql, options=None):
    source = {"kind": "jdbc", "connection": "oracle_crm", "mode": "sql", "sql": sql}
    if options:
        source["options"] = options
    return BlockSpec.parse({"name": "df_customers", "source": source})


class FakeReader:
    def __init__(self, frame) -> None:
        self.frame = frame
        self.format_name = None
        self.captured = None

    def format(self, name):
        self.format_name = name
        return self

    def options(self, **options):
        self.captured = options
        return self

    def load(self):
        return self.frame


class FakeSpark:
    def __init__(self, frame="dataframe") -> None:
        self.read = FakeReader(frame)


class FailingReader(FakeReader):
    def load(self):
        raise RuntimeError(
            "ORA-01017: invalid credential for jdbc:oracle:thin:@crm-prod:1521/CRM user etl_reader/hunter2"
        )


# --- option building --------------------------------------------------------

def test_table_mode_sets_dbtable() -> None:
    options = build_read_options(table_source().source, CONNECTION)

    assert options["dbtable"] == "CRM.CUSTOMERS"
    assert "query" not in options


@pytest.mark.parametrize("table", [
    "customers,secrets",
    "CRM.CUSTOMERS,CRM.SECRETS",
    "CUSTOMERS/**/JOIN/**/SECRETS/**/ON/**/1=1",
    "CUSTOMERS/*",
    "CUSTOMERS--",
    "CUSTOMERS WHERE 1=1",
    "(SELECT * FROM SECRETS) s",
    "a.b.c.d",
    '"CUSTOMERS',
    '""',
    "CUSTOMERS\x00",
])
def test_a_table_name_that_is_sql_is_refused(table) -> None:
    # Spark writes dbtable into SELECT ... FROM <dbtable> WHERE ...: a comma or
    # a comment there is a second table joined in, or the pushed WHERE gone.
    with pytest.raises(SemanticValidationError) as caught:
        build_read_options(table_source(table=table).source, CONNECTION)
    assert caught.value.errors[0].code is ErrorCode.UNSUPPORTED_SOURCE_COMBINATION


@pytest.mark.parametrize("url, table, expected", [
    ("jdbc:oracle:thin:@h:1521/S", "CRM.CUSTOMERS", "CRM.CUSTOMERS"),
    ("jdbc:postgresql://h/db", 'sales."Order Items"', 'sales."Order Items"'),
    ("jdbc:postgresql://h/db", '"we""ird".t', '"we""ird".t'),
    ("jdbc:mysql://h/db", "shop.`order items`", "shop.`order items`"),
    ("jdbc:sqlserver://h", "dbo.[Order Items]", "dbo.[Order Items]"),
    ("jdbc:sqlserver://h", 'dbo."a]b"', "dbo.[a]]b]"),
])
def test_a_quoted_table_part_is_requoted_per_dialect(url, table, expected) -> None:
    connection = Connection(name="c", url=url)
    assert build_read_options(table_source(table=table).source, connection)["dbtable"] == expected


def test_sql_mode_uses_query_not_dbtable() -> None:
    # dbtable wraps the statement in a subquery, which several drivers reject
    # for a statement carrying a CTE.
    options = build_read_options(sql_source("SELECT id FROM t").source, CONNECTION)

    assert options["query"] == "SELECT id FROM t"
    assert "dbtable" not in options


def test_connection_supplies_url_driver_and_properties() -> None:
    options = build_read_options(table_source().source, CONNECTION)

    assert options["url"] == CONNECTION.url
    assert options["driver"] == CONNECTION.driver
    assert options["password"] == "hunter2"


def test_driver_is_omitted_when_the_connection_does_not_set_one() -> None:
    connection = Connection(name="c", url="jdbc:postgresql://h/db")

    assert "driver" not in build_read_options(table_source().source, connection)


def test_odbc_kind_reads_through_the_same_path() -> None:
    # The connection registry decides the transport; the engine speaks JDBC.
    options = build_read_options(table_source(kind="odbc").source, CONNECTION)

    assert options["dbtable"] == "CRM.CUSTOMERS"


def test_allowed_options_reach_spark_as_strings() -> None:
    options = build_read_options(
        table_source(options={"fetchsize": 5000, "pushDownPredicate": True}).source, CONNECTION
    )

    assert options["fetchsize"] == "5000"
    assert options["pushDownPredicate"] == "true"


def test_a_pipeline_option_cannot_override_the_connection() -> None:
    # url is refused as an option, so a pipeline cannot redirect the read.
    with pytest.raises(SemanticValidationError) as failure:
        build_read_options(table_source(options={"url": "jdbc:evil://host/db"}).source, CONNECTION)

    assert failure.value.errors[0].code is ErrorCode.UNSUPPORTED_READER_OPTION


def test_non_read_only_sql_fails_before_a_connection_is_used() -> None:
    with pytest.raises(SemanticValidationError) as failure:
        build_read_options(sql_source("DELETE FROM customers").source, CONNECTION)

    assert failure.value.errors[0].code is ErrorCode.SQL_NOT_READ_ONLY


def test_option_and_sql_failures_are_reported_together() -> None:
    with pytest.raises(SemanticValidationError) as failure:
        build_read_options(
            sql_source("DROP TABLE t", options={"sessionInitStatement": "x"}).source, CONNECTION
        )

    codes = {error.code for error in failure.value.errors}
    assert codes == {ErrorCode.UNSUPPORTED_READER_OPTION, ErrorCode.SQL_NOT_READ_ONLY}


# --- parameters -------------------------------------------------------------

def test_sql_placeholders_render_as_escaped_literals() -> None:
    options = build_read_options(
        sql_source("SELECT id FROM t WHERE d >= ${since}").source,
        CONNECTION,
        {"since": TypedValue("date", date(2026, 7, 29))},
    )

    assert options["query"] == "SELECT id FROM t WHERE d >= DATE '2026-07-29'"


def test_a_table_name_is_not_a_template() -> None:
    # Substituting into an identifier is a blind string replace (blueprint §6.2).
    with pytest.raises(ParameterError, match="does not accept parameter substitution"):
        build_read_options(table_source(table="CRM.${env}_CUSTOMERS").source, CONNECTION)


# --- reading ----------------------------------------------------------------

def test_read_loads_through_the_jdbc_format() -> None:
    spark = FakeSpark(frame="frame")
    reader = JdbcSourceReader(spark, MappingConnectionResolver({"oracle_crm": CONNECTION}))

    frame = reader.read(table_source(), {})

    assert frame == "frame"
    assert spark.read.format_name == "jdbc"
    assert spark.read.captured["dbtable"] == "CRM.CUSTOMERS"


def test_unknown_connection_is_a_typed_runtime_error() -> None:
    reader = JdbcSourceReader(FakeSpark(), MappingConnectionResolver({}))

    with pytest.raises(RuntimeExecutionError) as failure:
        reader.read(table_source(), {})

    assert failure.value.errors[0].code is ErrorCode.CONNECTION_UNAVAILABLE


def test_a_driver_failure_is_typed_and_sanitised() -> None:
    spark = FakeSpark()
    spark.read = FailingReader("frame")
    reader = JdbcSourceReader(spark, MappingConnectionResolver({"oracle_crm": CONNECTION}))

    with pytest.raises(RuntimeExecutionError) as failure:
        reader.read(table_source(), {})

    message = failure.value.errors[0].message
    assert "hunter2" not in message
    assert CONNECTION.url not in message


def test_a_file_source_is_a_programming_error() -> None:
    block = BlockSpec.parse({
        "name": "df_f",
        "source": {"kind": "file", "connection": "c", "format": "parquet", "path": "p"},
    })
    reader = JdbcSourceReader(FakeSpark(), MappingConnectionResolver({}))

    with pytest.raises(TypeError):
        reader.read(block, {})


# --- secret containment -----------------------------------------------------

def test_connection_repr_hides_its_properties() -> None:
    # This object ends up in exception context; a driver that prints it must not
    # print the password with it.
    text = repr(CONNECTION)

    assert "hunter2" not in text and "etl_reader" not in text
    assert "oracle_crm" in text


def test_redacted_options_mask_credentials_and_url() -> None:
    masked = redacted_options(build_read_options(table_source().source, CONNECTION))

    assert masked["password"] == "***"
    assert masked["user"] == "***"
    assert masked["url"] == "***"
    assert masked["dbtable"] == "CRM.CUSTOMERS"


# --- the session's time zone -------------------------------------------------


def _options(url, properties=None):
    return build_read_options(
        table_source().source, Connection(name="c", url=url, driver=None, properties=properties or {})
    )


@pytest.mark.parametrize("scheme", ["mysql", "mariadb"])
def test_a_mysql_session_is_in_utc(scheme) -> None:
    # The server compares a TIMESTAMP with a filter's bound in the session's
    # zone, which is its own unless it is told: rows were left out.
    options = _options("jdbc:{}://db:3306/shop".format(scheme))

    assert options["sessionInitStatement"] == "SET time_zone = '+00:00'"
    assert options.get("serverTimezone") == ("UTC" if scheme == "mysql" else None)


@pytest.mark.parametrize("url,properties", [
    ("jdbc:mysql://db:3306/shop?connectionTimeZone=Asia/Kolkata", {}),
    ("jdbc:mysql://db:3306/shop", {"serverTimezone": "Asia/Kolkata"}),
    ("jdbc:postgresql://db:5432/shop", {}),
])
def test_a_stated_zone_and_other_databases_are_left_alone(url, properties) -> None:
    options = _options(url, properties)

    assert "sessionInitStatement" not in options
    assert options.get("serverTimezone") == properties.get("serverTimezone")
