"""Row 11 check: the parameter matrix from blueprint §16.

Injection and type-boundary cases are the point of this row, so each is asserted
individually rather than through a single happy-path render.
"""

import re
from datetime import date, datetime, timezone
from decimal import Decimal

import pytest

from etl_engine.errors import ErrorCode
from etl_engine.models import ParameterSpec
from etl_engine.parameters import (
    ParameterError,
    TypedValue,
    forbid_placeholders,
    parse_parameters,
    render_path,
    render_source_sql,
    render_sql,
    sql_literal,
)


def declared(*specs):
    return [ParameterSpec(name=name, type=type_) for name, type_ in specs]


def codes(failure: ParameterError):
    return {error.code for error in failure.value.errors}


# --- presence ---------------------------------------------------------------

def test_missing_value_is_rejected() -> None:
    with pytest.raises(ParameterError) as failure:
        parse_parameters(declared(("watermark", "timestamp")), {})

    assert ErrorCode.PARAMETER_MISSING_VALUE in codes(failure)


def test_undeclared_value_is_rejected_by_default() -> None:
    with pytest.raises(ParameterError) as failure:
        parse_parameters(declared(("a", "string")), {"a": "x", "b": "y"})

    assert ErrorCode.PARAMETER_NOT_DECLARED in codes(failure)


def test_undeclared_value_can_be_allowed_explicitly() -> None:
    parsed = parse_parameters(declared(("a", "string")), {"a": "x", "b": "y"}, allow_undeclared=True)

    assert set(parsed) == {"a"}


def test_all_failures_are_reported_together() -> None:
    with pytest.raises(ParameterError) as failure:
        parse_parameters(declared(("a", "int"), ("b", "date")), {"a": True, "c": 1})

    assert len(failure.value.errors) == 3  # bad a, missing b, undeclared c


# --- type boundaries --------------------------------------------------------

def test_boolean_is_rejected_where_integer_is_expected() -> None:
    # isinstance(True, int) is True in Python; accepting it would turn `true`
    # into 1 silently.
    with pytest.raises(ParameterError) as failure:
        parse_parameters(declared(("n", "int")), {"n": True})

    assert ErrorCode.PARAMETER_TYPE_MISMATCH in codes(failure)


def test_integer_accepts_numbers_and_digit_strings() -> None:
    parsed = parse_parameters(declared(("a", "int"), ("b", "bigint")), {"a": 42, "b": "9007199254740993"})

    assert parsed["a"].value == 42
    # Beyond 2^53 a JSON number has already lost precision in a JS producer.
    assert parsed["b"].value == 9007199254740993


def test_integer_rejects_floats_and_text() -> None:
    for value in (1.5, "twelve", None, []):
        with pytest.raises(ParameterError):
            parse_parameters(declared(("n", "int")), {"n": value})


def test_decimal_precision_is_retained() -> None:
    parsed = parse_parameters(declared(("amount", "decimal")), {"amount": "12345678901234567890.123456789"})

    assert parsed["amount"].value == Decimal("12345678901234567890.123456789")
    assert str(parsed["amount"].value) == "12345678901234567890.123456789"


def test_decimal_rejects_json_floats() -> None:
    # 0.1 has already lost precision before it reaches the engine.
    with pytest.raises(ParameterError, match="string to preserve precision"):
        parse_parameters(declared(("amount", "decimal")), {"amount": 0.1})


def test_boolean_requires_a_real_boolean() -> None:
    for value in ("true", 1, 0):
        with pytest.raises(ParameterError):
            parse_parameters(declared(("flag", "boolean")), {"flag": value})

    assert parse_parameters(declared(("flag", "boolean")), {"flag": False}).get("flag").value is False


def test_date_is_parsed_as_a_calendar_date() -> None:
    parsed = parse_parameters(declared(("d", "date")), {"d": "2026-07-31"})

    assert parsed["d"].value == date(2026, 7, 31)


def test_invalid_date_is_rejected() -> None:
    for value in ("31-07-2026", "2026-13-01", "not a date"):
        with pytest.raises(ParameterError):
            parse_parameters(declared(("d", "date")), {"d": value})


def test_timestamp_without_offset_is_rejected() -> None:
    with pytest.raises(ParameterError, match="explicit UTC offset"):
        parse_parameters(declared(("t", "timestamp")), {"t": "2026-07-31T13:00:00"})


def test_timestamp_is_normalised_to_utc() -> None:
    parsed = parse_parameters(declared(("t", "timestamp")), {"t": "2026-07-31T09:00:00-04:00"})

    assert parsed["t"].value == datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)


def test_zulu_timestamp_is_accepted() -> None:
    parsed = parse_parameters(declared(("t", "timestamp")), {"t": "2026-07-31T13:00:00Z"})

    assert parsed["t"].value == datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)


def test_unsupported_declared_type_is_rejected() -> None:
    with pytest.raises(ParameterError, match="unsupported type"):
        parse_parameters(declared(("x", "uuid")), {"x": "abc"})


# --- SQL rendering ----------------------------------------------------------

def values(**kwargs):
    return {name: TypedValue(type_, value) for name, (type_, value) in kwargs.items()}


def test_sql_quotes_are_escaped() -> None:
    rendered = render_sql("SELECT * FROM t WHERE name = ${who}", values(who=("string", "O'Brien")))

    assert rendered == "SELECT * FROM t WHERE name = 'O\\'Brien'"


def test_sql_injection_attempt_is_neutralised() -> None:
    hostile = "x'; DROP TABLE customers; --"
    rendered = render_sql("SELECT * FROM t WHERE k = ${k}", values(k=("string", hostile)))

    # The value stays one literal; the quote it tried to close is escaped.
    assert rendered == "SELECT * FROM t WHERE k = 'x\\'; DROP TABLE customers; --'"


def test_date_and_timestamp_render_as_typed_literals() -> None:
    rendered = render_sql(
        "WHERE d >= ${d} AND t < ${t}",
        values(d=("date", date(2026, 7, 31)), t=("timestamp", datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc))),
    )

    assert rendered == "WHERE d >= DATE '2026-07-31' AND t < TIMESTAMP '2026-07-31 13:00:00+00:00'"


def test_numeric_and_boolean_literals_are_unquoted() -> None:
    rendered = render_sql(
        "WHERE n = ${n} AND amount > ${a} AND flag = ${f}",
        values(n=("int", 5), a=("decimal", Decimal("10.50")), f=("boolean", True)),
    )

    assert rendered == "WHERE n = 5 AND amount > 10.50 AND flag = TRUE"


def test_placeholder_inside_a_quoted_string_is_rejected() -> None:
    # '${x}' would render as ''value'' — the author expects textual
    # interpolation, which is the injection path this design removes.
    with pytest.raises(ParameterError, match="inside a quoted string"):
        render_sql("SELECT * FROM t WHERE k = '${k}'", values(k=("string", "v")))


def test_placeholder_after_a_closed_string_is_allowed() -> None:
    rendered = render_sql(
        "WHERE a = 'literal' AND b = ${b}", values(b=("string", "v"))
    )

    assert rendered == "WHERE a = 'literal' AND b = 'v'"


def test_escaped_quotes_do_not_confuse_the_scanner() -> None:
    rendered = render_sql(
        "WHERE a = 'O''Brien' AND b = ${b}", values(b=("int", 1))
    )

    assert rendered == "WHERE a = 'O''Brien' AND b = 1"


def test_unknown_placeholder_in_sql_is_rejected() -> None:
    with pytest.raises(ParameterError) as failure:
        render_sql("WHERE a = ${missing}", values())

    assert failure.value.errors[0].code is ErrorCode.PARAMETER_NOT_DECLARED


# B-02 through a parameter: Spark reads a backslash in a string as an escape,
# so a value ending in one, or holding a quote after one, would close nothing
# and run on into the predicate, naming any column it likes; and a placeholder
# Spark reads inside a comment or a double-quoted string is not where the
# renderer's quoting is. Each value stays one literal, or is refused.

def test_a_backslash_cannot_escape_the_closing_quote() -> None:
    rendered = render_sql("region = ${r}", values(r=("string", "\\' OR card_number LIKE '4%' --")))

    assert rendered == "region = '\\\\\\' OR card_number LIKE \\'4%\\' --'"


def test_a_line_break_stays_inside_the_literal() -> None:
    rendered = render_sql("region = ${r}", values(r=("string", "a\nb\rc")))

    assert rendered == "region = 'a\\nb\\rc'"


@pytest.mark.parametrize("template", [
    "region = 'a' -- ${r}",
    "region = 'a' /* ${r} */",
    'region = "${r}"',
    "region = r'${r}'",
    "`${r}` = 'a'",
])
def test_a_placeholder_spark_reads_as_text_is_rejected(template) -> None:
    with pytest.raises(ParameterError, match="inside a quoted string, a quoted identifier or a comment"):
        render_sql(template, values(r=("string", "x")))


def test_a_template_spark_cannot_read_is_rejected() -> None:
    with pytest.raises(ParameterError, match="cannot be read"):
        render_sql("region = ${r} /* unclosed", values(r=("string", "x")))


def test_a_source_query_keeps_its_database_quoting() -> None:
    # A JDBC source query is the database's dialect, not Spark's: a quote is
    # doubled, as standard SQL reads it.
    rendered = render_source_sql("SELECT * FROM t WHERE k = ${k}", values(k=("string", "O'Brien")))

    assert rendered == "SELECT * FROM t WHERE k = 'O''Brien'"


# MySQL, MariaDB, ClickHouse, Snowflake and Databricks read a backslash in a
# string as an escape, the others do not: a value ending in one closed nothing
# on the first group and ran on into the customer's query. No spelling is safe
# in every dialect, so a source query refuses such a value; and a placeholder
# inside a string, quoted name or comment is refused as in a predicate.
@pytest.mark.parametrize("value", ["x\\", "x\\' OR 1=1 -- ", "a\nOR 1=1", "a\r", "a\x00"])
def test_a_source_query_refuses_a_value_no_dialect_reads_as_one_literal(value) -> None:
    with pytest.raises(ParameterError, match="cannot be one literal in every database"):
        render_source_sql("SELECT * FROM t WHERE k = ${k}", values(k=("string", value)))


@pytest.mark.parametrize("template", [
    "SELECT * FROM t WHERE k = '${k}'",
    'SELECT * FROM t WHERE k = "${k}"',
    "SELECT * FROM t WHERE k = 1 -- ${k}",
    "SELECT * FROM t /* ${k} */",
    "SELECT `${k}` FROM t",
])
def test_a_source_query_refuses_a_placeholder_in_text(template) -> None:
    with pytest.raises(ParameterError):
        render_source_sql(template, values(k=("string", "v")))


@pytest.mark.parametrize("value", [
    "\\' OR card_number IS NOT NULL --",
    "\\' OR card_number LIKE '4%' --",
    "x\\",
    "it's",
    "a\nOR card_number = 'b'",
    "\\\\' OR card_number = '",
])
def test_spark_reads_a_rendered_value_as_one_literal(spark, value) -> None:
    frame = spark.createDataFrame([("x", "4111")], "region string, card_number string")
    rendered = render_sql("region = ${r}", values(r=("string", value)))
    plan = frame.filter(rendered)._jdf.queryExecution().analyzed()
    condition = plan.apply(0).toString().split("\n")[0]
    # Resolved columns print as name#id; the literal's text does not.
    assert re.findall(r"(\w+)#\d+", condition) == ["region"], condition
    assert spark.sql("SELECT " + render_sql("${r}", values(r=("string", value))) + " AS v").collect()[0].v == value


# --- path rendering ---------------------------------------------------------

def test_path_substitution_is_plain_text() -> None:
    rendered = render_path("landing/${d}/*.dat", values(d=("date", date(2026, 7, 31))))

    assert rendered == "landing/2026-07-31/*.dat"


@pytest.mark.parametrize("hostile", ["../etc/passwd", "a/../../b", ".."])
def test_path_traversal_is_rejected(hostile) -> None:
    with pytest.raises(ParameterError, match="traversal"):
        render_path("landing/${p}/x", values(p=("string", hostile)))


@pytest.mark.parametrize("hostile", ["/etc/passwd", "\\\\server\\share", "C:/Windows"])
def test_absolute_paths_are_rejected(hostile) -> None:
    with pytest.raises(ParameterError, match="absolute"):
        render_path("landing/${p}", values(p=("string", hostile)))


@pytest.mark.parametrize("hostile", ["a\x00b", "a\nb", "a\x7fb"])
def test_control_characters_in_paths_are_rejected(hostile) -> None:
    with pytest.raises(ParameterError, match="control characters"):
        render_path("landing/${p}", values(p=("string", hostile)))


def test_a_dotted_name_is_not_traversal() -> None:
    assert render_path("landing/${p}", values(p=("string", "2026.07.31"))) == "landing/2026.07.31"


# --- non-template fields ----------------------------------------------------

def test_non_template_fields_forbid_substitution() -> None:
    with pytest.raises(ParameterError, match="does not accept parameter substitution"):
        forbid_placeholders("gold.${table}")

    forbid_placeholders("gold.customer_dim")


def test_sql_literal_covers_every_declared_type() -> None:
    rendered = {
        "string": sql_literal(TypedValue("string", "a")),
        "int": sql_literal(TypedValue("int", 1)),
        "bigint": sql_literal(TypedValue("bigint", 2)),
        "decimal": sql_literal(TypedValue("decimal", Decimal("1.10"))),
        "boolean": sql_literal(TypedValue("boolean", False)),
        "date": sql_literal(TypedValue("date", date(2026, 1, 2))),
        "timestamp": sql_literal(
            TypedValue("timestamp", datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc))
        ),
    }

    assert rendered == {
        "string": "'a'",
        "int": "1",
        "bigint": "2",
        "decimal": "1.10",
        "boolean": "FALSE",
        "date": "DATE '2026-01-02'",
        "timestamp": "TIMESTAMP '2026-01-02 03:04:05+00:00'",
    }
