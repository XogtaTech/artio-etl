"""Row 16 check: source SQL is exactly one read-only statement.

The guard is conservative by design, so both directions are tested: a statement
it must accept, and every shape of write it must refuse.
"""

import pytest

from etl_engine.errors import ErrorCode, SemanticValidationError
from etl_engine.sources.sql import (
    read_only_errors,
    require_read_only,
    statements,
    strip_literals,
)

PATH = "/pipeline/blocks/0/source/sql"


def codes(sql: str):
    return [error.code for error in read_only_errors(sql, PATH)]


# --- accepted ---------------------------------------------------------------

@pytest.mark.parametrize("sql", [
    "SELECT id, name FROM customers",
    "select * from customers where updated_dt >= ${watermark}",
    "WITH recent AS (SELECT * FROM orders) SELECT * FROM recent",
    "SELECT id FROM t -- trailing comment",
    "SELECT id FROM t;",
    "SELECT /* inline */ id FROM t",
    "SELECT replace(name, 'a', 'b') AS name FROM t",
    "SELECT update_ts, deleted_flag FROM t",
    "SELECT status FROM t WHERE status = 'DELETE ME'",
])
def test_read_only_statements_are_accepted(sql) -> None:
    assert read_only_errors(sql, PATH) == ()


def test_multiline_statement_with_newlines_is_accepted() -> None:
    sql = "SELECT a,\n       b\n  FROM t\n WHERE b IS NOT NULL\n"

    assert read_only_errors(sql, PATH) == ()


# --- refused ----------------------------------------------------------------

@pytest.mark.parametrize("sql", [
    "DELETE FROM customers",
    "UPDATE customers SET name = 'x'",
    "INSERT INTO customers VALUES (1)",
    "DROP TABLE customers",
    "TRUNCATE TABLE customers",
    "MERGE INTO t USING s ON t.id = s.id",
    "CREATE TABLE t AS SELECT 1",
    "CALL some_procedure()",
    "GRANT SELECT ON t TO analyst",
    "USE warehouse",
])
def test_writes_are_refused(sql) -> None:
    assert ErrorCode.SQL_NOT_READ_ONLY in codes(sql)


def test_statement_stacking_is_refused() -> None:
    # The classic injection shape: a read followed by a write.
    errors = read_only_errors("SELECT 1; DROP TABLE customers", PATH)

    assert [error.code for error in errors] == [ErrorCode.SQL_NOT_READ_ONLY]
    assert errors[0].details["statements"] == 2


def test_a_write_hidden_after_a_comment_is_refused() -> None:
    assert codes("SELECT 1 -- ok\n; DELETE FROM t") != []


def test_select_into_is_refused() -> None:
    # SELECT ... INTO materialises a table in several dialects.
    assert codes("SELECT * INTO staging FROM customers") != []


def test_session_state_change_is_refused() -> None:
    assert codes("SET spark.sql.shuffle.partitions = 1") != []


def test_empty_statement_is_refused() -> None:
    assert codes("   -- nothing here\n") != []


@pytest.mark.parametrize("sql", ["SELECT 'unterminated FROM t", "SELECT 1 /* unterminated"])
def test_unscannable_sql_is_refused(sql) -> None:
    errors = read_only_errors(sql, PATH)

    assert [error.code for error in errors] == [ErrorCode.SQL_NOT_READ_ONLY]
    assert "could not be scanned" in errors[0].message


def test_error_points_at_the_sql_field() -> None:
    assert read_only_errors("DELETE FROM t", PATH)[0].path == PATH


def test_require_read_only_raises() -> None:
    with pytest.raises(SemanticValidationError):
        require_read_only("DROP TABLE t", PATH)

    require_read_only("SELECT 1", PATH)


# --- lexing -----------------------------------------------------------------

def test_literals_are_blanked_not_deleted() -> None:
    # Deleting would fuse tokens: a'x'b must not become the single word ab.
    assert "ab" not in strip_literals("a'x'b")


@pytest.mark.parametrize("sql,expected", [
    ("SELECT 'it''s' FROM t", 1),
    (r"SELECT 'back\'slash' FROM t", 1),
    ('SELECT "quoted;identifier" FROM t', 1),
    ("SELECT '; DROP TABLE t;' FROM t", 1),
])
def test_separators_inside_literals_do_not_split(sql, expected) -> None:
    assert len(statements(sql)) == expected


def test_comments_are_removed() -> None:
    assert "secret" not in strip_literals("SELECT 1 -- secret\nFROM t")
