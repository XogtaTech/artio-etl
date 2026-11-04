"""Read-only SQL guard for database sources (blueprint §3.2).

A source in `mode: "sql"` must contain exactly one read-only statement. The
schema can only say "a non-empty string", so the check lives here and runs in
the semantic stage — before a driver is started, and long before a statement
could reach a production database.

The guard is a lexer, not a parser. It removes comments and string literals,
then reasons about what is left. That is deliberate: a full SQL grammar would be
dialect-specific and would still need this same conservative answer. Anything it
cannot prove is read-only is rejected, so a false positive costs an author one
rewrite while a false negative costs a truncated table.

Nothing here imports Spark.
"""

from __future__ import annotations

import re
from typing import List, Sequence, Tuple

from etl_engine.errors import (
    ErrorCode,
    SemanticValidationError,
    ValidationError,
)

#: A read-only statement starts with one of these.
READ_ONLY_STARTS = frozenset({"SELECT", "WITH", "TABLE", "VALUES", "FROM"})

#: Keywords that write, execute, or change session state. Matched as whole
#: words outside string literals. `INTO` is included because `SELECT ... INTO`
#: materialises a table in several dialects. `REPLACE` is deliberately absent:
#: it is a common string function, and `CREATE OR REPLACE` is already caught by
#: `CREATE`.
FORBIDDEN_KEYWORDS = frozenset({
    "ADD", "ALTER", "ANALYZE", "CACHE", "CALL", "COMMENT", "COPY", "CREATE",
    "DELETE", "DROP", "EXEC", "EXECUTE", "GRANT", "INSERT", "INTO", "LOAD",
    "LOCK", "MERGE", "MSCK", "OPTIMIZE", "OVERWRITE", "REFRESH",
    "RESET", "REVOKE", "SET", "TRUNCATE", "UNCACHE", "UPDATE", "UPSERT",
    "USE", "VACUUM",
})

WORD = re.compile(r"[A-Za-z_][A-Za-z_0-9]*")

_LINE_COMMENT = "--"
_BLOCK_COMMENT_OPEN = "/*"
_BLOCK_COMMENT_CLOSE = "*/"
_QUOTES = {"'", '"', "`"}


class SqlLexError(ValueError):
    """The statement could not be scanned — unterminated quote or comment."""


def strip_literals(sql: str) -> str:
    """Return `sql` with comments removed and every quoted run blanked out.

    Blanking rather than deleting keeps token boundaries intact, so
    `a'x'b` cannot become the single word `ab`.
    """
    out: List[str] = []
    index = 0
    length = len(sql)
    while index < length:
        char = sql[index]
        pair = sql[index:index + 2]
        if pair == _LINE_COMMENT:
            end = sql.find("\n", index)
            index = length if end == -1 else end
            continue
        if pair == _BLOCK_COMMENT_OPEN:
            end = sql.find(_BLOCK_COMMENT_CLOSE, index + 2)
            if end == -1:
                raise SqlLexError("unterminated block comment")
            index = end + 2
            continue
        if char in _QUOTES:
            index = _skip_quoted(sql, index, char)
            out.append(" ")
            continue
        out.append(char)
        index += 1
    return "".join(out)


def _skip_quoted(sql: str, start: int, quote: str) -> int:
    """Return the index just past a quoted run beginning at `start`."""
    index = start + 1
    length = len(sql)
    while index < length:
        char = sql[index]
        if char == "\\" and quote == "'":
            # Spark honours backslash escapes inside single quotes by default.
            index += 2
            continue
        if char == quote:
            if index + 1 < length and sql[index + 1] == quote:
                index += 2  # doubled quote is an escaped quote, not a close
                continue
            return index + 1
        index += 1
    raise SqlLexError("unterminated {} quoted literal".format(quote))


def statements(sql: str) -> Tuple[str, ...]:
    """Split on statement separators that sit outside literals and comments."""
    code = strip_literals(sql)
    return tuple(part.strip() for part in code.split(";") if part.strip())


def read_only_errors(sql: str, path: str) -> Tuple[ValidationError, ...]:
    """Report every reason `sql` is not exactly one read-only statement."""
    def error(message: str, **details) -> ValidationError:
        return ValidationError(ErrorCode.SQL_NOT_READ_ONLY, path, message, details)

    try:
        parts = statements(sql)
    except SqlLexError as failure:
        return (error("Source SQL could not be scanned: {}.".format(failure)),)

    if not parts:
        return (error("Source SQL contains no statement."),)
    if len(parts) > 1:
        return (
            error(
                "Source SQL must contain exactly one statement; found {}.".format(len(parts)),
                statements=len(parts),
            ),
        )

    errors: List[ValidationError] = []
    words = [match.group(0).upper() for match in WORD.finditer(parts[0])]
    if not words or words[0] not in READ_ONLY_STARTS:
        errors.append(error(
            "Source SQL must start with one of {}; found {!r}.".format(
                ", ".join(sorted(READ_ONLY_STARTS)), words[0] if words else "",
            ),
            keyword=words[0] if words else "",
        ))
    for keyword in sorted({word for word in words if word in FORBIDDEN_KEYWORDS}):
        errors.append(error(
            "Source SQL must be read-only; {!r} is not allowed.".format(keyword),
            keyword=keyword,
        ))
    return tuple(errors)


def require_read_only(sql: str, path: str) -> None:
    """Raise if `sql` is anything other than one read-only statement."""
    errors: Sequence[ValidationError] = read_only_errors(sql, path)
    if errors:
        raise SemanticValidationError(errors)
