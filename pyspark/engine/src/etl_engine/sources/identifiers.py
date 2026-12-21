"""The identifier grammar for a database table a pipeline names.

Spark writes a JDBC ``dbtable`` into ``SELECT ... FROM <dbtable> WHERE ...``,
so whatever the table name holds becomes SQL. A name is ``table``,
``schema.table`` or ``catalog.schema.table``; each part is a plain identifier
(a letter or underscore, then letters, digits, underscores or dollar signs),
written bare so the database folds its case the way it always has, or one
quoted the way the dialect quotes, re-quoted on output in the dialect's own
style with an embedded closing quote doubled. Anything else — a comma, a
comment, an operator, a fourth part, a control character — is refused.
"""

from typing import List, Optional, Sequence, Tuple

MAX_PARTS = 3


def quotes_for(url: str) -> Sequence[Tuple[str, str]]:
    """The (open, close) pairs a JDBC URL's dialect accepts, output style first."""
    lowered = url.lower()
    if lowered.startswith(("jdbc:mysql:", "jdbc:mariadb:", "jdbc:databricks:",
                           "jdbc:spark:", "jdbc:hive2:")):
        return (("`", "`"),)
    if lowered.startswith(("jdbc:clickhouse:", "jdbc:ch:")):
        return (("`", "`"), ('"', '"'))
    if lowered.startswith(("jdbc:sqlserver:", "jdbc:jtds:")):
        return (("[", "]"), ('"', '"'))
    return (('"', '"'),)


def _plain(char: str, first: bool) -> bool:
    if char == "_" or char.isalpha():
        return True
    return not first and (char == "$" or char.isdigit())


def qualified_table(url: str, name: str) -> Optional[str]:
    """The name as it goes into the statement, or None outside the grammar."""
    quotes = quotes_for(url)
    out_open, out_close = quotes[0]
    text = name.strip()
    parts: List[str] = []
    i = 0
    while True:
        if len(parts) == MAX_PARTS or i >= len(text):
            return None
        pair = next((q for q in quotes if text[i] == q[0]), None)
        if pair is not None:
            i += 1
            body = []
            closed = False
            while i < len(text):
                char = text[i]
                if char == pair[1]:
                    if i + 1 < len(text) and text[i + 1] == pair[1]:
                        body.append(char)
                        i += 2
                        continue
                    i += 1
                    closed = True
                    break
                if not char.isprintable():
                    return None
                body.append(char)
                i += 1
            value = "".join(body)
            if not closed or not value.strip():
                return None
            parts.append(out_open + value.replace(out_close, out_close + out_close) + out_close)
        else:
            start = i
            while i < len(text) and _plain(text[i], i == start):
                i += 1
            if i == start:
                return None
            parts.append(text[start:i])
        if i == len(text):
            return ".".join(parts)
        if text[i] != ".":
            return None
        i += 1
