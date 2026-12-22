"""Spark SQL's lexer, as far as deciding which names a predicate reads.

A filter, HAVING or quality rule reaches Spark as text (``DataFrame.filter``,
``F.expr``), and Spark's lexer decides what in it is a column: so must every
check that asks which columns a predicate reads (egress, the block filter
rules). A regular expression that strips what looks like a string literal
pairs quotes differently from the lexer as soon as a quote sits in a comment,
a double-quoted string, a raw string or a backquoted identifier, and the
column after it disappears from the check while Spark still evaluates it.

This module reads text the way Spark's SqlBaseLexer does (3.5 and 4.x):

* ``-- ...`` to the end of the line (a backslash before the newline carries
  the comment on), and ``/* ... */`` nested;
* ``'...'`` and ``"..."`` with backslash escapes, and the raw ``r'...'`` /
  ``r"..."`` without them;
* ```...``` identifiers, a doubled backquote standing for one;
* words of letters, digits and underscores.

``column_names`` errs towards a use. Every word and backquoted identifier
counts, and so does the text of a double-quoted string, which
``spark.sql.ansi.doubleQuotedIdentifiers`` reads as an identifier. What Spark
can resolve to a column without spelling its name, or what the lexer here does
not model, is refused as ``Unreadable`` rather than guessed at: an unterminated
string or comment, a hint, a star (``hash(*)``, ``t.*``) and the
``IDENTIFIER('name')`` clause.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import List, Optional

WORD = "word"
STRING = "string"  # '...' or r'...'
DOUBLE = "double"  # "..." or r"...": a string, or an identifier under ANSI double-quoted identifiers
QUOTED = "quoted"  # `...`
COMMENT = "comment"
OPEN, CLOSE, COMMA, DOT, STAR, OTHER = "(", ")", ",", ".", "*", "other"

#: A run parameter's placeholder, as parameters.PLACEHOLDER spells it.
PLACEHOLDER = re.compile(r"\$\{([^}]*)\}")

_WORD_CHAR = re.compile(r"\w")

#: Words after which a ``*`` is not a multiplication: ``SELECT *``, ``WHEN *``.
_NOT_OPERANDS = frozenset((
    "select", "distinct", "all", "and", "or", "not", "case", "when", "then", "else", "in", "is", "like",
    "ilike", "rlike", "regexp", "between", "by", "on", "where", "having", "as", "from", "exists", "any", "some",
    "escape", "over", "partition", "order", "return",
))


class Unreadable(ValueError):
    """Text this lexer cannot read as Spark would, or a construct that can
    reach a column without spelling its name."""


@dataclass(frozen=True)
class Token:
    kind: str
    text: str
    start: int
    end: int
    #: The decoded name of a backquoted identifier, or the body of a string.
    value: str = ""


def tokenize(text: str) -> List[Token]:
    """Spark's tokens of text, comments included. Raises Unreadable on an
    unterminated string, identifier or comment, and on a hint."""
    out: List[Token] = []
    i, n = 0, len(text)
    while i < n:
        c = text[i]
        if c.isspace():
            i += 1
        elif text.startswith("--", i):
            j = i + 2
            while j < n and text[j] not in "\r\n":
                j += 2 if text.startswith("\\\n", j) else 1
            out.append(Token(COMMENT, text[i:j], i, j))
            i = j
        elif text.startswith("/*", i):
            if text.startswith("/*+", i):
                raise Unreadable("a hint (/*+) at offset {}".format(i))
            depth, j = 1, i + 2
            while j < n and depth:
                if text.startswith("/*", j):
                    if text.startswith("/*+", j):
                        raise Unreadable("a hint (/*+) at offset {}".format(j))
                    depth, j = depth + 1, j + 2
                elif text.startswith("*/", j):
                    depth, j = depth - 1, j + 2
                else:
                    j += 1
            if depth:
                raise Unreadable("an unterminated comment at offset {}".format(i))
            out.append(Token(COMMENT, text[i:j], i, j))
            i = j
        elif c in "'\"" or (c in "rR" and i + 1 < n and text[i + 1] in "'\"" and not _continues_word(text, i)):
            raw = c in "rR"
            q = text[i + 1] if raw else c
            j = i + (2 if raw else 1)
            body: List[str] = []
            while True:
                if j >= n:
                    raise Unreadable("an unterminated string at offset {}".format(i))
                if text[j] == "\\" and not raw:
                    body.append(text[j:j + 2])
                    j += 2
                    continue
                if text[j] == q:
                    break
                body.append(text[j])
                j += 1
            out.append(Token(STRING if q == "'" else DOUBLE, text[i:j + 1], i, j + 1, "".join(body)))
            i = j + 1
        elif c == "`":
            j = i + 1
            name: List[str] = []
            while True:
                if j >= n:
                    raise Unreadable("an unterminated quoted identifier at offset {}".format(i))
                if text[j] == "`":
                    if text.startswith("``", j):
                        name.append("`")
                        j += 2
                        continue
                    break
                name.append(text[j])
                j += 1
            out.append(Token(QUOTED, text[i:j + 1], i, j + 1, "".join(name)))
            i = j + 1
        elif _WORD_CHAR.match(c):
            j = i + 1
            while j < n and _WORD_CHAR.match(text[j]):
                j += 1
            out.append(Token(WORD, text[i:j], i, j, text[i:j]))
            i = j
        else:
            kind = c if c in (OPEN, CLOSE, COMMA, DOT, STAR) else OTHER
            out.append(Token(kind, c, i, i + 1))
            i += 1
    return out


def _continues_word(text: str, i: int) -> bool:
    return i > 0 and bool(_WORD_CHAR.match(text[i - 1]))


def _operand_end(token: Optional[Token]) -> bool:
    if token is None:
        return False
    if token.kind == WORD:
        return token.text.lower() not in _NOT_OPERANDS
    return token.kind in (STRING, DOUBLE, QUOTED, CLOSE) or token.text == "]"


def _operand_start(token: Optional[Token]) -> bool:
    if token is None:
        return False
    if token.kind == WORD:
        return token.text.lower() != "from"
    return token.kind in (STRING, DOUBLE, QUOTED, OPEN) or token.text in ("-", "+", "~")


def column_names(text: str) -> List[str]:
    """Every name Spark may read as a column in text, in order, each once
    (compared without case). Placeholders are read as the literals they render
    to. Raises Unreadable (see the module)."""
    tokens = [t for t in tokenize(PLACEHOLDER.sub("NULL", text)) if t.kind != COMMENT]
    out: List[str] = []
    seen = set()
    for k, token in enumerate(tokens):
        before = tokens[k - 1] if k else None
        after = tokens[k + 1] if k + 1 < len(tokens) else None
        if token.kind == STAR and not (_operand_end(before) and _operand_start(after)):
            raise Unreadable("a star at offset {}, which reads every column".format(token.start))
        if token.kind == WORD and token.text.lower() == "identifier" and after is not None and after.kind == OPEN:
            raise Unreadable("an IDENTIFIER clause at offset {}, which names a column by a string".format(token.start))
        if token.kind in (WORD, QUOTED, DOUBLE):
            name = token.value
            if name and name.lower() not in seen:
                seen.add(name.lower())
                out.append(name)
    return out


def quoted_placeholder(template: str) -> Optional[str]:
    """The first placeholder of template that Spark would read inside a
    string, a quoted identifier or a comment, or None. Raises Unreadable when
    the template cannot be read."""
    marks = {}

    def mark(match: "re.Match[str]") -> str:
        key = "__artio_placeholder_{}__".format(len(marks))
        marks[key] = match.group(0)
        return key

    marked = PLACEHOLDER.sub(mark, template)
    for token in tokenize(marked):
        if token.kind == WORD:
            continue
        for key, placeholder in marks.items():
            if key in token.text:
                return placeholder
    return None
