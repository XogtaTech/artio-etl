"""Typed run parameters and contextual placeholder rendering (blueprint §6.2).

Two separate jobs live here.

**Parsing** turns the JSON object Artio Orchestra supplies into typed values, rejecting
anything ambiguous. `true` is not an integer even though Python says
`isinstance(True, int)`; a decimal arrives as a string because a JSON number has
already lost precision by the time it reaches us; a timestamp without an offset
is not a point in time.

**Rendering** substitutes `${name}` differently depending on where it appears.
A value going into SQL is emitted as a canonical SQL literal — the renderer owns
the quoting, which is why a placeholder *inside* an existing quoted string is an
error rather than a convenience: `'${x}'` would produce `''value''`, and an
author who writes it is expecting string interpolation, which is exactly the
injection path this design removes.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Mapping, Sequence

from etl_engine import sql_lexer
from etl_engine.errors import ErrorAccumulator, ErrorCode, Stage, ValidationError, pointer
from etl_engine.models import ParameterSpec

PLACEHOLDER = re.compile(r"\$\{([^}]*)\}")
CONTROL_CHARACTERS = re.compile(r"[\x00-\x1f\x7f]")
INTEGER_TEXT = re.compile(r"^-?\d+$")

INTEGER_TYPES = frozenset({"int", "bigint"})
SUPPORTED_TYPES = frozenset({"string", "int", "bigint", "date", "timestamp", "boolean", "decimal"})


@dataclass(frozen=True)
class TypedValue:
    """A supplied value after parsing, tagged with the type it was declared as."""

    declared_type: str
    value: Any


class ParameterError(Exception):
    """Raised when supplied parameters do not satisfy the declaration."""

    def __init__(self, errors: Sequence[ValidationError]) -> None:
        self.errors = tuple(errors)
        super().__init__("; ".join(error.message for error in self.errors))


def parse_parameters(
    declared: Sequence[ParameterSpec],
    supplied: Mapping[str, Any],
    allow_undeclared: bool = False,
) -> Mapping[str, TypedValue]:
    """Parse every declared parameter, accumulating all failures."""
    errors = ErrorAccumulator(Stage.SEMANTIC)
    parsed: dict = {}

    for index, parameter in enumerate(declared):
        path = pointer("pipeline", "parameters", index)
        if parameter.name not in supplied:
            errors.add(
                ErrorCode.PARAMETER_MISSING_VALUE,
                path,
                "No value was supplied for parameter {!r}.".format(parameter.name),
                name=parameter.name,
            )
            continue
        try:
            parsed[parameter.name] = TypedValue(
                parameter.type, coerce_to_type(parameter.type, supplied[parameter.name], parameter.name)
            )
        except ValueError as failure:
            errors.add(
                ErrorCode.PARAMETER_TYPE_MISMATCH,
                path,
                str(failure),
                name=parameter.name,
                expected=parameter.type,
            )

    if not allow_undeclared:
        for name in sorted(set(supplied) - {parameter.name for parameter in declared}):
            errors.add(
                ErrorCode.PARAMETER_NOT_DECLARED,
                pointer("pipeline", "parameters"),
                "Value supplied for undeclared parameter {!r}.".format(name),
                name=name,
            )

    if errors:
        raise ParameterError(errors.sorted_errors())
    return parsed


def coerce_to_type(declared_type: str, value: Any, name: str) -> Any:
    """Parse one JSON value as a declared type, raising `ValueError` on refusal.

    Public because guards compare literals against a parameter's declared type
    and must accept exactly what a supplied value would have been (ADR 0006);
    a second, looser parser would let a guard match a value the run could never
    have been given.
    """
    if declared_type not in SUPPORTED_TYPES:
        raise ValueError("Parameter {!r} declares unsupported type {!r}.".format(name, declared_type))

    if declared_type == "boolean":
        if not isinstance(value, bool):
            raise ValueError("Parameter {!r} must be a boolean.".format(name))
        return value

    if declared_type in INTEGER_TYPES:
        # bool is a subclass of int in Python; accepting it would silently turn
        # `true` into 1.
        if isinstance(value, bool):
            raise ValueError("Parameter {!r} must be an integer, not a boolean.".format(name))
        if isinstance(value, int):
            return value
        if isinstance(value, str) and INTEGER_TEXT.match(value.strip()):
            # Accepted as text because a JSON number beyond 2^53 has already lost
            # precision in any JavaScript producer.
            return int(value.strip())
        raise ValueError("Parameter {!r} must be an integer.".format(name))

    if declared_type == "decimal":
        if isinstance(value, bool) or isinstance(value, float):
            # A float has already lost precision before it reached us.
            raise ValueError(
                "Parameter {!r} must be a decimal supplied as a string to preserve precision.".format(name)
            )
        if isinstance(value, int):
            return Decimal(value)
        if isinstance(value, str):
            try:
                return Decimal(value.strip())
            except InvalidOperation as error:
                raise ValueError("Parameter {!r} is not a valid decimal.".format(name)) from error
        raise ValueError("Parameter {!r} must be a decimal.".format(name))

    if declared_type == "date":
        if not isinstance(value, str):
            raise ValueError("Parameter {!r} must be an ISO 8601 date string.".format(name))
        try:
            return date.fromisoformat(value.strip())
        except ValueError as error:
            raise ValueError("Parameter {!r} is not an ISO 8601 calendar date.".format(name)) from error

    if declared_type == "timestamp":
        if not isinstance(value, str):
            raise ValueError("Parameter {!r} must be an ISO 8601 timestamp string.".format(name))
        text = value.strip().replace("Z", "+00:00")
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError as error:
            raise ValueError("Parameter {!r} is not an ISO 8601 timestamp.".format(name)) from error
        if parsed.tzinfo is None:
            # Without an offset the instant is ambiguous, and a run that means
            # "09:00 somewhere" is a bug waiting for a daylight-saving boundary.
            raise ValueError(
                "Parameter {!r} must carry an explicit UTC offset.".format(name)
            )
        return parsed.astimezone(timezone.utc)

    if not isinstance(value, str):
        raise ValueError("Parameter {!r} must be a string.".format(name))
    return value


# --- rendering --------------------------------------------------------------


def sql_literal(typed: TypedValue) -> str:
    """Render a canonical SQL literal. The renderer owns all quoting."""
    value = typed.value
    if typed.declared_type == "boolean":
        return "TRUE" if value else "FALSE"
    if typed.declared_type in INTEGER_TYPES:
        return str(value)
    if typed.declared_type == "decimal":
        return str(value)
    if typed.declared_type == "date":
        return "DATE '{}'".format(value.isoformat())
    if typed.declared_type == "timestamp":
        # The whole value, fraction included, with its offset as +00:00, which
        # MySQL and Oracle read and +0000 they do not. Postgres reads the
        # literal as a zone-less one whatever offset it names, so there it is
        # the session's zone, UTC, that makes it this instant.
        return "TIMESTAMP '{}'".format(value.isoformat(sep=" "))
    return "'{}'".format(str(value).replace("'", "''"))


def _placeholders_outside_quotes(template: str, path: str) -> None:
    """Reject a placeholder that appears inside a quoted SQL string.

    The renderer adds quoting, so `'${x}'` would emit `''value''`. An author who
    writes it expects textual interpolation — the exact behaviour this contract
    removes.
    """
    in_string = False
    index = 0
    while index < len(template):
        character = template[index]
        if character == "'":
            # A doubled quote is an escaped quote, not a delimiter.
            if in_string and index + 1 < len(template) and template[index + 1] == "'":
                index += 2
                continue
            in_string = not in_string
        elif in_string and template.startswith("${", index):
            raise ParameterError([
                ValidationError(
                    ErrorCode.PARAMETER_TYPE_MISMATCH,
                    path,
                    "A placeholder inside a quoted string is not allowed; the renderer adds quoting.",
                )
            ])
        index += 1


def spark_literal(typed: TypedValue) -> str:
    """A literal as Spark's lexer reads it. Spark reads a backslash in a string
    as an escape, so a value ending in one would escape the closing quote and
    run on into the predicate. A string is written with every backslash, quote
    and line break escaped, which Spark (3.5 and 4.x) reads back as the value."""
    if typed.declared_type != "string":
        return sql_literal(typed)
    text = str(typed.value)
    for raw, escaped in (("\\", "\\\\"), ("'", "\\'"), ("\n", "\\n"), ("\r", "\\r")):
        text = text.replace(raw, escaped)
    return "'{}'".format(text)


def render_sql(template: str, values: Mapping[str, TypedValue], path: str = "") -> str:
    """Substitute placeholders in a predicate Spark reads (a filter, HAVING,
    quality rule or overwrite filter) with typed literals.

    The template is read by Spark's lexer (etl_engine.sql_lexer): a placeholder
    inside a string, a quoted identifier or a comment is refused, as is a
    template that lexer cannot read, so a value only ever becomes one literal.
    """
    try:
        inside = sql_lexer.quoted_placeholder(template)
    except sql_lexer.Unreadable as unreadable:
        _fail(path, "The predicate cannot be read as Spark reads it: {}.".format(unreadable))
    if inside is not None:
        _fail(path, "A placeholder inside a quoted string, a quoted identifier or a comment is not allowed; "
                    "the renderer adds quoting.")
    return _substitute(template, values, path, spark_literal)


def render_source_sql(template: str, values: Mapping[str, TypedValue], path: str = "") -> str:
    """Substitute placeholders in a source query sent to a database, in that
    database's dialect, with standard SQL literals (a quote doubled).

    Databases disagree on a backslash in a string: MySQL, MariaDB, ClickHouse,
    Snowflake and Databricks read it as an escape, the others as itself. No
    spelling of a value holding one (or a line break, or NUL) is one literal in
    every dialect, so such a string value is refused. A placeholder inside a
    string, a quoted name or a comment is refused, as in a predicate.
    """
    try:
        inside = sql_lexer.quoted_placeholder(template)
    except sql_lexer.Unreadable as unreadable:
        _fail(path, "The query cannot be read to place its parameters: {}.".format(unreadable))
    if inside is not None:
        _fail(path, "A placeholder inside a quoted string, a quoted identifier or a comment is not allowed; "
                    "the renderer adds quoting.")

    def source_literal(typed: TypedValue) -> str:
        if typed.declared_type == "string" and _NOT_PORTABLE.search(str(typed.value)):
            _fail(path, "A string parameter holding a backslash, a line break or NUL cannot be one literal in "
                        "every database's SQL; it is refused in a source query.")
        return sql_literal(typed)

    return _substitute(template, values, path, source_literal)


_NOT_PORTABLE = re.compile(r"[\\\r\n\x00]")


def render_path(template: str, values: Mapping[str, TypedValue], path: str = "") -> str:
    """Substitute placeholders in a file path, as plain text.

    A path is not quoted, so the value is checked rather than escaped: control
    characters, absolute paths and `..` segments are refused outright.
    """

    def as_text(typed: TypedValue) -> str:
        if typed.declared_type == "timestamp":
            text = typed.value.strftime("%Y-%m-%dT%H:%M:%S%z")
        elif typed.declared_type == "date":
            text = typed.value.isoformat()
        elif typed.declared_type == "boolean":
            text = "true" if typed.value else "false"
        else:
            text = str(typed.value)
        _reject_unsafe_path_segment(text, path)
        return text

    return _substitute(template, values, path, as_text)


def _reject_unsafe_path_segment(text: str, path: str) -> None:
    if CONTROL_CHARACTERS.search(text):
        _fail(path, "A path parameter may not contain control characters.")
    if text.startswith("/") or text.startswith("\\"):
        _fail(path, "A path parameter may not be absolute.")
    if re.match(r"^[A-Za-z]:[\\/]", text):
        _fail(path, "A path parameter may not be absolute.")
    segments = re.split(r"[\\/]", text)
    if any(segment == ".." for segment in segments):
        _fail(path, "A path parameter may not contain '..' traversal segments.")


def _fail(path: str, message: str) -> None:
    raise ParameterError([
        ValidationError(ErrorCode.PARAMETER_TYPE_MISMATCH, path, message)
    ])


def forbid_placeholders(template: str, path: str = "") -> None:
    """Non-template fields never accept substitution (§6.2)."""
    if PLACEHOLDER.search(template):
        _fail(path, "This field does not accept parameter substitution.")


def _substitute(template: str, values: Mapping[str, TypedValue], path: str, render) -> str:
    def replace(match: "re.Match[str]") -> str:
        name = match.group(1)
        typed = values.get(name)
        if typed is None:
            raise ParameterError([
                ValidationError(
                    ErrorCode.PARAMETER_NOT_DECLARED,
                    path,
                    "Placeholder ${{{}}} has no supplied value.".format(name),
                    {"name": name},
                )
            ])
        return render(typed)

    return PLACEHOLDER.sub(replace, template)
