"""Projection and registered transforms (blueprint row 18, §3.3 and §8).

A block declares columns; this module turns that declaration into the select
that produces the block's output dataframe:

* kept columns only, in declared order;
* the output name is `alias ?? name`;
* a transform applies to its **owning column**, which is the implicit first
  argument to the Spark function, with declared `args` following it.

Dispatch is `F.call_function` with `Column` arguments only. No executable
expression string is ever assembled from pipeline values, so a literal cannot
close a quote and become SQL. The registry is the allowlist: a function that is
absent, disabled, or reached with the wrong argument kind fails here even though
the semantic stage checked it earlier, because the executor must not depend on
having been validated first.

This is the first module that imports PySpark, and it imports it lazily so that
`import etl_engine.transforms.apply` stays cheap for callers that only need the
pure helpers.
"""

from __future__ import annotations

import re
from typing import Any, List, Mapping, Optional, Sequence, Tuple

from etl_engine import compat
from etl_engine.errors import (
    ErrorCode,
    RegistryValidationError,
    ResolutionError,
    ValidationError,
    pointer,
)
from etl_engine.models import GENERATOR_FUNCTIONS, ArgumentKind, BlockSpec, ColumnSpec, TransformSpec
from etl_engine.parameters import render_sql
from etl_engine.type_names import SAFE_TYPE, type_parameter_error
from etl_engine.transforms.window import (
    problems as window_problems,
    referenced_columns as window_columns,
    window_expression,
)

#: Argument kinds a registry entry may declare for a position.
LITERAL_OR_COLUMN = "literal-or-column"
#: What the contract registry calls an argument that may be either; same meaning.
ANY_KIND = "any"


def index_registry(registry: Mapping[str, Any]) -> Mapping[str, Mapping[str, Any]]:
    """Name -> function entry, for the lookups below."""
    return {function["name"]: function for function in registry.get("functions", ())}


def resolve_function(
    name: str, functions: Mapping[str, Mapping[str, Any]], path: str
) -> Mapping[str, Any]:
    """Return the registry entry for `name`, or raise a typed registry error."""
    function = functions.get(name)
    if function is None:
        raise RegistryValidationError([
            ValidationError(
                ErrorCode.UNKNOWN_TRANSFORM,
                path,
                "Transform {!r} is not in the registry.".format(name),
                {"function": name},
            )
        ])
    if not function.get("enabled", True):
        raise RegistryValidationError([
            ValidationError(
                ErrorCode.TRANSFORM_DISABLED,
                path,
                "Transform {!r} is disabled: {}.".format(
                    name, function.get("disabledReason", "unsafe")
                ),
                {"function": name, "reason": function.get("disabledReason")},
            )
        ])
    return function


def _column_module():
    from pyspark.sql import functions as F  # noqa: N812 - Spark's own convention

    return F


def build_argument(
    argument, position: int, function: Mapping[str, Any], path: str
) -> Any:
    """Turn one tagged argument into a Column.

    A literal becomes `F.lit`; a column reference becomes `F.col`. Nothing in
    between: a raw SQL fragment has no representation here, which is the point.
    """
    F = _column_module()
    declared = _declared_argument(function, position)
    if declared is not None:
        kind = declared.get("kind", LITERAL_OR_COLUMN)
        if kind not in (LITERAL_OR_COLUMN, ANY_KIND) and str(argument.kind) != kind:
            raise RegistryValidationError([
                ValidationError(
                    ErrorCode.TRANSFORM_ARGUMENT_KIND,
                    path + pointer("args", position),
                    "Argument {} of {!r} must be a {}, not a {}.".format(
                        position + 1, function["name"], kind, argument.kind
                    ),
                    {"function": function["name"], "expected": kind, "actual": str(argument.kind)},
                )
            ])
    if argument.kind is ArgumentKind.COLUMN:
        return F.col(str(argument.value))
    return F.lit(argument.value)


def _declared_argument(function: Mapping[str, Any], position: int) -> Optional[Mapping[str, Any]]:
    """The registry entry for one argument position, honouring variadic tails.

    The custom tier carries a signature rather than argument metadata, so there
    is nothing to check for those and `None` is the correct answer.
    """
    declared: Sequence[Mapping[str, Any]] = function.get("arguments") or ()
    if not declared:
        return None
    if position < len(declared):
        return declared[position]
    last = declared[-1]
    return last if last.get("variadic") else None


def transform_expression(
    column: ColumnSpec,
    functions: Mapping[str, Mapping[str, Any]],
    path: str = "",
) -> Any:
    """The Column expression for one declared column, transform included."""
    F = _column_module()
    expression = F.col(column.name)
    if column.transform is not None and column.transform.window is not None:
        # A window function is not a scalar one and is not looked up in the
        # scalar registry (transforms/window.py).
        expression = window_expression(
            expression, column.transform, path + pointer("transform")
        )
    elif column.transform is not None:
        _refuse_bare_window_function(column, path)
        expression = apply_transform(expression, column.transform, functions, path + pointer("transform"))
    return expression.alias(column.output_name)


def _refuse_bare_window_function(column: ColumnSpec, path: str) -> None:
    found = window_problems(column)
    if found:
        code, message, details = found[0]
        raise ResolutionError([ValidationError(code, path + pointer("transform"), message, details)])


#: Spark SQL *syntax* that the contract lists as functions. They are not in the
#: catalog `call_function` resolves against, so each is built from the DataFrame
#: API with its non-column arguments checked against a closed set first.
TIMESTAMP_UNITS = frozenset({
    "YEAR", "QUARTER", "MONTH", "WEEK", "DAY", "DAYOFYEAR", "HOUR", "MINUTE", "SECOND",
    "MILLISECOND", "MICROSECOND",
})


def _literal(arguments, position, name, path, check=None):
    if position >= len(arguments) or arguments[position].kind is not ArgumentKind.LITERAL:
        raise RegistryValidationError([ValidationError(
            ErrorCode.TRANSFORM_ARGUMENT_KIND, path + pointer("args", position),
            "Argument {} of {!r} must be a literal.".format(position + 1, name), {"function": name},
        )])
    value = arguments[position].value
    if check is not None and not check(value):
        raise RegistryValidationError([ValidationError(
            ErrorCode.TRANSFORM_ARGUMENT_VALUE, path + pointer("args", position),
            "Argument {} of {!r} is not an accepted value.".format(position + 1, name),
            {"function": name},
        )])
    return value


def _syntax_form(name: str, expression: Any, arguments, path: str):
    F = _column_module()

    def column_or_literal(position):
        argument = arguments[position]
        return F.col(str(argument.value)) if argument.kind is ArgumentKind.COLUMN else F.lit(argument.value)

    if name in {"cast", "try_cast"}:
        target = _literal(arguments, 0, name, path, lambda v: isinstance(v, str) and SAFE_TYPE.match(v.strip()))
        problem = type_parameter_error(target)
        if problem is not None:
            raise RegistryValidationError([ValidationError(
                ErrorCode.TRANSFORM_ARGUMENT_VALUE, path + pointer("args", 0),
                "Argument 1 of {!r}: {}".format(name, problem), {"function": name, "type": target.strip()},
            )])
        return compat.try_cast(expression, target.strip()) if name == "try_cast" else expression.cast(target.strip())
    if name == "sha256":
        return F.sha2(expression, 256)
    if name in {"timestampadd", "timestampdiff"}:
        unit = _literal(arguments, 0, name, path, lambda v: isinstance(v, str) and v.upper() in TIMESTAMP_UNITS)
        if len(arguments) != 2:
            raise RegistryValidationError([ValidationError(
                ErrorCode.TRANSFORM_ARGUMENT_COUNT, path,
                "Transform {!r} takes a unit and one more argument.".format(name), {"function": name},
            )])
        other = column_or_literal(1)
        if name == "timestampadd":
            return compat.timestamp_add(unit.upper(), other, expression)
        return compat.timestamp_diff(unit.upper(), expression, other)
    return None


#: Functions whose Spark signature takes the owning column after some declared
#: arguments: date_trunc(fmt, ts), date_part(field, source), locate(substr, str[, pos]).
OWNER_POSITION = {"date_trunc": 1, "date_part": 1, "datepart": 1, "locate": 1, "position": 1}

SYNTAX_FORMS = frozenset({"cast", "try_cast", "sha256", "timestampadd", "timestampdiff"})

#: Declared argument positions Spark types as INT. A literal outside the INT
#: range is refused here, as the Go engine refuses it: Spark 4 raises on it,
#: but Spark 3.5 without ANSI mode casts it silently, so slice(x, 1, 2**32 + 2)
#: would take 2 elements there.
INT_ARGUMENTS = {"slice": (0, 1)}
INT_MIN, INT_MAX = -(2 ** 31), 2 ** 31 - 1


def _check_int_arguments(name: str, arguments, path: str) -> None:
    for position in INT_ARGUMENTS.get(name, ()):
        if position >= len(arguments) or arguments[position].kind is not ArgumentKind.LITERAL:
            continue
        value = arguments[position].value
        if isinstance(value, int) and not isinstance(value, bool) and not INT_MIN <= value <= INT_MAX:
            raise RegistryValidationError([ValidationError(
                ErrorCode.TRANSFORM_ARGUMENT_VALUE, path + pointer("args", position),
                "Argument {} of {!r} is {}, outside the INT range Spark types it as.".format(
                    position + 1, name, value),
                {"function": name, "value": value},
            )])


def apply_transform(
    expression: Any,
    transform: TransformSpec,
    functions: Mapping[str, Mapping[str, Any]],
    path: str = "",
) -> Any:
    """Apply one registered function to its owning column expression."""
    F = _column_module()
    function = resolve_function(transform.function, functions, path + pointer("fn"))
    if transform.function in SYNTAX_FORMS:
        return _syntax_form(transform.function, expression, transform.arguments, path)
    _check_int_arguments(transform.function, transform.arguments, path)
    arguments = [
        build_argument(argument, position, function, path)
        for position, argument in enumerate(transform.arguments)
    ]
    # The owning column is the implicit first argument (blueprint §3.3), except
    # where Spark's own signature puts it later: `date_trunc(fmt, ts)` takes the
    # declared unit first. The contract says the column the transform is on is the
    # timestamp, and so does the Go engine.
    position = min(OWNER_POSITION.get(transform.function, 0), len(arguments))
    return F.call_function(
        transform.function, *arguments[:position], expression, *arguments[position:]
    )


def projection(
    block: BlockSpec,
    functions: Mapping[str, Mapping[str, Any]],
    index: int = 0,
) -> Tuple[Any, ...]:
    """The select list for a block: kept columns, transformed and aliased."""
    expressions: List[Any] = []
    errors = []
    seen = set()
    for position, column in enumerate(block.columns):
        if not column.keep:
            continue
        path = pointer("pipeline", "blocks", index, "columns", position)
        if column.output_name in seen:
            # Spark would accept two columns with one name and make every later
            # reference ambiguous, so this fails here instead.
            errors.append(ValidationError(
                ErrorCode.DUPLICATE_OUTPUT_COLUMN,
                path,
                "Block {!r} produces column {!r} more than once.".format(
                    block.name, column.output_name
                ),
                {"column": column.output_name, "dataframe": block.name},
            ))
        seen.add(column.output_name)
        expressions.append(transform_expression(column, functions, path))
    if errors:
        raise ResolutionError(errors)
    return tuple(expressions)


def referenced_columns(block: BlockSpec) -> Tuple[str, ...]:
    """Every input column a block reads: owning columns plus column arguments."""
    names: List[str] = []
    for column in block.columns:
        names.append(column.name)
        if column.transform is None:
            continue
        for argument in column.transform.arguments:
            if argument.kind is ArgumentKind.COLUMN:
                names.append(str(argument.value))
        names.extend(window_columns(column))
    seen = set()
    return tuple(name for name in names if not (name in seen or seen.add(name)))


def verify_referenced_columns(
    block: BlockSpec, available: Sequence[str], index: int = 0
) -> None:
    """A column-kind argument must name a column the source actually produced.

    `sources.base.verify_discovered_schema` covers declared columns; this covers
    the ones only a transform mentions, which would otherwise fail as an opaque
    Spark analysis error.
    """
    present = set(available)
    errors = []
    for position, column in enumerate(block.columns):
        if column.transform is None:
            continue
        for name in window_columns(column):
            if name not in present:
                errors.append(ValidationError(
                    ErrorCode.COLUMN_NOT_FOUND,
                    pointer("pipeline", "blocks", index, "columns", position, "transform", "window"),
                    "Window on {!r} references unknown column {!r}.".format(column.name, name),
                    {"column": name, "dataframe": block.name},
                ))
        for argument_index, argument in enumerate(column.transform.arguments):
            if argument.kind is not ArgumentKind.COLUMN:
                continue
            name = str(argument.value)
            if name not in present:
                errors.append(ValidationError(
                    ErrorCode.COLUMN_NOT_FOUND,
                    pointer(
                        "pipeline", "blocks", index, "columns", position,
                        "transform", "args", argument_index,
                    ),
                    "Transform on {!r} references unknown column {!r}.".format(column.name, name),
                    {"column": name, "dataframe": block.name},
                ))
    if errors:
        raise ResolutionError(errors)


def apply_block(
    frame: Any,
    block: BlockSpec,
    registry: Mapping[str, Any],
    index: int = 0,
    parameters: Optional[Mapping[str, Any]] = None,
) -> Any:
    """Read-side shaping of one source dataframe: filter, cap, project, expand.

    The order is the Go engine's, and Spark's for a SELECT with a WHERE and a
    LIMIT over a generator:

        filters that name only source columns  (WHERE, before any window)
        -> limit, when there is no generator   (a cap on what the block reads)
        -> projection, window functions included
        -> generator
        -> filters that name a generated column
        -> limit, when there is a generator    (it counts generated rows)

    A block with no declared columns is passed through unchanged apart from its
    filters and limit: its schema is discovered at read time, and inventing a
    projection would drop columns the author never asked to drop.
    """
    functions = index_registry(registry)
    path = pointer("pipeline", "blocks", index)
    parameters = parameters or {}

    if block.generator is not None and not block.columns:
        raise ResolutionError([ValidationError(
            ErrorCode.COLUMN_NOT_FOUND, path + pointer("generator", "column"),
            "A generator expands a projected column and block {!r} projects none.".format(block.name),
            {"column": block.generator.column, "dataframe": block.name},
        )])

    deferred: List[Tuple[int, str]] = []
    generated = generated_names(block)
    for position, text in enumerate(block.filters):
        rendered = render_sql(text, parameters, path + pointer("filters", position))
        if generated and mentions(text, generated):
            # Names a generated column: it runs on the expanded rows.
            deferred.append((position, rendered))
            continue
        try:
            frame = frame.filter(rendered)
        except Exception as failure:  # noqa: BLE001 - classified below
            raise analysis_error(path + pointer("filters", position), "Block filter", failure, block.name)

    if block.limit is not None and block.generator is None:
        frame = frame.limit(block.limit)

    if block.columns:
        verify_referenced_columns(block, frame.columns, index)
        try:
            frame = frame.select(*projection(block, functions, index))
        except (ResolutionError, RegistryValidationError):
            raise
        except Exception as failure:  # noqa: BLE001
            raise analysis_error(path + pointer("columns"), "Projection", failure, block.name)

    if block.generator is not None:
        frame = apply_generator(frame, block, path)
        for position, rendered in deferred:
            try:
                frame = frame.filter(rendered)
            except Exception as failure:  # noqa: BLE001
                raise analysis_error(path + pointer("filters", position), "Block filter", failure, block.name)
        if block.limit is not None:
            frame = frame.limit(block.limit)
    return frame


#: Spark's default names for what a generator produces, used when `as` is absent.
DEFAULT_GENERATED = frozenset({"col", "key", "value", "pos"})
_STRING_LITERAL = re.compile(r"'(?:[^'\\]|\\.|'')*'")
_WORD = re.compile(r"[A-Za-z_][A-Za-z0-9_]*|`[^`]+`")


def generated_names(block: BlockSpec) -> frozenset:
    generator = block.generator
    if generator is None:
        return frozenset()
    return frozenset(generator.aliases) if generator.aliases else DEFAULT_GENERATED


def mentions(predicate: str, names: frozenset) -> bool:
    """Whether a predicate refers to any of `names`, outside string literals."""
    bare = _STRING_LITERAL.sub("''", predicate)
    return any(word.strip("`") in names for word in _WORD.findall(bare))


def apply_generator(frame: Any, block: BlockSpec, path: str) -> Any:
    """Expand the generator column: kept columns first, generated ones last."""
    F = _column_module()
    generator = block.generator
    projected = list(frame.columns)
    errors: List[ValidationError] = []
    if generator.column not in projected:
        raise ResolutionError([ValidationError(
            ErrorCode.COLUMN_NOT_FOUND, path + pointer("generator", "column"),
            "The generator names {!r}, which the block does not project.".format(generator.column),
            {"column": generator.column, "dataframe": block.name},
        )])
    if generator.function not in GENERATOR_FUNCTIONS:
        raise ResolutionError([ValidationError(
            ErrorCode.UNKNOWN_GENERATOR, path + pointer("generator", "fn"),
            "{!r} is not a generator; {} are.".format(generator.function, ", ".join(GENERATOR_FUNCTIONS)),
            {"function": generator.function},
        )])
    keep = [name for name in projected if not (generator.drop_input and name == generator.column)]
    # call_function, as everywhere: the name is checked against the closed set above.
    generated = F.call_function(generator.function, F.col(generator.column))
    if generator.aliases:
        generated = generated.alias(*generator.aliases)
    try:
        expanded = frame.select(*[F.col(name) for name in keep], generated)
    except Exception as failure:  # noqa: BLE001 - Spark's analyzer is the type checker here
        raise analysis_error(path + pointer("generator"), "Generator", failure, block.name)
    seen: dict = {}
    for name in expanded.columns:
        seen[name] = seen.get(name, 0) + 1
    for name, count in seen.items():
        if count > 1:
            errors.append(ValidationError(
                ErrorCode.DUPLICATE_OUTPUT_COLUMN, path + pointer("generator"),
                "The generator produces {!r}, which is already a column of the block; name the "
                "generated columns with `as`.".format(name),
                {"column": name, "dataframe": block.name},
            ))
    if errors:
        raise ResolutionError(errors)
    return expanded


#: Spark error classes (the part before the first dot) that have a code of their
#: own, because the Go engine reports the same ones for the same mistakes.
SPARK_ERROR_CODES = {
    "UDTF_ALIAS_NUMBER_MISMATCH": ErrorCode.UDTF_ALIAS_NUMBER_MISMATCH,
    "DATATYPE_MISMATCH": ErrorCode.DATATYPE_MISMATCH,
    "UNRESOLVED_COLUMN": ErrorCode.COLUMN_NOT_FOUND,
    "WRONG_NUM_ARGS": ErrorCode.WRONG_NUM_ARGS,
}


def spark_error_class(failure: BaseException) -> Optional[str]:
    getter = getattr(failure, "getCondition", None) or getattr(failure, "getErrorClass", None)
    if callable(getter):
        try:
            return getter()
        except Exception:  # noqa: BLE001
            return None
    return None


def analysis_error(path: str, summary: str, failure: BaseException, dataframe: str) -> ResolutionError:
    condition = spark_error_class(failure)
    code = SPARK_ERROR_CODES.get((condition or "").split(".")[0], ErrorCode.SQL_PARSE_ERROR)
    details = {"dataframe": dataframe}
    if condition:
        details["sparkErrorClass"] = condition
    return ResolutionError([ValidationError(
        code, path, "{} could not be analysed: {}".format(summary, str(failure).splitlines()[0][:500]),
        details,
    )])
