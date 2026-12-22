"""Egress in reverse: where revealed (clear) values may go.

A column revealed under contract 1.12 is clear from the read on, and so is
everything computed from it. Artio keeps clear values on premises: a target
may receive a revealed column only when the environment states its
destination is on premises. This is the rule the Go engine applies
(internal/egress) and Artio Run applies to a reverse contract; on this engine
every target is a lake table, so it reads one statement, the target's
catalogs-file entry:

* ``"egress": "permitted"`` on the catalog's entry says its tables are on
  premises and may hold clear values. A document cannot say it: it is written
  by the pipeline's author, who is the one asking for the values.
* Anything else is protected: an entry that says nothing or says protected,
  a catalog the file does not hold, and every catalog when no catalogs file
  is given. A warehouse on a local path is not taken for on premises, because
  the lake is where protected values live.
* ``protected`` stated anywhere wins: the run's ``--egress`` (or
  ``$ARTIO_EGRESS``) can only tighten.

A quality gate's dead letter holds the gated rows, revealed columns and all,
so it is held to the same rule through its own catalog. A protected table is
refused, too, when a revealed column decides which rows it receives, how many
or in what order, though it receives no revealed column (below).

The check runs in ``validate`` and in ``run`` before the Spark session is
built, so before any vault is asked for anything. It names every revealed
column the refused table would receive.

Raw Spark SQL a user runs in their own session, ``artio_detokenize`` and
``artio_decrypt`` included, is outside this check: it is not a pipeline
document and Artio does not see where its result is written.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Any, Dict, List, Mapping, Optional, Tuple

from etl_engine import sql_lexer
from etl_engine.errors import ErrorCode, ValidationError, pointer

ENV = "ARTIO_EGRESS"
PERMITTED = "permitted"
PROTECTED = "protected"

#: Names a generator produces when the document does not name them. The
#: struct fields of `inline` cannot be known from the document.
_GENERATED = {
    "explode": ("col", "key", "value"),
    "explode_outer": ("col", "key", "value"),
    "posexplode": ("pos", "col", "key", "value"),
    "posexplode_outer": ("pos", "col", "key", "value"),
}


class EgressError(Exception):
    """A revealed column bound for a protected table, or a bad egress setting."""

    def __init__(self, code: ErrorCode, path: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.path = path
        self.message = message

    def as_validation_error(self) -> ValidationError:
        return ValidationError(self.code, self.path, self.message)


def run_egress(explicit: Optional[str]) -> str:
    """The run's egress: ``--egress``, else ``$ARTIO_EGRESS``."""
    if explicit is not None:
        return explicit
    return os.environ.get(ENV, "")


def check_run_egress(value: str) -> None:
    if value.strip() not in ("", PROTECTED, PERMITTED):
        raise EgressError(ErrorCode.EGRESS_INVALID, "", '--egress "{}" (protected|permitted)'.format(value))


def catalog_entries(document: Any, given: bool = True) -> Dict[str, Mapping[str, Any]]:
    """The entries of a catalogs document, ``{"catalogs": {...}}`` or the
    mapping itself, checked strictly (etl_engine.catalogs.entries). With no
    catalogs file (``given`` false) there are none; a file that is given but
    is not an object of catalogs is an error, never taken for none."""
    if not given:
        return {}
    from etl_engine.catalogs import entries

    return entries(document)


def for_catalog(catalogs: Mapping[str, Mapping[str, Any]], name: Optional[str], egress: str) -> Tuple[str, str]:
    """The policy a table of catalog ``name`` is held to, and why."""
    check_run_egress(egress)
    entry = catalogs.get(name) if name else None
    if entry is not None:
        stated = entry.get("egress", "")
        if stated not in ("", PROTECTED, PERMITTED):
            raise EgressError(
                ErrorCode.EGRESS_INVALID, "",
                'catalogs entry "{}": egress "{}" (protected|permitted)'.format(name, stated),
            )
    if egress.strip() == PROTECTED:
        return PROTECTED, "the run's --egress"
    if not name:
        return PROTECTED, "the default, as the table names no catalog"
    if entry is None:
        return PROTECTED, 'the default, as catalog "{}" is not in the catalogs file'.format(name)
    stated = entry.get("egress", "")
    if stated == PROTECTED:
        return PROTECTED, 'catalogs entry "{}"'.format(name)
    if stated == PERMITTED:
        return PERMITTED, 'catalogs entry "{}"'.format(name)
    return PROTECTED, 'the default, as catalogs entry "{}" does not state it is on premises'.format(name)


# --- which columns carry revealed values --------------------------------------


@dataclass(frozen=True)
class Origin:
    column: str
    data_class: str
    protection: str


@dataclass(frozen=True)
class Column:
    name: str
    origin: Origin
    every: bool = False
    node: str = ""

    def __str__(self) -> str:
        o = self.origin
        if self.every:
            return (
                'every column of "{}" ({}, revealed from {} in "{}", expanded by a generator '
                "whose columns cannot be named)".format(self.node, o.data_class, o.protection, o.column)
            )
        if o.column.lower() != self.name.lower():
            return '"{}" ({}, revealed from {}, computed from "{}")'.format(
                self.name, o.data_class, o.protection, o.column)
        return '"{}" ({}, revealed from {})'.format(self.name, o.data_class, o.protection)


@dataclass
class _Node:
    name: str
    cols: Dict[str, Tuple[str, Origin]] = field(default_factory=dict)
    every: Optional[Origin] = None

    def add(self, name: str, origin: Origin) -> None:
        self.cols.setdefault(name.lower(), (name, origin))

    def get(self, name: str) -> Optional[Origin]:
        if self.every is not None:
            return self.every
        found = self.cols.get(name.lower())
        return found[1] if found else None

    def columns(self) -> List[Column]:
        if self.every is not None:
            return [Column(name="*", origin=self.every, every=True, node=self.name)]
        return [Column(name=shown, origin=origin) for shown, origin in self.cols.values()]


def _block(block) -> _Node:
    return _block_scope(block)[0]


def _block_scope(block) -> Tuple[_Node, _Node]:
    """The block's revealed output, and every name a position inside the block
    (a filter, a window, the generator, a quality rule) can use for a revealed
    value: source names, every computed or renamed output, kept or not, and
    the generated columns."""
    node = _Node(block.name)
    scope = _Node(block.name)
    source: Dict[str, Origin] = {}
    for column in block.columns:
        if column.reveal is not None:
            source[column.name.lower()] = Origin(column.name, column.reveal.data_class, column.reveal.protection)
    if not source:
        return node, scope
    by_output: Dict[str, Origin] = {}

    def taint(column) -> Optional[Origin]:
        found = source.get(column.name.lower())
        if found is not None:
            return found
        if column.transform is None:
            return None
        for argument in column.transform.arguments:
            if str(argument.kind) != "column" or not isinstance(argument.value, str):
                continue
            found = source.get(argument.value.lower()) or by_output.get(argument.value.lower())
            if found is not None:
                return found
        return None

    for _ in range(2):
        for column in block.columns:
            found = taint(column)
            if found is not None:
                by_output[column.output_name.lower()] = found
    for column in block.columns:
        if column.name.lower() in source:
            scope.add(column.name, source[column.name.lower()])
    for column in block.columns:
        if column.output_name.lower() in by_output:
            scope.add(column.output_name, by_output[column.output_name.lower()])
    kept = any(column.keep for column in block.columns)
    for column in block.columns:
        if kept and not column.keep:
            continue
        found = by_output.get(column.output_name.lower())
        if found is not None:
            node.add(column.output_name, found)
    generator = block.generator
    if generator is not None:
        found = node.get(generator.column) or by_output.get(generator.column.lower())
        if found is not None:
            names = generator.aliases or _GENERATED.get(generator.function)
            if not names:
                node.every = found
                scope.every = found
                return node, scope
            for name in names:
                node.add(name, found)
                scope.add(name, found)
    return node, scope


def _join(join, left: Optional[_Node], right: Optional[_Node]) -> _Node:
    node = _Node(join.name)
    kind = str(join.type)
    two_sided = join.right is not None and kind not in ("semi", "anti")
    inputs = [left] + ([right] if two_sided else [])
    if join.is_aggregating:
        merged = _Node(join.name)
        for side in inputs:
            if side is not None and side.every is not None and merged.every is None:
                merged.every = side.every
        if merged.every is None:
            for side in inputs:
                if side is not None:
                    for shown, origin in side.cols.values():
                        merged.add(shown, origin)
        for key in join.group_by:
            found = merged.get(key)
            if found is not None:
                node.add(key, found)
        for aggregate in join.aggregates:
            found = merged.get(aggregate.column)
            if found is None:
                for argument in aggregate.arguments:
                    if str(argument.kind) == "column" and isinstance(argument.value, str):
                        found = merged.get(argument.value)
                        if found is not None:
                            break
            if found is not None:
                node.add(aggregate.output_name, found)
        return node
    for side in inputs:
        if side is not None and side.every is not None:
            node.every = side.every
            return node
    for side in inputs:
        if side is not None:
            for shown, origin in side.cols.values():
                node.add(shown, origin)
    if two_sided and right is not None:
        # A USING key leaves the join once, with the left side's value, which
        # equals the right side's wherever the rows matched.
        for key in join.using:
            found = right.get(key)
            if found is not None:
                node.add(key, found)
    return node


def revealed(pipeline) -> Dict[str, List[Column]]:
    """The revealed columns of every block and join."""
    nodes: Dict[str, _Node] = {}
    for block in pipeline.blocks:
        nodes[block.name] = _block(block)
    for join in pipeline.joins:
        nodes[join.name] = _join(join, nodes.get(join.left), nodes.get(join.right) if join.right else None)
    return {name: node.columns() for name, node in nodes.items()}


def reveals(pipeline) -> bool:
    return any(column.reveal is not None for block in pipeline.blocks for column in block.columns)


# --- revealed columns that decide rows ------------------------------------------
#
# A table that receives no revealed column can still learn a clear value from
# which rows it receives, how many, or in what order: a filter on a card number,
# a semi join on it, a rank ordered by it, a count of groups keyed on it. Each
# runs on the clear value. A revealed column (as `revealed` follows it) in a
# block's filter, window partitionBy/orderBy, generator or quality gate (unless
# it only warns), in a join's USING key, filter, GROUP BY, DISTINCT aggregate or
# HAVING, in a target's own quality rules, or behind a when guard counting a
# node it decided, is recorded against every table downstream; a protected one
# is refused, naming the column and the position (the Go engine's
# internal/egress/decides.go). A predicate is read by Spark's lexer
# (etl_engine.sql_lexer), so a comment, a string, a raw string and a quoted
# identifier are read as the run reads them; every name it may resolve to a
# column counts, which errs towards a use. A predicate the lexer cannot read,
# or one that reaches a column without spelling it (a star, IDENTIFIER(...)),
# is not guessed at: every revealed column in reach counts, and the position
# says so.


@dataclass(frozen=True)
class Use:
    column: str
    origin: Origin
    position: str
    pointer: str

    def __str__(self) -> str:
        o = self.origin
        computed = ""
        if o.column.lower() != self.column.lower():
            computed = ', computed from "{}"'.format(o.column)
        return '"{}" ({}, revealed from {}{}) in the {} at {}'.format(
            self.column, o.data_class, o.protection, computed, self.position, self.pointer)


def _mentioned(text: str, scope: Optional[_Node]) -> Tuple[List[Tuple[str, Origin]], str]:
    """The revealed names of scope that Spark may read in text; and, when the
    text cannot be read, why, with every revealed name of scope."""
    if scope is None:
        return [], ""
    try:
        names = sql_lexer.column_names(text)
    except sql_lexer.Unreadable as unreadable:
        if scope.every is not None:
            return [(scope.every.column, scope.every)], str(unreadable)
        return [(shown, origin) for shown, origin in scope.cols.values()], str(unreadable)
    out: List[Tuple[str, Origin]] = []
    for name in names:
        found = scope.get(name)
        if found is not None:
            out.append((name, found))
    return out, ""


def _mentions(text: str, scope: Optional[_Node], position: str, where: str) -> List[Use]:
    names, why = _mentioned(text, scope)
    if why:
        position += ", which Spark's lexer here cannot read safely ({}), so every revealed column in reach counts,".format(why)
    return [Use(name, found, position, where) for name, found in names]


def _union(name: str, *nodes: Optional[_Node]) -> _Node:
    merged = _Node(name)
    for node in nodes:
        if node is None:
            continue
        if node.every is not None and merged.every is None:
            merged.every = node.every
        for shown, origin in node.cols.values():
            merged.add(shown, origin)
    return merged


def _quality_uses(quality, scope: Optional[_Node], path: str) -> List[Use]:
    if quality is None or scope is None or str(quality.on_failure) == "warn":
        return []
    out: List[Use] = []
    for index, rule in enumerate(quality.columns):
        found = scope.get(rule.column)
        if found is not None:
            out.append(Use(rule.column, found, "quality rule", "{}/quality/columns/{}/column".format(path, index)))
    for index, rule in enumerate(quality.rows):
        out.extend(_mentions(rule.expression, scope, "quality rule", "{}/quality/rows/{}".format(path, index)))
    return out


def _guarded(decided: Mapping[str, List[Use]], guard, path: str) -> List[Use]:
    if guard is None or str(guard.kind) != "rowCount" or not guard.dataframe:
        return []
    return [
        Use(u.column, u.origin,
            'when guard, through the rows of "{}" that its {} at {} decides'.format(guard.dataframe, u.position, u.pointer),
            path)
        for u in decided.get(guard.dataframe, [])
    ]


def _decided(pipeline) -> Tuple[Dict[str, List[Use]], Dict[str, _Node]]:
    """The uses that decide each block's and join's rows, its own and every one
    upstream; and the revealed output of each."""
    decided: Dict[str, List[Use]] = {}
    nodes: Dict[str, _Node] = {}
    for index, block in enumerate(pipeline.blocks):
        node, scope = _block_scope(block)
        nodes[block.name] = node
        path = pointer("pipeline", "blocks", index)
        uses: List[Use] = []
        for position, predicate in enumerate(block.filters):
            uses.extend(_mentions(predicate, scope, "filter", "{}/filters/{}".format(path, position)))
        for position, column in enumerate(block.columns):
            window = column.transform.window if column.transform is not None else None
            if window is None:
                continue
            where = "{}/columns/{}/transform/window".format(path, position)
            for k, name in enumerate(window.partition_by):
                found = scope.get(name)
                if found is not None:
                    uses.append(Use(name, found, "window partitionBy", "{}/partitionBy/{}".format(where, k)))
            for k, order in enumerate(window.order_by):
                found = scope.get(order.column)
                if found is not None:
                    uses.append(Use(order.column, found, "window orderBy", "{}/orderBy/{}".format(where, k)))
        if block.generator is not None:
            found = scope.get(block.generator.column)
            if found is not None:
                uses.append(Use(block.generator.column, found, "generator", path + "/generator/column"))
        uses.extend(_quality_uses(block.quality, scope, path))
        uses.extend(_guarded(decided, block.when, path + "/when"))
        decided[block.name] = uses
    for index, join in enumerate(pipeline.joins):
        left = nodes.get(join.left)
        right = nodes.get(join.right) if join.right else None
        node = _join(join, left, right)
        nodes[join.name] = node
        inputs = _union(join.name, left, right)
        scope = _union(join.name, inputs, node)
        path = pointer("pipeline", "joins", index)
        uses = list(decided.get(join.left, []))
        if join.right:
            uses.extend(decided.get(join.right, []))
        for k, key in enumerate(join.using):
            found = inputs.get(key)
            if found is not None:
                uses.append(Use(key, found, "join key", "{}/using/{}".format(path, k)))
        for k, predicate in enumerate(join.filters):
            uses.extend(_mentions(predicate, scope, "filter", "{}/filters/{}".format(path, k)))
        for k, key in enumerate(join.group_by):
            found = inputs.get(key)
            if found is not None:
                uses.append(Use(key, found, "group by", "{}/groupBy/{}".format(path, k)))
        for k, aggregate in enumerate(join.aggregates):
            if not aggregate.distinct:
                continue
            found = inputs.get(aggregate.column)
            if found is not None:
                uses.append(Use(aggregate.column, found, "distinct", "{}/aggregates/{}".format(path, k)))
        for k, predicate in enumerate(join.having):
            uses.extend(_mentions(predicate, scope, "having", "{}/having/{}".format(path, k)))
        uses.extend(_guarded(decided, join.when, path + "/when"))
        decided[join.name] = uses
    return decided, nodes


# --- the decision -------------------------------------------------------------


@dataclass(frozen=True)
class Decision:
    path: str
    destination: str
    policy: str
    source: str
    columns: Tuple[Column, ...]
    #: The revealed columns that decide which rows it receives, how many or in
    #: what order.
    decided_by: Tuple[Use, ...] = ()


def decide(pipeline, catalogs: Mapping[str, Mapping[str, Any]], egress: str) -> List[Decision]:
    """Every table of the document that would receive a revealed column."""
    if not reveals(pipeline):
        return []
    check_run_egress(egress)
    columns = revealed(pipeline)
    decided, nodes = _decided(pipeline)
    out: List[Decision] = []

    def add(path: str, destination: str, catalog: Optional[str], cols: List[Column], uses: List[Use]) -> None:
        if not cols and not uses:
            return
        try:
            policy, source = for_catalog(catalogs, catalog, egress)
        except EgressError as refused:
            refused.path = path
            raise
        out.append(Decision(path, destination, policy, source, tuple(cols), tuple(uses)))

    for index, target in enumerate(pipeline.targets):
        if target.is_delivery:
            # Refused by validation on this engine (DELIVERY_REQUIRES_GO_ENGINE).
            continue
        cols = columns.get(target.block, [])
        path = pointer("pipeline", "targets", index)
        uses = list(decided.get(target.block, []))
        uses.extend(_quality_uses(target.quality, nodes.get(target.block), path))
        uses.extend(_guarded(decided, target.when, path + "/when"))
        add(path, "{} table {} in catalog {}".format(target.format, target.table, target.catalog), target.catalog,
            cols, uses)
        if target.quality is not None:
            letter = target.quality.dead_letter
            add(path + "/quality/deadLetter", "dead letter table {} in catalog {}".format(letter.table, letter.catalog),
                letter.catalog, cols, uses)
    for index, block in enumerate(pipeline.blocks):
        if block.quality is not None:
            letter = block.quality.dead_letter
            add(pointer("pipeline", "blocks", index) + "/quality/deadLetter",
                "dead letter table {} in catalog {}".format(letter.table, letter.catalog),
                letter.catalog, columns.get(block.name, []), decided.get(block.name, []))
    return out


def refusal(decision: Decision) -> str:
    """The message for a protected table, in the Go engine's and Artio Run's words."""
    message = "egress in reverse: {} is protected (from {}); clear values go only to a destination on premises".format(
        decision.destination, decision.source)
    if decision.columns:
        message += ", and this one would receive " + ", ".join(str(c) for c in decision.columns)
    if decision.decided_by:
        message += (
            "; a revealed column decides which rows it receives, how many or in what order, which tells it the "
            "clear value: " + ", ".join(str(u) for u in decision.decided_by)
        )
    return message


def check(pipeline, catalogs: Mapping[str, Mapping[str, Any]], egress: str) -> List[Decision]:
    """Refuse the first table that would receive a revealed column and is protected."""
    decisions = decide(pipeline, catalogs, egress)
    for decision in decisions:
        if decision.policy != PERMITTED:
            raise EgressError(ErrorCode.EGRESS_REFUSED, decision.path, refusal(decision))
    return decisions
