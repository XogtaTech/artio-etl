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
so it is held to the same rule through its own catalog.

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
    node = _Node(block.name)
    source: Dict[str, Origin] = {}
    for column in block.columns:
        if column.reveal is not None:
            source[column.name.lower()] = Origin(column.name, column.reveal.data_class, column.reveal.protection)
    if not source:
        return node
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
                return node
            for name in names:
                node.add(name, found)
    return node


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


# --- the decision -------------------------------------------------------------


@dataclass(frozen=True)
class Decision:
    path: str
    destination: str
    policy: str
    source: str
    columns: Tuple[Column, ...]


def decide(pipeline, catalogs: Mapping[str, Mapping[str, Any]], egress: str) -> List[Decision]:
    """Every table of the document that would receive a revealed column."""
    if not reveals(pipeline):
        return []
    check_run_egress(egress)
    columns = revealed(pipeline)
    out: List[Decision] = []

    def add(path: str, destination: str, catalog: Optional[str], cols: List[Column]) -> None:
        if not cols:
            return
        try:
            policy, source = for_catalog(catalogs, catalog, egress)
        except EgressError as refused:
            refused.path = path
            raise
        out.append(Decision(path, destination, policy, source, tuple(cols)))

    for index, target in enumerate(pipeline.targets):
        if target.is_delivery:
            # Refused by validation on this engine (DELIVERY_REQUIRES_GO_ENGINE).
            continue
        cols = columns.get(target.block, [])
        path = pointer("pipeline", "targets", index)
        add(path, "{} table {} in catalog {}".format(target.format, target.table, target.catalog), target.catalog, cols)
        if target.quality is not None:
            letter = target.quality.dead_letter
            add(path + "/quality/deadLetter", "dead letter table {} in catalog {}".format(letter.table, letter.catalog),
                letter.catalog, cols)
    for index, block in enumerate(pipeline.blocks):
        if block.quality is not None:
            letter = block.quality.dead_letter
            add(pointer("pipeline", "blocks", index) + "/quality/deadLetter",
                "dead letter table {} in catalog {}".format(letter.table, letter.catalog),
                letter.catalog, columns.get(block.name, []))
    return out


def refusal(decision: Decision) -> str:
    """The message for a protected table, in the Go engine's and Artio Run's words."""
    return (
        "egress in reverse: {} is protected (from {}); clear values go only to a destination "
        "on premises, and this one would receive {}".format(
            decision.destination, decision.source, ", ".join(str(c) for c in decision.columns))
    )


def check(pipeline, catalogs: Mapping[str, Mapping[str, Any]], egress: str) -> List[Decision]:
    """Refuse the first table that would receive a revealed column and is protected."""
    decisions = decide(pipeline, catalogs, egress)
    for decision in decisions:
        if decision.policy != PERMITTED:
            raise EgressError(ErrorCode.EGRESS_REFUSED, decision.path, refusal(decision))
    return decisions
