"""Cross-field invariants that JSON Schema cannot express (blueprint §3.6).

Structural validation has already run, so this stage works on the parsed model
and assumes shapes are correct. Its job is meaning: do names collide, do
references resolve, is the graph acyclic, do target keys exist in the dataframe
they are applied to.

Errors accumulate. Warnings do not fail a pipeline — they describe work that is
defined but never used, which is worth telling an author about but is not wrong.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

from etl_engine import sql_lexer
from etl_engine.errors import ErrorAccumulator, ErrorCode, Stage, ValidationError, pointer
from etl_engine.models import (
    GENERATOR_FUNCTIONS,
    BlockSpec,
    DatabaseMode,
    DatabaseSource,
    FileFormat,
    FileSource,
    GuardKind,
    GuardSpec,
    JoinSpec,
    SourceKind,
    JoinType,
    LoadMode,
    PipelineDefinition,
    TargetFormat,
)
from etl_engine.guards import coerce_operand
from etl_engine.guarantees import KNOWN_GUARANTEES, static_guarantee_failure
from etl_engine.transforms.aggregate import argument_problems
from etl_engine.transforms.window import is_window_function, problems as window_problems
from etl_engine.version import SUPPORTED_VERSIONS, is_supported, version_before
from etl_engine.sources.options import block_option_errors
from etl_engine.sources.sql import read_only_errors

PLACEHOLDER = re.compile(r"\$\{([^}]*)\}")
SECRET_KEY = re.compile(r"password|token|secret|credential|private[-_]?key|passphrase|api[-_]?key", re.IGNORECASE)

# Joins that contribute only their left input's columns downstream.
LEFT_ONLY_JOINS = frozenset({JoinType.SEMI, JoinType.ANTI, JoinType.PASSTHROUGH})


@dataclass
class SemanticReport:
    errors: Tuple[ValidationError, ...] = ()
    warnings: Tuple[ValidationError, ...] = ()
    #: Resolved output columns per dataframe. None means "declared nowhere", so
    #: the schema is only known once the source is read.
    columns: Mapping[str, Optional[Tuple[str, ...]]] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return not self.errors


def validate_semantics(
    pipeline: PipelineDefinition,
    registry: Optional[Mapping[str, object]] = None,
    runtime_parameters: Optional[Mapping[str, object]] = None,
) -> SemanticReport:
    errors = ErrorAccumulator(Stage.SEMANTIC)
    warnings = ErrorAccumulator(Stage.SEMANTIC)

    _check_version(pipeline, errors)
    if _check_deliveries(pipeline, errors):
        # Every check after this one reads a target's table and load, which a
        # delivery does not have; the refusal is the whole answer.
        return SemanticReport(errors=errors.sorted_errors())
    _check_contract_features(pipeline, errors)
    _check_parameter_names(pipeline, errors)
    producers = _check_unique_dataframe_names(pipeline, errors)
    _check_references(pipeline, producers, errors)
    _check_guards(pipeline, producers, errors)
    order = _check_acyclic(pipeline, producers, errors)
    columns = _resolve_columns(pipeline, order, errors)
    _check_join_keys(pipeline, columns, errors)
    _check_targets(pipeline, columns, errors)
    _check_sources(pipeline, errors)
    _check_quality(pipeline, columns, errors)
    _check_placeholders(pipeline, errors)
    _check_inline_credentials(pipeline, errors)
    if registry is not None:
        _check_transforms(pipeline, registry, errors)
    if runtime_parameters is not None:
        _check_runtime_parameters(pipeline, runtime_parameters, errors)
    _collect_warnings(pipeline, producers, warnings)

    return SemanticReport(
        errors=errors.sorted_errors(),
        warnings=warnings.sorted_errors(),
        columns=columns,
    )


# --- contract versions 1.6 to 1.11 --------------------------------------------
#
# What each version unlocks is either implemented natively in Spark (block
# `generator`, `limit`, `filters`, aggregate `args` and `distinct`, window
# functions, overwrite `overwriteFilter`, target `guarantees`) or refused here by
# name with the code the Go engine uses for the same document. Never accepted and
# ignored: a document that means one thing on one engine and another on the
# other is the failure the shared schema exists to prevent.

def _check_version(pipeline: PipelineDefinition, errors: ErrorAccumulator) -> None:
    if not is_supported(pipeline.version):
        errors.add(
            ErrorCode.UNSUPPORTED_VERSION,
            pointer("version"),
            "Version {!r} is not one this engine reads; it reads {} to {}.".format(
                pipeline.version, SUPPORTED_VERSIONS[0], SUPPORTED_VERSIONS[-1]
            ),
            supported=list(SUPPORTED_VERSIONS),
        )


def _check_deliveries(pipeline: PipelineDefinition, errors: ErrorAccumulator) -> bool:
    """Contract 1.13: a target's `deliver` sends rows to a database, a file or a
    Kafka topic outside the lake, staged and committed by the Go engine. This
    engine writes lake tables only, so a document with a delivery is refused
    here by name rather than run without it."""
    found = False
    for index, target in enumerate(pipeline.targets):
        if not target.is_delivery:
            continue
        found = True
        path = pointer("pipeline", "targets", index, "deliver")
        _undeclared(pipeline, errors, "1.13", path, "A delivery target")
        errors.add(
            ErrorCode.DELIVERY_REQUIRES_GO_ENGINE,
            path,
            "Delivery targets run on the Go engine (artio-etl run); this engine writes lake tables only.",
            kind=target.deliver.get("kind") if target.deliver else None,
        )
    return found


def _undeclared(
    pipeline: PipelineDefinition, errors: ErrorAccumulator, minimum: str, path: str, what: str
) -> None:
    if version_before(pipeline.version, minimum):
        errors.add(
            ErrorCode.UNDECLARED_FEATURE,
            path,
            "{} needs version {}; this document declares {}.".format(what, minimum, pipeline.version),
            requires=minimum,
            declared=pipeline.version,
        )


def _mentions(predicate: str, names: Set[str]) -> bool:
    """Whether a predicate refers to any of `names`, compared without case, as
    Spark's lexer reads it (etl_engine.sql_lexer); yes when it cannot be read."""
    folded = {name.lower() for name in names}
    try:
        return any(name.lower() in folded for name in sql_lexer.column_names(predicate))
    except sql_lexer.Unreadable:
        return True


def _check_reveal(
    pipeline: PipelineDefinition, block: "BlockSpec", base: str, errors: ErrorAccumulator
) -> None:
    """Contract 1.12. A reveal column must be text, an encrypt reveal must name a
    declared subject column, and no block filter may test a revealed column:
    the filter runs at the source, on the protected value, and would compare
    tokens where the author meant card numbers."""
    revealed = set()
    declared = {column.name for column in block.columns}
    for position, column in enumerate(block.columns):
        spec = getattr(column, "reveal", None)
        if spec is None:
            continue
        revealed.add(column.name)
        path = base + pointer("columns", position, "reveal")
        _undeclared(pipeline, errors, "1.12", path, "A column's reveal")
        if column.data_type.strip().lower() != "string":
            errors.add(
                ErrorCode.REVEAL_INVALID, base + pointer("columns", position, "type"),
                "Column {!r} is revealed, so it is read as text; it is declared {!r}.".format(
                    column.name, column.data_type
                ),
                column=column.name, type=column.data_type,
            )
        if spec.protection == "encrypt":
            if not spec.subject_column or spec.subject_column not in declared:
                errors.add(
                    ErrorCode.REVEAL_INVALID, path + pointer("subjectColumn"),
                    "Column {!r} is opened under each row's subject, and {!r} is not a declared "
                    "column of block {!r}.".format(column.name, spec.subject_column, block.name),
                    column=column.name, subjectColumn=spec.subject_column, dataframe=block.name,
                )
            elif spec.subject_column == column.name:
                errors.add(
                    ErrorCode.REVEAL_INVALID, path + pointer("subjectColumn"),
                    "Column {!r} cannot be its own subject.".format(column.name),
                    column=column.name,
                )
    if not revealed:
        return
    for index, predicate in enumerate(block.filters):
        if _mentions(predicate, revealed):
            errors.add(
                ErrorCode.REVEAL_INVALID, base + pointer("filters", index),
                "This filter tests a revealed column; a block's filters run at the source on the "
                "protected value. Filter in a join or a later block, after the reveal.",
                dataframe=block.name,
            )


def _check_contract_features(pipeline: PipelineDefinition, errors: ErrorAccumulator) -> None:
    cdc_blocks = set()
    for index, block in enumerate(pipeline.blocks):
        base = pointer("pipeline", "blocks", index)
        if block.source.kind is SourceKind.CDC:
            cdc_blocks.add(block.name)
            _undeclared(pipeline, errors, "1.9", base + pointer("source"), "A cdc source")
            errors.add(
                ErrorCode.CDC_REQUIRES_SERVE,
                base + pointer("source"),
                "A cdc block runs under artio-etl serve, not on Spark: block {!r} reads a log of "
                "changes and its offsets are committed with the sink by a resident stream, which "
                "this batch engine is not.".format(block.name),
                block=block.name,
            )
        if block.limit is not None:
            _undeclared(pipeline, errors, "1.7", base + pointer("limit"), "A block limit")
            if block.limit <= 0:
                errors.add(
                    ErrorCode.INVALID_LIMIT,
                    base + pointer("limit"),
                    "A limit reads a positive number of rows; {} reads nothing.".format(block.limit),
                    limit=block.limit,
                )
        if block.preserve_order:
            _undeclared(pipeline, errors, "1.11", base + pointer("preserveOrder"), "A block's preserveOrder")
        _check_reveal(pipeline, block, base, errors)
        for position, column in enumerate(block.columns):
            for code, message, details in window_problems(column):
                errors.add(
                    code,
                    base + pointer("columns", position, "transform"),
                    message,
                    **details,
                )
        generator = block.generator
        if generator is not None:
            gbase = base + pointer("generator")
            _undeclared(pipeline, errors, "1.7", gbase, "A generator")
            if generator.function not in GENERATOR_FUNCTIONS:
                errors.add(
                    ErrorCode.UNKNOWN_GENERATOR,
                    gbase + pointer("fn"),
                    "{!r} is not a generator; {} are.".format(
                        generator.function, ", ".join(GENERATOR_FUNCTIONS)
                    ),
                    function=generator.function,
                )
            kept = [column for column in block.columns if column.keep]
            if block.columns and generator.column not in {column.output_name for column in kept}:
                errors.add(
                    ErrorCode.COLUMN_NOT_FOUND,
                    gbase + pointer("column"),
                    "{!r} is not a projected column of block {!r}.".format(generator.column, block.name),
                    column=generator.column,
                    dataframe=block.name,
                )
            if len(set(generator.aliases)) != len(generator.aliases):
                errors.add(
                    ErrorCode.DUPLICATE_OUTPUT_COLUMN,
                    gbase + pointer("as"),
                    "The generator names two generated columns alike.",
                )
            windowed = [column for column in block.columns if column.transform and column.transform.window]
            if windowed:
                # Spark evaluates a window in the same SELECT over the expanded
                # rows. This engine projects first and expands after, so the pair
                # would answer a different question than Spark's; the Go engine
                # refuses it for the mirror-image reason. Refused on both.
                errors.add(
                    ErrorCode.GENERATOR_WITH_WINDOW,
                    gbase,
                    "{!r} is a window function in the same block as a generator; Spark computes "
                    "it over the expanded rows and this engine does not.".format(windowed[0].output_name),
                    column=windowed[0].output_name,
                )

    for join_index, join in enumerate(pipeline.joins):
        for position, aggregate in enumerate(join.aggregates):
            abase = pointer("pipeline", "joins", join_index, "aggregates", position)
            if aggregate.arguments:
                _undeclared(pipeline, errors, "1.7", abase + pointer("args"), "Aggregate arguments")
            if aggregate.distinct or aggregate.within_group:
                _undeclared(
                    pipeline, errors, "1.7", abase + pointer("distinct"),
                    "DISTINCT and WITHIN GROUP on an aggregate",
                )
            for code, message, details in argument_problems(aggregate):
                errors.add(code, abase, message, **details)

    for index, target in enumerate(pipeline.targets):
        base = pointer("pipeline", "targets", index)
        load = target.load
        if target.maintenance is not None:
            _undeclared(pipeline, errors, "1.10", base + pointer("maintenance"), "Target maintenance")
            if target.block in cdc_blocks:
                # The cdc block is already refused; naming the pair would only
                # repeat it. Maintenance of a table fed by a stream belongs to
                # that stream.
                pass
            else:
                errors.add(
                    ErrorCode.MAINTENANCE_NEEDS_CDC,
                    base + pointer("maintenance"),
                    "Maintenance runs between the batches of a resident cdc stream and this target "
                    "is not fed by one. On Spark, maintain an Iceberg table with its procedures "
                    "(rewrite_data_files, expire_snapshots, rewrite_position_delete_files).",
                )
        seen_guarantees = set()
        for position, name in enumerate(target.guarantees):
            gpath = base + pointer("guarantees", position)
            if name not in KNOWN_GUARANTEES:
                errors.add(
                    ErrorCode.UNKNOWN_GUARANTEE, gpath,
                    "Guarantee {!r} is not one this engine can answer for; it knows {}.".format(
                        name, ", ".join(KNOWN_GUARANTEES)
                    ),
                    guarantee=name,
                )
            elif name in seen_guarantees:
                errors.add(
                    ErrorCode.UNKNOWN_GUARANTEE, gpath,
                    "Guarantee {!r} is asked for twice.".format(name), guarantee=name,
                )
            seen_guarantees.add(name)
            reason = static_guarantee_failure(name, load)
            if reason is not None:
                errors.add(
                    ErrorCode.GUARANTEE_NOT_MET, gpath,
                    "Target {!r} asks for {!r} and the pipeline does not deliver it: {}".format(
                        target.block, name, reason
                    ),
                    guarantee=name,
                )
        if load.mode is LoadMode.SCD2:
            _check_scd2_deletes(pipeline, load, base + pointer("load"), errors)


def _check_scd2_deletes(
    pipeline: PipelineDefinition, load, base: str, errors: ErrorAccumulator
) -> None:
    """The delete half of an scd2 load (contract 1.6, ADR 0003).

    `none` (the source never deletes) and `operation` (a delete event carries a
    code) are implemented, with the artio-etl semantics the differential run in
    scripts/engine_diff.py compares: a delete closes the key's open version at
    its own effectiveFrom, marks it with the deleted flag and opens nothing.

    Deletion by absence from a full snapshot (`absence`) is still refused by
    name. It closes keys the batch never mentions, at an instant taken from a
    run parameter, and running it as `none` would give one document two
    different histories depending on where it ran.
    """
    deletes = load.deletes
    if deletes is None:
        return
    mode = deletes.get("detectedBy")
    if mode == "absence":
        errors.add(
            ErrorCode.SCD2_DELETES_UNSUPPORTED,
            base + pointer("deletes", "detectedBy"),
            "scd2 deletes detected by {!r} are not supported on Spark: this engine does not close "
            "a version because a key is missing from a snapshot. Declare detectedBy 'operation' or "
            "'none', or run the document under artio-etl.".format(mode),
            detectedBy=mode,
        )
    elif mode == "operation":
        if not deletes.get("operationColumn") or not deletes.get("codes"):
            errors.add(
                ErrorCode.SCD2_DELETES_UNSUPPORTED,
                base + pointer("deletes"),
                "scd2 deletes detected by 'operation' need an operationColumn and the delete codes.",
                detectedBy=mode,
            )
        elif not load.deleted_flag:
            errors.add(
                ErrorCode.SCD2_DELETES_UNSUPPORTED,
                base + pointer("deletedFlag"),
                "scd2 deletes detected by 'operation' record the deletion in the deletedFlag column, "
                "which the load does not name.",
                detectedBy=mode,
            )


def _check_parameter_names(pipeline: PipelineDefinition, errors: ErrorAccumulator) -> None:
    seen: Set[str] = set()
    for index, parameter in enumerate(pipeline.parameters):
        if parameter.name in seen:
            errors.add(
                ErrorCode.DUPLICATE_PARAMETER_NAME,
                pointer("pipeline", "parameters", index, "name"),
                "Parameter {!r} is declared more than once.".format(parameter.name),
                name=parameter.name,
            )
        seen.add(parameter.name)


def _check_unique_dataframe_names(
    pipeline: PipelineDefinition, errors: ErrorAccumulator
) -> Dict[str, str]:
    """Return name -> producing kind, reporting every collision.

    Block and join outputs share one namespace: a join cannot reuse a block's
    name, because downstream references would be ambiguous.
    """
    producers: Dict[str, str] = {}
    for index, block in enumerate(pipeline.blocks):
        if block.name in producers:
            errors.add(
                ErrorCode.DUPLICATE_DATAFRAME_NAME,
                pointer("pipeline", "blocks", index, "name"),
                "Dataframe {!r} is already produced by another block or join.".format(block.name),
                name=block.name,
            )
        else:
            producers[block.name] = "block"
    for index, join in enumerate(pipeline.joins):
        if join.name in producers:
            errors.add(
                ErrorCode.DUPLICATE_DATAFRAME_NAME,
                pointer("pipeline", "joins", index, "name"),
                "Dataframe {!r} is already produced by another block or join.".format(join.name),
                name=join.name,
            )
        else:
            producers[join.name] = "join"
    return producers


def _check_references(
    pipeline: PipelineDefinition, producers: Mapping[str, str], errors: ErrorAccumulator
) -> None:
    """Joins may reference dataframes declared later; array order is presentation."""
    for index, join in enumerate(pipeline.joins):
        for side in ("left", "right"):
            reference = getattr(join, side)
            # A passthrough has no right-hand side; the schema forbids one.
            if reference is None:
                continue
            if reference not in producers:
                errors.add(
                    ErrorCode.JOIN_REFERENCE_NOT_FOUND,
                    pointer("pipeline", "joins", index, side),
                    "Join {!r} references unknown dataframe {!r}.".format(join.name, reference),
                    reference=reference,
                )
    for index, target in enumerate(pipeline.targets):
        if target.block not in producers:
            errors.add(
                ErrorCode.TARGET_REFERENCE_NOT_FOUND,
                pointer("pipeline", "targets", index, "block"),
                "Target references unknown dataframe {!r}.".format(target.block),
                reference=target.block,
            )


def _check_acyclic(
    pipeline: PipelineDefinition, producers: Mapping[str, str], errors: ErrorAccumulator
) -> List[str]:
    """Return a topological order, reporting any cycle.

    A join that consumes itself, directly or through other joins, would never
    become computable; detecting it here keeps the planner total.
    """
    # A guard's row count is a real dependency: the counted dataframe has to
    # exist first, so a guard can close a cycle just as a join can.
    inputs: Dict[str, Tuple[str, ...]] = {
        block.name: _guard_inputs(block.when, block.name) for block in pipeline.blocks
    }
    for join in pipeline.joins:
        inputs.setdefault(join.name, join.inputs + _guard_inputs(join.when, join.name))

    order: List[str] = []
    state: Dict[str, int] = {}

    def visit(name: str, trail: Tuple[str, ...]) -> None:
        marker = state.get(name, 0)
        if marker == 2:
            return
        if marker == 1:
            cycle = list(trail[trail.index(name):]) + [name]
            errors.add(
                ErrorCode.DEPENDENCY_CYCLE,
                pointer("pipeline", "joins"),
                "Dataframes form a cycle: {}.".format(" -> ".join(cycle)),
                cycle=cycle,
            )
            return
        state[name] = 1
        for dependency in inputs.get(name, ()):
            if dependency in inputs:
                visit(dependency, trail + (name,))
        state[name] = 2
        order.append(name)

    for name in inputs:
        visit(name, ())
    return order


def _guard_inputs(guard: Optional[GuardSpec], owner: str) -> Tuple[str, ...]:
    """The dataframe a guard counts, as a dependency edge.

    A guard naming its own node is dropped rather than returned as a self-edge.
    `_check_guards` has already reported it as `GUARD_SELF_REFERENCE`, and
    reporting the same mistake again as a cycle would force every consumer of
    these errors to recognise two codes for one defect.
    """
    if guard is not None and guard.kind is GuardKind.ROW_COUNT and guard.dataframe:
        return () if guard.dataframe == owner else (guard.dataframe,)
    return ()


def _check_guards(
    pipeline: PipelineDefinition, producers: Mapping[str, str], errors: ErrorAccumulator
) -> None:
    """Check every `when` guard: what it names, and what it compares (ADR 0006).

    Reported here rather than left to the run because a guard is exactly the
    field whose mistakes hide: a comparison against a value the parameter can
    never hold does not fail, it silently skips a branch, and the pipeline
    "works" while quietly writing nothing.
    """
    declared_types = {parameter.name: parameter.type for parameter in pipeline.parameters}

    owners = (
        [("blocks", index, block.name, block.when) for index, block in enumerate(pipeline.blocks)]
        + [("joins", index, join.name, join.when) for index, join in enumerate(pipeline.joins)]
        # A target may count its own dataframe: "write only if there are rows"
        # is the whole point, so it has no owning node to collide with.
        + [("targets", index, None, target.when) for index, target in enumerate(pipeline.targets)]
    )

    for section, index, owner, guard in owners:
        if guard is None:
            continue
        path = pointer("pipeline", section, index, "when")
        if guard.kind is GuardKind.ROW_COUNT:
            if guard.dataframe not in producers:
                errors.add(
                    ErrorCode.GUARD_REFERENCE_NOT_FOUND,
                    path,
                    "Guard references unknown dataframe {!r}.".format(guard.dataframe),
                    reference=guard.dataframe,
                )
            elif owner is not None and guard.dataframe == owner:
                errors.add(
                    ErrorCode.GUARD_SELF_REFERENCE,
                    path,
                    "Guard on {!r} counts its own rows, which cannot be known "
                    "before it runs.".format(owner),
                    reference=guard.dataframe,
                )
            continue

        if guard.parameter not in declared_types:
            errors.add(
                ErrorCode.GUARD_PARAMETER_NOT_FOUND,
                path,
                "Guard references undeclared parameter {!r}.".format(guard.parameter),
                name=guard.parameter,
            )
            continue

        declared_type = declared_types[guard.parameter]
        _, message = coerce_operand(guard, declared_type, guard.parameter)
        if message is not None:
            errors.add(
                ErrorCode.GUARD_VALUE_TYPE_MISMATCH,
                path,
                message,
                name=guard.parameter,
                expected=declared_type,
            )


def _block_columns(block: BlockSpec, index: int, errors: ErrorAccumulator) -> Optional[Tuple[str, ...]]:
    """Output columns of a block, or None when its schema is discovered at read time."""
    if not block.columns:
        return None
    kept: List[str] = []
    seen: Set[str] = set()
    for position, column in enumerate(block.columns):
        if not column.keep:
            continue
        name = column.output_name
        if name in seen:
            errors.add(
                ErrorCode.DUPLICATE_OUTPUT_COLUMN,
                pointer("pipeline", "blocks", index, "columns", position),
                "Block {!r} produces column {!r} more than once.".format(block.name, name),
                column=name,
            )
        seen.add(name)
        kept.append(name)
    generator = block.generator
    if generator is not None:
        if generator.drop_input:
            kept = [name for name in kept if name != generator.column]
        if not generator.aliases:
            # Spark's default names depend on whether the column is an array or a
            # map (col; key, value) or a struct (inline: its fields), which the
            # document does not say. Unknown until the source is read.
            return None
        for name in generator.aliases:
            if name in kept:
                errors.add(
                    ErrorCode.DUPLICATE_OUTPUT_COLUMN,
                    pointer("pipeline", "blocks", index, "generator", "as"),
                    "The generator produces {!r}, which is already a column of block {!r}; "
                    "name the generated columns with `as`.".format(name, block.name),
                    column=name,
                )
        kept.extend(generator.aliases)
    return tuple(kept)


def _resolve_columns(
    pipeline: PipelineDefinition,
    order: Sequence[str],
    errors: ErrorAccumulator,
) -> Dict[str, Optional[Tuple[str, ...]]]:
    columns: Dict[str, Optional[Tuple[str, ...]]] = {}
    for index, block in enumerate(pipeline.blocks):
        columns[block.name] = _block_columns(block, index, errors)

    joins = {join.name: (index, join) for index, join in enumerate(pipeline.joins)}
    for name in order:
        if name not in joins:
            continue
        index, join = joins[name]
        left = columns.get(join.left)
        if join.is_passthrough:
            # A passthrough changes which rows survive, not which columns exist.
            columns[name] = _grouped(join, index, None if left is None else tuple(left), errors)
            continue
        right = columns.get(join.right)
        if left is None or right is None:
            # An input with an undeclared schema makes the output unknowable
            # until read; downstream key checks are skipped rather than guessed.
            columns[name] = _grouped(join, index, None, errors)
            continue
        if join.type in LEFT_ONLY_JOINS:
            columns[name] = _grouped(join, index, tuple(left), errors)
            continue
        keys = set(join.using)
        shared = (set(left) & set(right)) - keys
        if shared:
            errors.add(
                ErrorCode.AMBIGUOUS_JOIN_OUTPUT,
                pointer("pipeline", "joins", index),
                "Join {!r} would produce ambiguous column(s) {}; alias them in the source blocks.".format(
                    join.name, ", ".join(sorted(shared))
                ),
                columns=sorted(shared),
            )
        joined = tuple(left) + tuple(column for column in right if column not in keys)
        columns[name] = _grouped(join, index, joined, errors)
    return columns


def _grouped(
    join: JoinSpec,
    index: int,
    produced: Optional[Tuple[str, ...]],
    errors: ErrorAccumulator,
) -> Optional[Tuple[str, ...]]:
    """Narrow a node's output to its group keys and aggregates.

    Grouping is the only derivation in the contract that *removes* columns, so
    every downstream check — targets, quality rules, later joins — sees the
    reduced list and reports a dropped column as missing rather than as a Spark
    analysis failure at write time (ADR 0008).

    The keys and aggregated columns are resolved against `produced`, the node's
    output *before* grouping, which is the only point where those names are
    still in scope.
    """
    if not join.is_aggregating:
        return produced

    path = pointer("pipeline", "joins", index)
    if produced is not None:
        available = set(produced)
        for position, key in enumerate(join.group_by):
            if key not in available:
                errors.add(
                    ErrorCode.COLUMN_NOT_FOUND,
                    path + pointer("groupBy", position),
                    "Group key {!r} is not produced by {!r}.".format(key, join.name),
                    column=key,
                    dataframe=join.name,
                )
        for position, aggregate in enumerate(join.aggregates):
            if aggregate.column not in available:
                errors.add(
                    ErrorCode.COLUMN_NOT_FOUND,
                    path + pointer("aggregates", position, "column"),
                    "Aggregate {}({!r}) on {!r} names a column it does not produce.".format(
                        aggregate.function, aggregate.column, join.name
                    ),
                    column=aggregate.column,
                    dataframe=join.name,
                )

    output = join.grouped_output()
    seen: Set[str] = set()
    for position, candidate in enumerate(output):
        if candidate in seen:
            errors.add(
                ErrorCode.DUPLICATE_OUTPUT_COLUMN,
                path + pointer("aggregates", max(position - len(join.group_by), 0)),
                "Grouping {!r} produces column {!r} more than once; alias one of them.".format(
                    join.name, candidate
                ),
                column=candidate,
                dataframe=join.name,
            )
        seen.add(candidate)
    return output


def _check_sources(pipeline: PipelineDefinition, errors: ErrorAccumulator) -> None:
    """Reader options and source SQL, checked before any driver is started.

    Both rules are owned by tables in `etl_engine.sources`, so the validator and
    the readers cannot drift apart: a statement the validator accepts is exactly
    the one the reader will run.
    """
    for index, block in enumerate(pipeline.blocks):
        errors.extend(block_option_errors(block, index))
        source = block.source
        if isinstance(source, DatabaseSource) and source.mode is DatabaseMode.SQL:
            errors.extend(read_only_errors(
                source.sql or "",
                pointer("pipeline", "blocks", index, "source", "sql"),
            ))


def _check_quality(
    pipeline: PipelineDefinition,
    columns: Mapping[str, Optional[Tuple[str, ...]]],
    errors: ErrorAccumulator,
) -> None:
    """Quality rules must name columns that exist, and reject somewhere else.

    A rule against a column the dataframe does not produce is a typo that would
    otherwise surface at read time, on a cluster, hours later. And a dead-letter
    table pointed at its own target would mix rejected rows into the data they
    were rejected from — the one destination it must not be.
    """
    for index, block in enumerate(pipeline.blocks):
        if block.quality is None:
            continue
        _check_quality_block(
            block.quality,
            columns.get(block.name),
            block.name,
            pointer("pipeline", "blocks", index, "quality"),
            errors,
        )

    for index, target in enumerate(pipeline.targets):
        if target.quality is None:
            continue
        path = pointer("pipeline", "targets", index, "quality")
        _check_quality_block(
            target.quality, columns.get(target.block), target.block, path, errors
        )

        dead_letter = target.quality.dead_letter
        if (dead_letter.catalog, dead_letter.table) == (target.catalog, target.table):
            errors.add(
                ErrorCode.UNSUPPORTED_TARGET_COMBINATION,
                path + pointer("deadLetter"),
                "The dead-letter table is the target itself; rejected rows would be "
                "written into the data they were rejected from.",
                table=target.table,
            )


def _check_quality_block(
    quality,
    available: Optional[Tuple[str, ...]],
    dataframe: str,
    path: str,
    errors: ErrorAccumulator,
) -> None:
    seen: Set[str] = set()
    for position, rule in enumerate(quality.columns):
        if rule.name in seen:
            errors.add(
                ErrorCode.DUPLICATE_OUTPUT_COLUMN,
                path + pointer("columns", position),
                "Rule {!r} is declared more than once; its results would be "
                "indistinguishable.".format(rule.name),
                rule=rule.name,
            )
        seen.add(rule.name)

        # An undeclared schema is unknowable until read, so a rule against it is
        # checked at resolution rather than guessed at here.
        if available is not None and rule.column not in available:
            errors.add(
                ErrorCode.COLUMN_NOT_FOUND,
                path + pointer("columns", position, "column"),
                "Quality rule names column {!r}, which {!r} does not produce.".format(
                    rule.column, dataframe
                ),
                column=rule.column,
                dataframe=dataframe,
            )

    for position, rule in enumerate(quality.rows):
        if rule.name in seen:
            errors.add(
                ErrorCode.DUPLICATE_OUTPUT_COLUMN,
                path + pointer("rows", position),
                "Rule {!r} is declared more than once.".format(rule.name),
                rule=rule.name,
            )
        seen.add(rule.name)


def _check_join_keys(
    pipeline: PipelineDefinition,
    columns: Mapping[str, Optional[Tuple[str, ...]]],
    errors: ErrorAccumulator,
) -> None:
    for index, join in enumerate(pipeline.joins):
        for side in ("left", "right"):
            available = columns.get(getattr(join, side))
            if available is None:
                continue
            for position, key in enumerate(join.using):
                if key not in available:
                    errors.add(
                        ErrorCode.JOIN_KEY_NOT_FOUND,
                        pointer("pipeline", "joins", index, "using", position),
                        "Join key {!r} is not produced by {!r}.".format(key, getattr(join, side)),
                        key=key,
                        dataframe=getattr(join, side),
                    )


def _check_targets(
    pipeline: PipelineDefinition,
    columns: Mapping[str, Optional[Tuple[str, ...]]],
    errors: ErrorAccumulator,
) -> None:
    for index, target in enumerate(pipeline.targets):
        load = target.load
        available = columns.get(target.block)
        base = pointer("pipeline", "targets", index, "load")

        def require(names: Iterable[str], label: str) -> None:
            if available is None:
                return
            for name in names:
                if name not in available:
                    errors.add(
                        ErrorCode.TARGET_KEY_NOT_FOUND,
                        base,
                        "{} {!r} is not produced by {!r}.".format(label, name, target.block),
                        column=name,
                        dataframe=target.block,
                    )

        if load.mode is LoadMode.SCD2:
            require(load.keys, "Key")
            require(load.tracked_columns, "Tracked column")
            require([load.effective_from] if load.effective_from else [], "Effective-from column")
            overlap = set(load.keys) & set(load.tracked_columns)
            if overlap:
                errors.add(
                    ErrorCode.UNSUPPORTED_TARGET_COMBINATION,
                    base,
                    "SCD2 keys and tracked columns must be disjoint; {} appear in both.".format(
                        ", ".join(sorted(overlap))
                    ),
                    columns=sorted(overlap),
                )
        elif load.mode is LoadMode.CDC:
            require(load.keys, "Key")
            require([load.operation_column] if load.operation_column else [], "Operation column")
            require([load.sequence_column] if load.sequence_column else [], "Sequence column")
            _check_operation_groups(load.operations, base, errors)
            if target.format is TargetFormat.DELTA:
                # Blueprint §3.5: Delta accepts inserts only in v1.
                mutating = [
                    group for group in ("update", "delete") if load.operations.get(group)
                ]
                if mutating:
                    errors.add(
                        ErrorCode.UNSUPPORTED_TARGET_COMBINATION,
                        base,
                        "Delta CDC accepts inserts only in v1; remove the {} operation(s).".format(
                            ", ".join(mutating)
                        ),
                        operations=mutating,
                    )


def _check_operation_groups(
    operations: Mapping[str, Tuple[str, ...]], base: str, errors: ErrorAccumulator
) -> None:
    seen: Dict[str, str] = {}
    for group in sorted(operations):
        for code in operations[group]:
            if code in seen:
                errors.add(
                    ErrorCode.UNSUPPORTED_TARGET_COMBINATION,
                    base,
                    "Operation code {!r} maps to both {!r} and {!r}.".format(code, seen[code], group),
                    code=code,
                    groups=sorted({seen[code], group}),
                )
            seen[code] = group


def _walk_strings(value: object, path: str) -> Iterable[Tuple[str, str]]:
    if isinstance(value, str):
        yield path, value
    elif isinstance(value, Mapping):
        for key, item in value.items():
            yield from _walk_strings(item, path + "/" + str(key).replace("~", "~0").replace("/", "~1"))
    elif isinstance(value, (list, tuple)):
        for index, item in enumerate(value):
            yield from _walk_strings(item, "{}/{}".format(path, index))


def _check_placeholders(pipeline: PipelineDefinition, errors: ErrorAccumulator) -> None:
    declared = {parameter.name for parameter in pipeline.parameters}
    document = pipeline.to_dict()
    for path, text in _walk_strings(document, ""):
        for match in PLACEHOLDER.finditer(text):
            name = match.group(1)
            if name not in declared:
                errors.add(
                    ErrorCode.PARAMETER_NOT_DECLARED,
                    path,
                    "Placeholder ${{{}}} is not a declared parameter.".format(name),
                    name=name,
                )


def _check_inline_credentials(pipeline: PipelineDefinition, errors: ErrorAccumulator) -> None:
    """Reject secret-like keys anywhere in the document, not just reader options.

    The schema guards `options`; this catches the same names wherever an author
    puts them, which is what the contract actually promises.
    """

    def walk(value: object, path: str) -> None:
        if isinstance(value, Mapping):
            for key, item in value.items():
                child = path + "/" + str(key).replace("~", "~0").replace("/", "~1")
                if SECRET_KEY.search(str(key)):
                    errors.add(
                        ErrorCode.INLINE_CREDENTIAL,
                        child,
                        "Field {!r} looks like a credential; use a named connection instead.".format(key),
                        field=str(key),
                    )
                walk(item, child)
        elif isinstance(value, (list, tuple)):
            for index, item in enumerate(value):
                walk(item, "{}/{}".format(path, index))

    walk(pipeline.to_dict(), "")


def _check_transforms(
    pipeline: PipelineDefinition, registry: Mapping[str, object], errors: ErrorAccumulator
) -> None:
    known = {function["name"]: function for function in registry.get("functions", ())}
    for block_index, block in enumerate(pipeline.blocks):
        for column_index, column in enumerate(block.columns):
            if column.transform is None:
                continue
            path = pointer(
                "pipeline", "blocks", block_index, "columns", column_index, "transform", "fn"
            )
            if is_window_function(column.transform.function):
                # A window function is not a scalar one and is not in `functions`;
                # whether it is used correctly (clause, ordering, arguments) is
                # answered by window_problems in _check_contract_features.
                continue
            function = known.get(column.transform.function)
            if function is None:
                errors.add(
                    ErrorCode.UNKNOWN_TRANSFORM,
                    path,
                    "Transform {!r} is not in the registry.".format(column.transform.function),
                    function=column.transform.function,
                )
                continue
            if not function.get("enabled", True):
                errors.add(
                    ErrorCode.TRANSFORM_DISABLED,
                    path,
                    "Transform {!r} is disabled: {}.".format(
                        column.transform.function, function.get("disabledReason", "not permitted")
                    ),
                    function=column.transform.function,
                )
                continue
            if function.get("curated", True):
                _check_transform_arguments(column.transform, function, path, errors)
    _check_aggregate_names(pipeline, registry, errors)


def _check_aggregate_names(
    pipeline: PipelineDefinition, registry: Mapping[str, object], errors: ErrorAccumulator
) -> None:
    """A join's aggregates come from the registry's `aggregates`, not `functions`.

    The two vocabularies are separate lists (ADR 0002, ADR 0008). Naming a
    transform here is the mistake this catches, and the message says so rather
    than reporting an unknown name: `lower` is a real function, just not one
    that reduces a group.
    """
    known = {entry["name"]: entry for entry in registry.get("aggregates", ())}
    transforms = {function["name"] for function in registry.get("functions", ())}
    for join_index, join in enumerate(pipeline.joins):
        for position, aggregate in enumerate(join.aggregates):
            path = pointer("pipeline", "joins", join_index, "aggregates", position, "fn")
            entry = known.get(aggregate.function)
            if entry is None:
                if aggregate.function in transforms:
                    errors.add(
                        ErrorCode.UNKNOWN_AGGREGATE,
                        path,
                        "{!r} is a transform, not an aggregate; it has no group to reduce. "
                        "Apply it in a block's column transform instead.".format(
                            aggregate.function
                        ),
                        aggregate=aggregate.function,
                    )
                else:
                    errors.add(
                        ErrorCode.UNKNOWN_AGGREGATE,
                        path,
                        "Aggregate {!r} is not in the registry.".format(aggregate.function),
                        aggregate=aggregate.function,
                    )
                continue
            if not entry.get("enabled", True):
                errors.add(
                    ErrorCode.AGGREGATE_DISABLED,
                    path,
                    "Aggregate {!r} is disabled: {}.".format(
                        aggregate.function, entry.get("disabledReason", "not permitted")
                    ),
                    aggregate=aggregate.function,
                )


def _json_type(value: object) -> str:
    """The JSON-facing type of a literal, as the registry names them."""
    if value is None:
        return "null"
    # bool before int: in Python a bool *is* an int, and `true` must not pass
    # as an integer argument.
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "number"
    return "string"


def _check_argument_value(
    argument, specification: Mapping[str, object], path: str, errors: ErrorAccumulator
) -> None:
    """Type and constraint checks for one literal argument.

    A column reference carries no value to check — whether it resolves is a
    resolution-stage question, answered against a real dataframe.
    """
    if str(argument.kind) != "literal":
        return

    name = specification["name"]
    types = list(specification.get("types", ()))
    actual = _json_type(argument.value)
    # An integer satisfies a `number` argument; the reverse does not hold,
    # because rounding a supplied 1.5 to 1 would change what was authored.
    if types and actual not in types and not (actual == "integer" and "number" in types):
        errors.add(
            ErrorCode.TRANSFORM_ARGUMENT_TYPE,
            path,
            "Argument {!r} must be {}, not {}.".format(name, " or ".join(types), actual),
            expected=types,
            supplied=actual,
        )
        return

    allowed = specification.get("enum")
    if allowed is not None and argument.value not in allowed:
        errors.add(
            ErrorCode.TRANSFORM_ARGUMENT_VALUE,
            path,
            "Argument {!r} must be one of {}.".format(name, ", ".join(map(str, allowed))),
            allowed=list(allowed),
            supplied=argument.value,
        )

    minimum = specification.get("minimum")
    if minimum is not None and isinstance(argument.value, (int, float)) and argument.value < minimum:
        errors.add(
            ErrorCode.TRANSFORM_ARGUMENT_VALUE,
            path,
            "Argument {!r} must be at least {}.".format(name, minimum),
            minimum=minimum,
            supplied=argument.value,
        )

    maximum = specification.get("maximum")
    if maximum is not None and isinstance(argument.value, (int, float)) and argument.value > maximum:
        errors.add(
            ErrorCode.TRANSFORM_ARGUMENT_VALUE,
            path,
            "Argument {!r} must be at most {}.".format(name, maximum),
            maximum=maximum,
            supplied=argument.value,
        )

    pattern = specification.get("pattern")
    if pattern is not None and isinstance(argument.value, str) and not re.search(pattern, argument.value):
        errors.add(
            ErrorCode.TRANSFORM_ARGUMENT_VALUE,
            path,
            "Argument {!r} does not match {}.".format(name, pattern),
            pattern=pattern,
        )


def _check_transform_arguments(transform, function, path: str, errors: ErrorAccumulator) -> None:
    """Arity, kind and value checks, which only a curated signature makes possible.

    The editor runs the same rules from the same registry while an author types
    (ui/src/state/registry.ts). Checking arity and kind but not the value would
    leave the two disagreeing about the same document, which is the one thing a
    shared contract exists to prevent.
    """
    declared = list(function.get("arguments", ()))
    variadic = bool(declared) and declared[-1].get("variadic", False)
    required = [argument for argument in declared if argument["required"]]
    supplied = list(transform.arguments)

    if len(supplied) < len(required) or (not variadic and len(supplied) > len(declared)):
        errors.add(
            ErrorCode.TRANSFORM_ARGUMENT_COUNT,
            path,
            "Transform {!r} takes {} argument(s) but {} were supplied.".format(
                function["name"], len(declared), len(supplied)
            ),
            expected=len(declared),
            supplied=len(supplied),
        )
        return

    for index, argument in enumerate(supplied):
        specification = declared[min(index, len(declared) - 1)] if declared else None
        if specification is None:
            continue
        argument_path = "{}/args/{}".format(path.rsplit("/", 1)[0], index)
        allowed = specification["kind"]
        if allowed not in ("literal-or-column", "any") and str(argument.kind) != allowed:
            errors.add(
                ErrorCode.TRANSFORM_ARGUMENT_KIND,
                argument_path,
                "Argument {!r} must be a {}.".format(specification["name"], allowed),
                expected=allowed,
                supplied=str(argument.kind),
            )
            continue
        _check_argument_value(argument, specification, argument_path, errors)


def _check_runtime_parameters(
    pipeline: PipelineDefinition, supplied: Mapping[str, object], errors: ErrorAccumulator
) -> None:
    declared = {parameter.name for parameter in pipeline.parameters}
    for name in sorted(declared - set(supplied)):
        errors.add(
            ErrorCode.PARAMETER_MISSING_VALUE,
            pointer("pipeline", "parameters"),
            "Parameter {!r} was declared but no value was supplied.".format(name),
            name=name,
        )
    for name in sorted(set(supplied) - declared):
        errors.add(
            ErrorCode.PARAMETER_NOT_DECLARED,
            pointer("pipeline", "parameters"),
            "Value supplied for undeclared parameter {!r}.".format(name),
            name=name,
        )


def _collect_warnings(
    pipeline: PipelineDefinition, producers: Mapping[str, str], warnings: ErrorAccumulator
) -> None:
    consumed: Set[str] = set()
    for join in pipeline.joins:
        consumed.update({join.left, join.right})
    consumed.update(target.block for target in pipeline.targets)

    for index, block in enumerate(pipeline.blocks):
        if block.name not in consumed:
            warnings.add(
                ErrorCode.TARGET_REFERENCE_NOT_FOUND,
                pointer("pipeline", "blocks", index, "name"),
                "Block {!r} is never joined or written; it will be read for nothing.".format(block.name),
                name=block.name,
            )
    if pipeline.design is not None:
        nodes = pipeline.design.get("nodes", {})
        for name in sorted(set(nodes) - set(producers)):
            warnings.add(
                ErrorCode.JOIN_REFERENCE_NOT_FOUND,
                pointer("pipeline", "design", "nodes", name),
                "Design position {!r} does not match any dataframe.".format(name),
                name=name,
            )
