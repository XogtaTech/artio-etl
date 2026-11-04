"""Execution planning: build the dataframe DAG, order it, decide caching.

No Spark imports (blueprint §7). The plan is a pure function of the definition,
which is what lets it be a golden-test artifact and a debugging aid.

Ordering is deterministic. Kahn's algorithm alone leaves ties, and a plan whose
node order shifts between runs is useless as a golden file, so declaration index
breaks every tie.

Guards (ADR 0006) are resolved here when they can be. Given run parameters, a
`parameter` guard is settled before Spark starts and the plan records the node
as skipped with the reason — so a reviewer sees a pipeline's real shape for a
given set of values without executing anything. A `rowCount` guard cannot be
settled without data, so its node stays in the plan marked `conditional` and the
executor decides. Either way the guard's dataframe reference is an ordinary
dependency edge, which is what makes it participate in ordering, in cycle
detection, and in the cache ledger's consumer counting.

One naming note: the blueprint's §7.2 example prints `PIPELINE_CYCLE`, but a
cycle is the same defect the semantic validator already reports as
`DEPENDENCY_CYCLE`. Two codes for one condition would force every consumer to
handle both, so the existing code is reused and the planner acts as a backstop
for callers that skip semantic validation.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

from etl_engine.errors import (
    ErrorCode,
    SemanticValidationError,
    ValidationError,
    pointer,
)
from etl_engine.guards import (
    GuardEvaluationError,
    dependency_reason,
    evaluate,
    resolvable_at_plan_time,
    skip_reason,
)
from etl_engine.models import GuardKind, GuardSpec, PipelineDefinition
from etl_engine.parameters import TypedValue

BLOCK = "block"
JOIN = "join"


@dataclass(frozen=True, slots=True)
class PlanNode:
    name: str
    kind: str
    dependencies: Tuple[str, ...]
    consumer_count: int
    cache: bool
    cache_reason: Optional[str] = None
    #: The guard, if any, whether or not it has been resolved.
    guard: Optional[GuardSpec] = None
    #: Resolved false before the run: this node will not execute.
    skipped: bool = False
    skip_reason: Optional[str] = None
    #: Guarded but unresolved — the executor decides.
    conditional: bool = False


@dataclass(frozen=True, slots=True)
class PlannedTarget:
    block: str
    format: str
    catalog: str
    table: str
    mode: str
    guard: Optional[GuardSpec] = None
    skipped: bool = False
    skip_reason: Optional[str] = None
    conditional: bool = False


@dataclass(frozen=True, slots=True)
class ExecutionPlan:
    pipeline_name: str
    nodes: Tuple[PlanNode, ...]
    targets: Tuple[PlannedTarget, ...]

    def node(self, name: str) -> PlanNode:
        for candidate in self.nodes:
            if candidate.name == name:
                return candidate
        raise KeyError(name)

    @property
    def order(self) -> Tuple[str, ...]:
        return tuple(node.name for node in self.nodes)

    def cached(self) -> Tuple[str, ...]:
        return tuple(node.name for node in self.nodes if node.cache)

    def skipped_nodes(self) -> Tuple[str, ...]:
        """Nodes a guard has already ruled out, in plan order."""
        return tuple(node.name for node in self.nodes if node.skipped)


def guard_edge(guard: Optional[GuardSpec]) -> Optional[str]:
    """The dataframe a guard reads, if it reads one.

    A `rowCount` guard is a consumer like any other: it forces the counted
    dataframe to exist first, and its count is one of the consumptions the cache
    ledger waits for. Returning it here is what puts it in `dependencies`, and
    therefore into ordering, cycle detection and consumer counting at once.
    """
    if guard is not None and guard.kind is GuardKind.ROW_COUNT:
        return guard.dataframe
    return None


def build_plan(
    pipeline: PipelineDefinition,
    parameters: Optional[Mapping[str, TypedValue]] = None,
) -> ExecutionPlan:
    """Build the ordered plan, raising on unresolved references or cycles.

    Supplying `parameters` lets parameter guards resolve here, which is what
    makes a plan show the branch a given run will actually take. Without them
    the plan is still correct — a guarded node is reported as conditional
    rather than as decided.
    """
    declaration_index: Dict[str, int] = {}
    dependencies: Dict[str, Tuple[str, ...]] = {}
    kinds: Dict[str, str] = {}
    explicit_cache: Dict[str, Optional[bool]] = {}
    node_guards: Dict[str, Optional[GuardSpec]] = {}

    for index, block in enumerate(pipeline.blocks):
        declaration_index.setdefault(block.name, index)
        edge = guard_edge(block.when)
        dependencies.setdefault(block.name, (edge,) if edge else ())
        kinds.setdefault(block.name, BLOCK)
        explicit_cache.setdefault(block.name, block.cache)
        node_guards.setdefault(block.name, block.when)

    offset = len(pipeline.blocks)
    for index, join in enumerate(pipeline.joins):
        declaration_index.setdefault(join.name, offset + index)
        # Both edges are retained even for a self-join, because each side is a
        # separate consumption of the input; a guard's count is a third. A
        # passthrough reads one input, so `inputs` decides arity (ADR 0007).
        edge = guard_edge(join.when)
        dependencies.setdefault(join.name, join.inputs + ((edge,) if edge else ()))
        kinds.setdefault(join.name, JOIN)
        explicit_cache.setdefault(join.name, None)
        node_guards.setdefault(join.name, join.when)

    _check_references(pipeline, dependencies, node_guards)
    order = _topological_order(dependencies, declaration_index, pipeline)

    declared_types = {parameter.name: parameter.type for parameter in pipeline.parameters}
    skipped, conditional = _resolve_guards(
        order, dependencies, node_guards, parameters, declared_types
    )
    target_states = _resolve_target_guards(pipeline, skipped, parameters, declared_types)

    # Counted after pruning: a skipped consumer never reads its input, and
    # counting it would hold that input in cache for the rest of the run.
    consumers = _count_consumers(pipeline, dependencies, skipped, target_states)

    nodes = []
    for name in order:
        count = consumers.get(name, 0)
        forced = explicit_cache.get(name) is True
        cache = forced or count > 1
        reason = None
        if forced:
            reason = "explicit"
        elif count > 1:
            reason = "consumed {} times".format(count)
        ruled_out = name in skipped
        nodes.append(
            PlanNode(
                name=name,
                kind=kinds[name],
                dependencies=dependencies[name],
                consumer_count=count,
                # A node already ruled out produces no frame, so caching it is
                # meaningless whatever its consumer count says.
                cache=cache and not ruled_out,
                cache_reason=None if ruled_out else reason,
                guard=node_guards.get(name),
                skipped=ruled_out,
                skip_reason=skipped.get(name),
                conditional=name in conditional,
            )
        )

    targets = tuple(
        PlannedTarget(
            block=target.block,
            format=str(target.format),
            catalog=target.catalog,
            table=target.table,
            mode=str(target.load.mode),
            guard=target.when,
            skipped=state[0] is not None,
            skip_reason=state[0],
            conditional=state[1],
        )
        for target, state in zip(pipeline.targets, target_states)
    )
    return ExecutionPlan(pipeline_name=pipeline.name, nodes=tuple(nodes), targets=targets)


def _evaluate_or_raise(
    guard: GuardSpec,
    parameters: Mapping[str, TypedValue],
    declared_types: Mapping[str, str],
    path: str,
) -> bool:
    """Resolve a parameter guard, reporting a bad comparison as a typed error.

    The semantic validator checks these long before a run reaches the planner,
    so arriving here with a bad guard means validation was skipped — which is
    exactly when a typed error beats a `TypeError` from three frames down.
    """
    try:
        return evaluate(guard, parameters, declared_types)
    except GuardEvaluationError as failure:
        code = (
            ErrorCode.GUARD_PARAMETER_NOT_FOUND
            if guard.parameter not in parameters
            else ErrorCode.GUARD_VALUE_TYPE_MISMATCH
        )
        raise SemanticValidationError([
            ValidationError(code, path, str(failure), {"guard": guard.describe()})
        ]) from failure


def _resolve_guards(
    order: Sequence[str],
    dependencies: Mapping[str, Tuple[str, ...]],
    node_guards: Mapping[str, Optional[GuardSpec]],
    parameters: Optional[Mapping[str, TypedValue]],
    declared_types: Mapping[str, str],
) -> Tuple[Dict[str, str], set]:
    """Decide which nodes are ruled out and which stay open.

    Walked in topological order, so every input has been decided before the node
    that reads it and skipping propagates in a single pass.
    """
    skipped: Dict[str, str] = {}
    conditional: set = set()

    for position, name in enumerate(order):
        upstream = next((edge for edge in dependencies.get(name, ()) if edge in skipped), None)
        if upstream is not None:
            skipped[name] = dependency_reason(upstream)
            continue
        guard = node_guards.get(name)
        if guard is None:
            continue
        if resolvable_at_plan_time(guard) and parameters is not None:
            path = pointer("pipeline", "blocks", position, "when")
            if not _evaluate_or_raise(guard, parameters, declared_types, path):
                skipped[name] = skip_reason(guard)
        else:
            conditional.add(name)
    return skipped, conditional


def _resolve_target_guards(
    pipeline: PipelineDefinition,
    skipped: Mapping[str, str],
    parameters: Optional[Mapping[str, TypedValue]],
    declared_types: Mapping[str, str],
) -> List[Tuple[Optional[str], bool]]:
    """`(skip reason or None, still conditional)` per target, in declaration order."""
    states: List[Tuple[Optional[str], bool]] = []
    for index, target in enumerate(pipeline.targets):
        guard = target.when
        edge = guard_edge(guard)
        if target.block in skipped:
            states.append((dependency_reason(target.block), False))
        elif edge is not None and edge in skipped:
            states.append((dependency_reason(edge), False))
        elif guard is None:
            states.append((None, False))
        elif resolvable_at_plan_time(guard) and parameters is not None:
            path = pointer("pipeline", "targets", index, "when")
            met = _evaluate_or_raise(guard, parameters, declared_types, path)
            states.append((None if met else skip_reason(guard), False))
        else:
            states.append((None, True))
    return states


def _check_references(
    pipeline: PipelineDefinition,
    nodes: Mapping[str, Tuple[str, ...]],
    node_guards: Mapping[str, Optional[GuardSpec]],
) -> None:
    errors: List[ValidationError] = []
    for index, join in enumerate(pipeline.joins):
        for side in ("left", "right"):
            reference = getattr(join, side)
            if reference is None:
                continue
            if reference not in nodes:
                errors.append(ValidationError(
                    ErrorCode.JOIN_REFERENCE_NOT_FOUND,
                    pointer("pipeline", "joins", index, side),
                    "Join {!r} references unknown dataframe {!r}.".format(join.name, reference),
                    {"reference": reference},
                ))
    for index, target in enumerate(pipeline.targets):
        if target.block not in nodes:
            errors.append(ValidationError(
                ErrorCode.TARGET_REFERENCE_NOT_FOUND,
                pointer("pipeline", "targets", index, "block"),
                "Target references unknown dataframe {!r}.".format(target.block),
                {"reference": target.block},
            ))
        errors.extend(
            _guard_reference_errors(
                target.when, None, pointer("pipeline", "targets", index, "when"), nodes
            )
        )

    collections = (("blocks", pipeline.blocks), ("joins", pipeline.joins))
    for section, declared in collections:
        for index, item in enumerate(declared):
            errors.extend(
                _guard_reference_errors(
                    node_guards.get(item.name),
                    item.name,
                    pointer("pipeline", section, index, "when"),
                    nodes,
                )
            )
    if errors:
        raise SemanticValidationError(errors)


def _guard_reference_errors(
    guard: Optional[GuardSpec],
    owner: Optional[str],
    path: str,
    nodes: Mapping[str, Tuple[str, ...]],
) -> List[ValidationError]:
    """Check a guard's dataframe reference.

    A target may count its own dataframe — "write only if there are rows" is the
    common case. A block or join may not: it would have to exist before itself,
    and reporting that as a dependency cycle would describe the mechanism rather
    than the mistake.
    """
    reference = guard_edge(guard)
    if reference is None:
        return []
    if reference not in nodes:
        return [ValidationError(
            ErrorCode.GUARD_REFERENCE_NOT_FOUND,
            path,
            "Guard references unknown dataframe {!r}.".format(reference),
            {"reference": reference},
        )]
    if owner is not None and reference == owner:
        return [ValidationError(
            ErrorCode.GUARD_SELF_REFERENCE,
            path,
            "Guard on {!r} counts its own rows, which cannot be known before it "
            "runs.".format(owner),
            {"reference": reference},
        )]
    return []


def _topological_order(
    dependencies: Mapping[str, Tuple[str, ...]],
    declaration_index: Mapping[str, int],
    pipeline: PipelineDefinition,
) -> List[str]:
    """Kahn's algorithm; declaration index is the tie-breaker for stability."""
    remaining: Dict[str, int] = {
        name: len({edge for edge in edges if edge != name}) + sum(
            1 for edge in edges if edge == name
        )
        for name, edges in dependencies.items()
    }
    dependents: Dict[str, List[str]] = {name: [] for name in dependencies}
    for name, edges in dependencies.items():
        for edge in edges:
            dependents.setdefault(edge, []).append(name)

    ready = sorted(
        (name for name, count in remaining.items() if count == 0),
        key=lambda name: declaration_index[name],
    )
    order: List[str] = []
    while ready:
        name = ready.pop(0)
        order.append(name)
        for dependent in dependents.get(name, ()):
            remaining[dependent] -= 1
            if remaining[dependent] == 0:
                ready.append(dependent)
                ready.sort(key=lambda item: declaration_index[item])

    if len(order) != len(dependencies):
        unresolved = {name for name in dependencies if name not in set(order)}
        raise SemanticValidationError([_cycle_error(dependencies, unresolved, pipeline)])
    return order


def _cycle_error(
    dependencies: Mapping[str, Tuple[str, ...]],
    unresolved: set,
    pipeline: PipelineDefinition,
) -> ValidationError:
    """Report one concrete cycle path rather than the whole unresolved set."""
    state: Dict[str, int] = {}
    path: List[str] = []
    found: List[str] = []

    def visit(name: str) -> bool:
        if state.get(name) == 1:
            found.extend(path[path.index(name):] + [name])
            return True
        if state.get(name) == 2:
            return False
        state[name] = 1
        path.append(name)
        for edge in dependencies.get(name, ()):
            if edge in unresolved and visit(edge):
                return True
        path.pop()
        state[name] = 2
        return False

    for name in sorted(unresolved):
        if visit(name):
            break

    trail = " -> ".join(found) if found else " -> ".join(sorted(unresolved))
    return ValidationError(
        ErrorCode.DEPENDENCY_CYCLE,
        pointer("pipeline", "joins"),
        "Dataframes form a cycle: {}.".format(trail),
        {"cycle": found or sorted(unresolved)},
    )


def _count_consumers(
    pipeline: PipelineDefinition,
    dependencies: Mapping[str, Tuple[str, ...]],
    skipped: Mapping[str, str],
    target_states: Sequence[Tuple[Optional[str], bool]],
) -> Dict[str, int]:
    """Every dependency edge and every target reference is one consumption.

    A self-join contributes two, which is what makes its input cacheable and
    what the executor's counter must decrement twice. A target that counts its
    own dataframe to decide whether to write also contributes two — the count
    and the write — and the executor settles both.

    Consumers already ruled out contribute nothing. Counting them would leave
    an input cached with a consumer that is never coming (ADR 0003).
    """
    counts: Dict[str, int] = {name: 0 for name in dependencies}
    for name, edges in dependencies.items():
        if name in skipped:
            continue
        for edge in edges:
            if edge in counts:
                counts[edge] += 1
    for target, (reason, _) in zip(pipeline.targets, target_states):
        if reason is not None:
            continue
        if target.block in counts:
            counts[target.block] += 1
        edge = guard_edge(target.when)
        if edge is not None and edge in counts:
            counts[edge] += 1
    return counts
