"""Execution planning: build the dataframe DAG, order it, decide caching.

No Spark imports (blueprint §7). The plan is a pure function of the definition,
which is what lets it be a golden-test artifact and a debugging aid.

Ordering is deterministic. Kahn's algorithm alone leaves ties, and a plan whose
node order shifts between runs is useless as a golden file, so declaration index
breaks every tie.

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
from etl_engine.models import PipelineDefinition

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


@dataclass(frozen=True, slots=True)
class PlannedTarget:
    block: str
    format: str
    catalog: str
    table: str
    mode: str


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


def build_plan(pipeline: PipelineDefinition) -> ExecutionPlan:
    """Build the ordered plan, raising on unresolved references or cycles."""
    declaration_index: Dict[str, int] = {}
    dependencies: Dict[str, Tuple[str, ...]] = {}
    kinds: Dict[str, str] = {}
    explicit_cache: Dict[str, Optional[bool]] = {}

    for index, block in enumerate(pipeline.blocks):
        declaration_index.setdefault(block.name, index)
        dependencies.setdefault(block.name, ())
        kinds.setdefault(block.name, BLOCK)
        explicit_cache.setdefault(block.name, block.cache)

    offset = len(pipeline.blocks)
    for index, join in enumerate(pipeline.joins):
        declaration_index.setdefault(join.name, offset + index)
        # Both edges are retained even for a self-join, because each side is a
        # separate consumption of the input.
        dependencies.setdefault(join.name, (join.left, join.right))
        kinds.setdefault(join.name, JOIN)
        explicit_cache.setdefault(join.name, None)

    _check_references(pipeline, dependencies)
    order = _topological_order(dependencies, declaration_index, pipeline)
    consumers = _count_consumers(pipeline, dependencies)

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
        nodes.append(
            PlanNode(
                name=name,
                kind=kinds[name],
                dependencies=dependencies[name],
                consumer_count=count,
                cache=cache,
                cache_reason=reason,
            )
        )

    targets = tuple(
        PlannedTarget(
            block=target.block,
            format=str(target.format),
            catalog=target.catalog,
            table=target.table,
            mode=str(target.load.mode),
        )
        for target in pipeline.targets
    )
    return ExecutionPlan(pipeline_name=pipeline.name, nodes=tuple(nodes), targets=targets)


def _check_references(pipeline: PipelineDefinition, nodes: Mapping[str, Tuple[str, ...]]) -> None:
    errors: List[ValidationError] = []
    for index, join in enumerate(pipeline.joins):
        for side in ("left", "right"):
            reference = getattr(join, side)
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
    if errors:
        raise SemanticValidationError(errors)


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
    pipeline: PipelineDefinition, dependencies: Mapping[str, Tuple[str, ...]]
) -> Dict[str, int]:
    """Every dependency edge and every target reference is one consumption.

    A self-join contributes two, which is what makes its input cacheable and
    what the executor's counter must decrement twice.
    """
    counts: Dict[str, int] = {name: 0 for name in dependencies}
    for edges in dependencies.values():
        for edge in edges:
            if edge in counts:
                counts[edge] += 1
    for target in pipeline.targets:
        if target.block in counts:
            counts[target.block] += 1
    return counts
