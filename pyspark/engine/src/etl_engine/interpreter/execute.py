"""Node execution and cache release (blueprint row 19, §7.3 and §8).

Orchestration is written against ports — a source reader, a target writer — so
a real run and a dry run share this file exactly. Only acquisition and
persistence differ, which is what makes "dry-run uses the same executor" a
property of the code rather than a promise in a document.

The cache ledger is the part worth reading carefully. The planner decides *what*
to cache; this module decides *when to let go*. Every dependency edge and every
target reference is one consumption, so a dataframe is unpersisted the moment
its last consumer finishes rather than at the end of the run. A self-join
consumes its input twice and decrements twice. On failure every cached frame is
released before the error propagates, because an aborted run that leaves blocks
pinned in the executors' storage memory degrades the next one.

Spark is imported lazily and only for the join path, so a caller can import this
module to inspect its types without paying for a JVM.
"""

from __future__ import annotations

import re
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Mapping, Optional, Protocol, Sequence, Tuple

from etl_engine.errors import (
    ErrorCode,
    RegistryValidationError,
    ResolutionError,
    RuntimeExecutionError,
    ValidationError,
    pointer,
)
from etl_engine.guards import (
    compare,
    dependency_reason,
    evaluate,
    skip_reason as guard_skip_reason,
)
from etl_engine.interpreter.plan import BLOCK, JOIN, ExecutionPlan, guard_edge
from etl_engine.models import (
    BlockSpec,
    GuardKind,
    GuardSpec,
    JoinSpec,
    JoinType,
    PipelineDefinition,
    TargetSpec,
)
from etl_engine.parameters import TypedValue, render_sql
from etl_engine.sources.base import ArtifactMap, verify_discovered_schema
from etl_engine.transforms.aggregate import apply_grouping
from etl_engine.guarantees import check_exact_numbers
from etl_engine.transforms.apply import apply_block

#: Spark's name for each join type. Semi and anti joins keep only left columns.
JOIN_HOW: Mapping[JoinType, str] = {
    JoinType.INNER: "inner",
    JoinType.LEFT: "left",
    JoinType.RIGHT: "right",
    JoinType.FULL: "full",
    JoinType.CROSS: "cross",
    JoinType.SEMI: "left_semi",
    JoinType.ANTI: "left_anti",
}

#: Joins that contribute only their left input's columns downstream. A
#: passthrough has no other input to contribute one.
LEFT_ONLY_JOINS = frozenset({JoinType.SEMI, JoinType.ANTI, JoinType.PASSTHROUGH})

SUCCEEDED = "succeeded"
FAILED = "failed"
#: A guard ruled this stage out. Not a failure: the run goes on and succeeds.
SKIPPED = "skipped"


class SourceReader(Protocol):
    def read(self, block: BlockSpec, artifacts: ArtifactMap) -> Any:
        ...


class TargetWriter(Protocol):
    def write(self, dataframe: Any, target: TargetSpec) -> "WriteResult":
        ...


@dataclass(frozen=True, slots=True)
class WriteResult:
    """What a writer reports back.

    `rows_written` is optional because counting rows can cost an extra Spark
    action (blueprint §12); a writer supplies it only when the format hands it
    over for free.
    """

    rows_written: Optional[int] = None
    details: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class StageResult:
    name: str
    kind: str
    status: str
    duration_seconds: float
    rows_written: Optional[int] = None
    cached: bool = False
    #: Why a guard ruled this stage out, in the guard's own terms.
    skip_reason: Optional[str] = None
    details: Mapping[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict:
        result = {
            "name": self.name,
            "kind": self.kind,
            "status": self.status,
            "durationSeconds": round(self.duration_seconds, 6),
            "cached": self.cached,
        }
        if self.rows_written is not None:
            result["rowsWritten"] = self.rows_written
        if self.skip_reason is not None:
            result["skipReason"] = self.skip_reason
        return result


@dataclass(frozen=True, slots=True)
class ExecutionResult:
    pipeline_name: str
    status: str
    stages: Tuple[StageResult, ...]
    #: One report per dataframe that declared quality rules.
    quality: Tuple[Any, ...] = ()

    def stage(self, name: str) -> StageResult:
        for candidate in self.stages:
            if candidate.name == name:
                return candidate
        raise KeyError(name)

    def skipped(self) -> Tuple[str, ...]:
        """Stages a guard ruled out, in the order they were reached."""
        return tuple(stage.name for stage in self.stages if stage.status == SKIPPED)

    def to_dict(self) -> dict:
        record = {
            "pipeline": self.pipeline_name,
            "status": self.status,
            "stages": [stage.to_dict() for stage in self.stages],
        }
        if self.quality:
            record["quality"] = [report.to_dict() for report in self.quality]
        return record


class CacheLedger:
    """Tracks remaining consumers and releases a frame when it reaches zero.

    Consumption is counted at **materialization**, not at plan position: Spark
    is lazy, and a cached block is only populated when a target write forces it.
    Decrementing when a join is *constructed* would unpersist the input before
    anything had been cached, which is why a completed write is the only event
    that moves this ledger. A node whose count reaches zero retires and passes
    one consumption on to each of its own dependencies, so releases cascade
    upstream in the order the data actually stopped being needed. See
    ADR 0003.
    """

    def __init__(self, plan: ExecutionPlan) -> None:
        self._remaining: Dict[str, int] = {
            node.name: node.consumer_count for node in plan.nodes
        }
        self._dependencies: Dict[str, Tuple[str, ...]] = {
            node.name: node.dependencies for node in plan.nodes
        }
        self._cached: Dict[str, Any] = {}
        self._retired: set = set()
        self.released: List[str] = []

    def hold(self, name: str, frame: Any) -> None:
        """Record a frame as cached so it can be released later."""
        self._cached[name] = frame

    def finish(self, name: str) -> None:
        """Count one completed consumption, retiring the node at zero."""
        if name not in self._remaining:
            return
        self._remaining[name] -= 1
        if self._remaining[name] <= 0:
            self._retire(name)

    def _retire(self, name: str) -> None:
        if name in self._retired:
            return
        self._retired.add(name)
        self.release(name)
        # This node will never be read again, so its inputs have one fewer
        # consumer. A self-join lists its input twice and decrements twice.
        for dependency in self._dependencies.get(name, ()):
            self.finish(dependency)

    def skip(self, name: str) -> None:
        """Retire a node that will not run.

        A skipped node consumes nothing, so retiring it now passes one
        consumption to each of its inputs exactly as a completed write does —
        which is what lets a skipped branch release its inputs instead of
        pinning them in executor memory for the rest of the run (ADR 0003).

        Only for nodes skipped at *run* time. A node the planner already ruled
        out contributed no edges to the consumer counts, so retiring it here
        would decrement inputs that were never counted for it.
        """
        self._retire(name)

    def release(self, name: str) -> None:
        frame = self._cached.pop(name, None)
        if frame is None:
            return
        _unpersist(frame)
        self.released.append(name)

    def release_all(self) -> None:
        """End-of-run and failure cleanup: nothing stays pinned afterwards."""
        for name in list(self._cached):
            self.release(name)

    @property
    def held(self) -> Tuple[str, ...]:
        return tuple(sorted(self._cached))

    def remaining(self, name: str) -> int:
        return self._remaining.get(name, 0)


def _unpersist(frame: Any) -> None:
    unpersist = getattr(frame, "unpersist", None)
    if callable(unpersist):
        unpersist()


def execute_plan(
    plan: ExecutionPlan,
    pipeline: PipelineDefinition,
    reader: SourceReader,
    writer: TargetWriter,
    registry: Mapping[str, Any],
    artifacts: Optional[ArtifactMap] = None,
    parameters: Optional[Mapping[str, TypedValue]] = None,
    clock: Callable[[], float] = time.monotonic,
    on_stage: Optional[Callable[[StageResult], None]] = None,
    quality: Optional[Any] = None,
    run_id: Optional[str] = None,
    resolve_data_guards: bool = True,
    reveal: bool = True,
) -> ExecutionResult:
    """Run every node in plan order, then every target in declaration order.

    `on_stage` is called as each stage settles, including the one that fails.
    A failed run raises, so its stages would otherwise be lost with the return
    value — and a manifest that says only "it failed" makes an operator start
    the investigation from nothing.

    `resolve_data_guards` is what a dry run turns off. A `rowCount` guard
    evaluated against fixtures would answer a question about the fixtures and
    report it as a fact about production, so a dry run leaves both arms open
    and analyses each (ADR 0006).

    `reveal` is what a dry run turns off too: a fixture is not a protected
    value, and a dry run must not call a vault, spend a grant's volume or put
    a line on its audit. The column keeps its declared type either way.
    """
    artifacts = artifacts or {}
    parameters = dict(parameters or {})
    blocks = {block.name: (index, block) for index, block in enumerate(pipeline.blocks)}
    joins = {join.name: (index, join) for index, join in enumerate(pipeline.joins)}
    declared_types = {parameter.name: parameter.type for parameter in pipeline.parameters}

    ledger = CacheLedger(plan)
    frames: Dict[str, Any] = {}
    stages: List[StageResult] = []
    reports: List[Any] = []
    #: Name -> why it was skipped, for both plan-time and run-time decisions.
    skipped: Dict[str, str] = {}
    current: Optional[Tuple[str, str, float]] = None

    def settle(name: str, kind: str, status: str, started: float, **extra) -> None:
        stage = StageResult(
            name=name, kind=kind, status=status,
            duration_seconds=clock() - started, **extra,
        )
        stages.append(stage)
        if on_stage is not None:
            on_stage(stage)

    def guard_verdict(
        guard: Optional[GuardSpec], dependencies: Sequence[str]
    ) -> Optional[str]:
        """Why this stage should be skipped, or None to run it.

        Upstream first: a guard cannot be answered about a dataframe that was
        never produced, and "its input was skipped" is the reason an operator
        needs to read anyway.
        """
        for edge in dependencies:
            if edge in skipped:
                return dependency_reason(edge)
        if guard is None:
            return None
        if guard.kind is GuardKind.ROW_COUNT:
            if not resolve_data_guards:
                return None
            count = frames[guard.dataframe].count()
            met = compare(count, guard.operator, guard.value)
            return None if met else guard_skip_reason(guard)
        # A parameter guard the planner did not resolve, because the plan was
        # built without values. `guards.evaluate` is the same call the planner
        # makes, so the answer cannot differ.
        met = evaluate(guard, parameters, declared_types)
        return None if met else guard_skip_reason(guard)

    try:
        for node in plan.nodes:
            started = clock()
            current = (node.name, node.kind, started)

            if node.skipped:
                # Decided by the planner, which also left this node out of every
                # consumer count — so the ledger must not be told about it.
                skipped[node.name] = node.skip_reason or "guard not met"
                settle(node.name, node.kind, SKIPPED, started, skip_reason=skipped[node.name])
                current = None
                continue

            reason = guard_verdict(node.guard, node.dependencies)
            if reason is not None:
                skipped[node.name] = reason
                ledger.skip(node.name)
                settle(node.name, node.kind, SKIPPED, started, skip_reason=reason)
                current = None
                continue

            if node.kind == BLOCK:
                index, block = blocks[node.name]
                frame = _execute_block(
                    block, index, reader, registry, artifacts, parameters, run_id,
                    reveal=reveal,
                )
            elif node.kind == JOIN:
                index, join = joins[node.name]
                frame = _execute_join(join, index, frames, parameters, registry)
            else:  # pragma: no cover - the planner emits no other kind
                raise ValueError("unknown plan node kind {!r}".format(node.kind))

            if node.kind == BLOCK and blocks[node.name][1].quality is not None:
                frame = _enforce_quality(
                    frame, blocks[node.name][1].quality, node.name, quality, writer,
                    run_id, blocks[node.name][0], reports,
                )

            if node.cache:
                frame = _cache(frame)
                ledger.hold(node.name, frame)
            frames[node.name] = frame
            settle(node.name, node.kind, SUCCEEDED, started, cached=node.cache)
            current = None

        # Guarantees that need the dataframes' schema are answered once they exist
        # and before the first write: a target that cannot keep its promise is
        # refused while the lake is still as it was (contract 1.8).
        for index, target in enumerate(pipeline.targets):
            if target.guarantees and not plan.targets[index].skipped and target.block in frames:
                check_exact_numbers(frames[target.block], target, index)

        for index, target in enumerate(pipeline.targets):
            started = clock()
            name = "{} -> {}".format(target.block, target.table)
            current = (name, "target", started)
            planned = plan.targets[index]

            if planned.skipped:
                # As with nodes: the planner already excluded this target from
                # the consumer counts, so the ledger hears nothing about it.
                settle(
                    name, "target", SKIPPED, started,
                    skip_reason=planned.skip_reason or "guard not met",
                )
                current = None
                continue

            edge = guard_edge(target.when)
            reason = guard_verdict(
                target.when, (target.block,) + ((edge,) if edge else ())
            )
            if reason is None:
                frame = _require_frame(frames, target.block, index)
                if target.quality is not None:
                    frame = _enforce_quality(
                        frame, target.quality, target.block, quality, writer, run_id, index,
                        reports,
                    )
                result = _write(writer, frame, target, index)
                settle(
                    name, "target", SUCCEEDED, started,
                    # A quality gate has already counted the rows as part of its
                    # own aggregation, so prefer that over nothing when the
                    # writer could not say.
                    rows_written=result.rows_written or _counted_rows(reports, target.block),
                    details=result.details,
                )
            else:
                settle(name, "target", SKIPPED, started, skip_reason=reason)
            current = None

            # Both consumptions the planner counted for this target are settled
            # here whether or not the write happened: a guard's count is an
            # action that has already run, and a write that will never happen
            # must not keep its input cached to the end of the run.
            if edge is not None:
                ledger.finish(edge)
            ledger.finish(target.block)
    except Exception as failure:
        if current is not None:
            settle(current[0], current[1], FAILED, current[2])
        ledger.release_all()
        if not isinstance(failure, RuntimeExecutionError) and _is_reveal_failure(failure):
            # A guard's count or a quality gate is an action too; a refusal it
            # hit is named as one, not as whatever Spark wrapped it in.
            raise _reveal_error(failure, "", current[0] if current else pipeline.name) from failure
        raise

    ledger.release_all()
    return ExecutionResult(
        pipeline_name=pipeline.name,
        status=SUCCEEDED,
        stages=tuple(stages),
        quality=tuple(reports),
    )


def _counted_rows(reports: Sequence[Any], dataframe: str) -> Optional[int]:
    """Rows a quality gate already counted for this dataframe, if one ran."""
    for report in reports:
        if getattr(report, "dataframe", None) == dataframe and report.results:
            return report.results[0].total_rows
    return None


def _enforce_quality(
    frame: Any,
    specification: Any,
    dataframe: str,
    evaluator: Optional[Any],
    writer: TargetWriter,
    run_id: Optional[str],
    index: int,
    reports: List[Any],
) -> Any:
    """Evaluate the rules, write the rejects, then let the policy decide.

    The order is the point: rejected rows reach the dead-letter table under
    every action, including `fail`. A run that stops because a rule failed is
    exactly the run whose rejected rows someone needs to look at, and discarding
    them would leave an operator with a code and no evidence (ADR 0005).
    """
    from etl_engine.models import FailureAction
    from etl_engine.quality import build_evaluator
    from etl_engine.quality.rules import ROW_FAILURES_COLUMN
    from etl_engine.quality.gate import (
        annotate_rejected,
        apply_policy,
        dead_letter_target,
        split,
        strip,
        with_rejected_count,
    )

    if evaluator is None:
        # No evaluator was supplied, so the rules cannot be honoured. Running
        # the pipeline as though they had passed would be worse than refusing.
        raise ResolutionError([
            ValidationError(
                ErrorCode.UNSUPPORTED_TARGET_COMBINATION,
                pointer("pipeline", "targets", index, "quality"),
                "{!r} declares quality rules but no evaluator was configured.".format(dataframe),
                {"dataframe": dataframe},
            )
        ])

    report, annotated = evaluator.evaluate(frame, specification, dataframe)
    passing, rejected = split(annotated, specification)

    rejected_count = rejected.count()
    if rejected_count:
        stamped = annotate_rejected(
            strip(rejected, specification, keep=(ROW_FAILURES_COLUMN,)), dataframe, run_id
        )
        _write(writer, stamped, dead_letter_target(specification, dataframe), index)

    report = with_rejected_count(report, rejected_count)
    reports.append(report)
    apply_policy(report, dataframe, index)

    # Quarantine continues with what passed; warn continues with everything,
    # because the author asked to be told rather than filtered.
    kept = passing if specification.on_failure is FailureAction.QUARANTINE else annotated
    return strip(kept, specification)


def _execute_block(
    block: BlockSpec,
    index: int,
    reader: SourceReader,
    registry: Mapping[str, Any],
    artifacts: ArtifactMap,
    parameters: Optional[Mapping[str, TypedValue]] = None,
    run_id: Optional[str] = None,
    reveal: bool = True,
) -> Any:
    """Read, check the discovered schema, reveal, then filter, project, transform and expand.

    A `reveal` column (contract 1.12) is replaced by its clear value straight
    after the read, so the block's filters' successors, its transforms and
    every join see what the Go engine's do. The vault is called lazily, when
    an action runs; a refusal then fails that action (`REVEAL_REFUSED`, or
    `REVEAL_FAILED` when the vault could not answer).
    """
    frame = reader.read(block, artifacts)
    verify_discovered_schema(block, list(frame.columns), index)
    if reveal and any(getattr(column, "reveal", None) is not None for column in block.columns):
        from etl_engine.reveal.spark import RevealError
        from etl_engine.reveal.spark import apply_reveal

        try:
            frame = apply_reveal(frame, block, run_id)
        except RevealError as failure:
            raise _reveal_error(failure, pointer("pipeline", "blocks", index), block.name) from failure
    return apply_block(frame, block, registry, index, parameters)


def _reveal_error(failure: BaseException, path: str, where: str) -> RuntimeExecutionError:
    """Name a reveal failure, wherever in a Spark error chain it surfaced."""
    from etl_engine.reveal.spark import MARKER

    text = str(failure)
    at = text.find(MARKER)
    line = text[at:].splitlines()[0] if at >= 0 else text.splitlines()[0] if text else type(failure).__name__
    # The failure may have crossed a Spark worker boundary as text, so the
    # vault's refusal is recognised by its words rather than its type.
    refused = re.search(r"vault answered HTTP (401|403|410|422)\b", line) is not None
    return RuntimeExecutionError([
        ValidationError(
            ErrorCode.REVEAL_REFUSED if refused else ErrorCode.REVEAL_FAILED, path,
            "Revealing in {!r} failed, so nothing was written: {}".format(where, line[:500]),
            {"dataframe": where},
        )
    ])


def _is_reveal_failure(failure: BaseException) -> bool:
    from etl_engine.reveal.spark import MARKER

    return MARKER in str(failure)


def _execute_join(
    join: JoinSpec,
    index: int,
    frames: Mapping[str, Any],
    parameters: Mapping[str, TypedValue],
    registry: Mapping[str, Any],
) -> Any:
    left = _require_join_input(frames, join, index, "left")
    path = pointer("pipeline", "joins", index)

    if join.is_passthrough:
        # One input, no keys, no match semantics — which is the entire reason
        # this type exists. Routing rows through a self-join instead drops
        # every row whose key is null (ADR 0007).
        frame = left
    else:
        right = _require_join_input(frames, join, index, "right")
        _verify_join_columns(join, left, right, path)
        try:
            if join.type is JoinType.CROSS:
                frame = left.crossJoin(right)
            else:
                frame = left.join(right, on=list(join.using), how=JOIN_HOW[join.type])
                if join.type not in LEFT_ONLY_JOINS:
                    # Spark puts the USING keys first. The contract (and the
                    # engine's own static column model, and artio-etl) is the
                    # left input's columns in their order, then the right's
                    # non-key columns: the order a positional write sees.
                    keys = set(join.using)
                    frame = frame.select(
                        *left.columns, *[name for name in right.columns if name not in keys]
                    )
        except Exception as failure:  # noqa: BLE001 - re-raised as a typed error
            # Spark resolves a join as it is built, so an incompatible key type
            # surfaces here rather than at the write.
            raise _analysis_error(
                path, "Join {!r} could not be analysed".format(join.name), failure,
                {"join": join.name},
            ) from failure

    for position, condition in enumerate(join.filters):
        # Predicates. Parameters are rendered as escaped SQL literals by the
        # renderer, never pasted in as text (blueprint §6.2).
        filter_path = path + pointer("filters", position)
        rendered = render_sql(condition, parameters, filter_path)
        try:
            frame = frame.filter(rendered)
        except Exception as failure:  # noqa: BLE001 - re-raised as a typed error
            raise _analysis_error(
                filter_path, "Join filter could not be analysed", failure,
                {"join": join.name},
            ) from failure

    if not join.is_aggregating:
        return frame

    # `filters` ran above, against the ungrouped rows — WHERE. Grouping happens
    # here, and `having` below sees only what survives it (ADR 0008).
    try:
        frame = apply_grouping(frame, join, registry, path)
    except Exception as failure:  # noqa: BLE001 - typed errors pass through
        if isinstance(failure, (ResolutionError, RegistryValidationError)):
            raise
        raise _analysis_error(
            path, "Grouping on {!r} could not be analysed".format(join.name), failure,
            {"join": join.name},
        ) from failure

    for position, condition in enumerate(join.having):
        having_path = path + pointer("having", position)
        rendered = render_sql(condition, parameters, having_path)
        try:
            frame = frame.filter(rendered)
        except Exception as failure:  # noqa: BLE001 - re-raised as a typed error
            # A predicate naming a column that grouping dropped lands here. The
            # semantic stage catches it first; this covers a hand-edited document
            # that never went through it.
            raise _analysis_error(
                having_path, "Join having could not be analysed", failure,
                {"join": join.name},
            ) from failure
    return frame


def _analysis_error(path: str, summary: str, failure: Exception, details: dict) -> ResolutionError:
    return ResolutionError([
        ValidationError(
            ErrorCode.SQL_PARSE_ERROR,
            path,
            "{}: {}".format(summary, str(failure).splitlines()[0][:500]),
            details,
        )
    ])


def _verify_join_columns(join: JoinSpec, left: Any, right: Any, path: str) -> None:
    """Keys must exist on both sides, and non-key names must not collide.

    Spark would keep both copies of a duplicated non-key name and make every
    later reference ambiguous, so this is intentionally stricter than Spark
    (blueprint §3.4): alias the column in its source block instead.
    """
    errors: List[ValidationError] = []
    left_columns, right_columns = list(left.columns), list(right.columns)

    if join.type is JoinType.CROSS and join.using:
        errors.append(ValidationError(
            ErrorCode.JOIN_KEY_NOT_FOUND,
            path + pointer("using"),
            "A cross join does not take join keys.",
            {"join": join.name},
        ))

    for position, key in enumerate(join.using):
        for side, available in (("left", left_columns), ("right", right_columns)):
            if key not in available:
                errors.append(ValidationError(
                    ErrorCode.JOIN_KEY_NOT_FOUND,
                    path + pointer("using", position),
                    "Join {!r} key {!r} is not present on its {} input.".format(
                        join.name, key, side
                    ),
                    {"join": join.name, "key": key, "side": side},
                ))

    if join.type not in LEFT_ONLY_JOINS:
        shared = sorted((set(left_columns) & set(right_columns)) - set(join.using))
        if shared:
            errors.append(ValidationError(
                ErrorCode.AMBIGUOUS_JOIN_OUTPUT,
                path,
                "Join {!r} would produce ambiguous column(s) {}; alias them in the source blocks.".format(
                    join.name, ", ".join(shared)
                ),
                {"join": join.name, "columns": shared},
            ))

    if errors:
        raise ResolutionError(errors)


def _require_join_input(frames: Mapping[str, Any], join: JoinSpec, index: int, side: str) -> Any:
    name = getattr(join, side)
    if name not in frames:
        raise ResolutionError([
            ValidationError(
                ErrorCode.JOIN_REFERENCE_NOT_FOUND,
                pointer("pipeline", "joins", index, side),
                "Join {!r} references unknown dataframe {!r}.".format(join.name, name),
                {"reference": name},
            )
        ])
    return frames[name]


def _require_frame(frames: Mapping[str, Any], name: str, index: int) -> Any:
    if name not in frames:
        raise ResolutionError([
            ValidationError(
                ErrorCode.TARGET_REFERENCE_NOT_FOUND,
                pointer("pipeline", "targets", index, "block"),
                "Target references unknown dataframe {!r}.".format(name),
                {"reference": name},
            )
        ])
    return frames[name]


def _write(writer: TargetWriter, frame: Any, target: TargetSpec, index: int) -> WriteResult:
    try:
        result = writer.write(frame, target)
    except RuntimeExecutionError:
        raise
    except Exception as failure:  # noqa: BLE001 - re-raised as a typed error
        if _is_reveal_failure(failure):
            raise _reveal_error(failure, pointer("pipeline", "targets", index), target.block) from failure
        raise RuntimeExecutionError([
            ValidationError(
                ErrorCode.TARGET_WRITE_FAILED,
                pointer("pipeline", "targets", index),
                "Writing {!r} failed: {}".format(
                    target.table, str(failure).splitlines()[0][:500]
                ),
                {"table": target.table, "mode": str(target.load.mode)},
            )
        ]) from failure
    return result if result is not None else WriteResult()


def _cache(frame: Any) -> Any:
    """Cache lazily; writers and downstream actions materialise it (§7.3)."""
    cache = getattr(frame, "cache", None)
    if not callable(cache):
        return frame
    cached = cache()
    return frame if cached is None else cached
