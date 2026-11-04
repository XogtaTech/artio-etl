"""Sizing a run from the shape of its plan and the history of its runs.

Most Spark jobs are sized by copying whatever the last job used. This engine has
two things that make a better answer possible without asking anyone:

* **the plan** — how many sources can be read in parallel, how many shuffles the
  joins imply, what will be cached, whether a target rewrites a whole table;
* **the manifests** — what previous runs of *this* pipeline actually did: rows
  written, and how long each stage took.

So the first run is sized from structure, and every run after that from
evidence. Nothing here is magic, and nothing is silent: every number comes with
the reason it was chosen, because an allocator whose decisions cannot be
interrogated is one an operator will switch off the first time it is wrong.

Two rules keep it honest:

* **A budget is a ceiling, never a target.** Asking for the whole cluster
  because it exists is how one pipeline starves the rest.
* **Where more executors cannot help, say so instead of adding them.** A JDBC
  source read through a single connection is one task; twenty executors read it
  exactly as slowly as two, and the recommendation an operator needs is a
  partition column, not more hardware.
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from etl_engine.interpreter.plan import BLOCK, JOIN, ExecutionPlan
from etl_engine.models import (
    DatabaseMode,
    DatabaseSource,
    LoadMode,
    PipelineDefinition,
)

#: Rows one shuffle partition should carry. A partition far below this wastes
#: scheduling; far above it risks spilling. Adaptive execution coalesces the
#: over-estimate, so erring high is the cheaper mistake.
ROWS_PER_PARTITION = 2_000_000

#: What a run is assumed to move before any history exists.
ASSUMED_ROWS = 5_000_000

#: Floor and ceiling on shuffle partitions regardless of size.
MIN_PARTITIONS = 8
MAX_PARTITIONS = 4_000

#: Manifests read for history. Enough to see through one anomalous night.
HISTORY_DEPTH = 10

#: Past this, a run is long enough that the plan's width is not what limits it.
#: Row counts are the better signal, but writers report them only when the
#: format hands them over for free (blueprint §12), so most manifests carry
#: duration and nothing else — and duration is still evidence.
SLOW_RUN_SECONDS = 300


@dataclass(frozen=True, slots=True)
class ClusterBudget:
    """What this deployment is willing to give a single run."""

    max_executors: int = 8
    min_executors: int = 1
    executor_cores: int = 4
    executor_memory_gb: int = 8
    #: Memory added per cached dataframe, since caching is why a run runs out.
    cache_memory_gb: int = 2
    max_executor_memory_gb: int = 32

    @staticmethod
    def parse(document: Mapping[str, Any]) -> "ClusterBudget":
        return ClusterBudget(**{
            key: int(value) for key, value in document.items()
            if key in ClusterBudget.__dataclass_fields__
        })


@dataclass(frozen=True, slots=True)
class RunHistory:
    """What previous runs of this pipeline did."""

    runs: int = 0
    median_rows: Optional[int] = None
    median_seconds: Optional[float] = None

    @property
    def has_rows(self) -> bool:
        return self.median_rows is not None

    @property
    def informed(self) -> bool:
        """Any measured evidence at all, not necessarily row counts."""
        return self.runs > 0 and (self.median_rows is not None or self.median_seconds is not None)

    @property
    def evidence(self) -> str:
        if self.median_rows is not None:
            return "measured rows"
        if self.median_seconds is not None:
            return "measured duration"
        return "the plan's shape"


@dataclass(frozen=True, slots=True)
class Decision:
    """One setting, and why it has the value it has."""

    key: str
    value: str
    reason: str

    def to_dict(self) -> dict:
        return {"key": self.key, "value": self.value, "reason": self.reason}


@dataclass(frozen=True, slots=True)
class Allocation:
    settings: Mapping[str, str]
    decisions: Tuple[Decision, ...] = ()
    #: Things more hardware will not fix, which an operator should see.
    recommendations: Tuple[str, ...] = ()
    history: RunHistory = field(default_factory=RunHistory)

    def to_dict(self) -> dict:
        return {
            "settings": dict(self.settings),
            "decisions": [decision.to_dict() for decision in self.decisions],
            "recommendations": list(self.recommendations),
            "basedOn": (
                "{} previous run(s), {}".format(self.history.runs, self.history.evidence)
                if self.history.informed else "the plan's shape"
            ),
        }


# --- history ----------------------------------------------------------------


def history_from_manifests(
    directory: Optional[Path], pipeline_name: str, depth: int = HISTORY_DEPTH
) -> RunHistory:
    """Read what this pipeline's recent runs actually moved.

    Only successful runs count: a failed run's row counts describe how far it
    got, not how much work the pipeline has.
    """
    if not directory or not Path(directory).is_dir():
        return RunHistory()

    rows: List[int] = []
    seconds: List[float] = []
    manifests = sorted(Path(directory).glob("*.json"), reverse=True)

    for path in manifests:
        if len(rows) >= depth:
            break
        try:
            manifest = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if manifest.get("pipeline", {}).get("name") != pipeline_name:
            continue
        if manifest.get("status") != "succeeded":
            continue

        written = [
            stage.get("rowsWritten")
            for stage in manifest.get("stages", ())
            if stage.get("rowsWritten") is not None
        ]
        if written:
            rows.append(int(max(written)))
        duration = sum(
            float(stage.get("durationSeconds", 0.0)) for stage in manifest.get("stages", ())
        )
        if duration:
            seconds.append(duration)

    return RunHistory(
        runs=len(rows) or len(seconds),
        median_rows=_median(rows),
        median_seconds=_median(seconds),
    )


def _median(values: Sequence[float]) -> Optional[Any]:
    """The median, which one anomalous night cannot drag around."""
    if not values:
        return None
    ordered = sorted(values)
    middle = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[middle]
    return type(ordered[0])((ordered[middle - 1] + ordered[middle]) / 2)


# --- plan shape -------------------------------------------------------------


def parallel_width(plan: ExecutionPlan) -> int:
    """How many nodes could run at once.

    Sources have no dependencies, so they are the widest the plan ever gets;
    joins narrow it. Executors beyond this width have nothing to do during the
    read, which is usually the longest stage.
    """
    return max(1, sum(1 for node in plan.nodes if node.kind == BLOCK))


def shuffle_stages(plan: ExecutionPlan) -> int:
    """Joins, which are where partition count actually matters."""
    return sum(1 for node in plan.nodes if node.kind == JOIN)


def cached_nodes(plan: ExecutionPlan) -> int:
    return sum(1 for node in plan.nodes if node.cache)


def rewrites_whole_table(pipeline: PipelineDefinition) -> bool:
    """SCD2 and CDC read the target as well as the batch."""
    return any(
        target.load.mode in (LoadMode.SCD2, LoadMode.CDC) for target in pipeline.targets
    )


def unpartitioned_reads(pipeline: PipelineDefinition) -> List[str]:
    """Database sources that will be read through a single connection.

    Spark's JDBC source parallelises only when told how: without
    `partitionColumn` and `numPartitions` the whole table arrives through one
    task, and no amount of allocation changes that.
    """
    single: List[str] = []
    for block in pipeline.blocks:
        source = block.source
        if not isinstance(source, DatabaseSource):
            continue
        options = {key.lower() for key in (source.options or {})}
        if "numpartitions" not in options or "partitioncolumn" not in options:
            single.append(block.name)
    return single


# --- allocation -------------------------------------------------------------


def allocate(
    plan: ExecutionPlan,
    pipeline: PipelineDefinition,
    budget: Optional[ClusterBudget] = None,
    history: Optional[RunHistory] = None,
) -> Allocation:
    """Decide the run's resources, with a reason attached to every number."""
    budget = budget or ClusterBudget()
    history = history or RunHistory()

    decisions: List[Decision] = []
    settings: Dict[str, str] = {}

    width = parallel_width(plan)
    shuffles = shuffle_stages(plan)
    cached = cached_nodes(plan)
    rows = history.median_rows if history.has_rows else ASSUMED_ROWS

    # --- executors ----------------------------------------------------------
    wanted = width
    reason = "{} source block(s) can be read in parallel".format(width)
    if shuffles:
        # A shuffle can use more executors than the read could, so joins lift
        # the ceiling rather than the floor.
        wanted = max(wanted, min(width * 2, width + shuffles))
        reason += "; {} join(s) widen the shuffle".format(shuffles)
    if history.has_rows and rows:
        by_volume = max(1, math.ceil(rows / (ROWS_PER_PARTITION * budget.executor_cores)))
        if by_volume > wanted:
            wanted = by_volume
            reason = "{} row(s) in recent runs at {} rows per core".format(
                rows, ROWS_PER_PARTITION
            )
    elif history.median_seconds and history.median_seconds > SLOW_RUN_SECONDS:
        # No row counts, but a run this long is not being held up by how many
        # sources it reads. Widen, still under the budget's ceiling.
        widened = max(wanted, width * 2)
        if widened > wanted:
            wanted = widened
            reason = "recent runs took {:.0f}s, so the plan's width is not the constraint".format(
                history.median_seconds
            )

    executors = max(budget.min_executors, min(wanted, budget.max_executors))
    if wanted > budget.max_executors:
        reason += "; capped at the budget's {}".format(budget.max_executors)

    # Dynamic allocation rather than a fixed count: the read stage and the write
    # stage rarely want the same number, and holding the peak for the whole run
    # is what makes one pipeline expensive for everyone else.
    settings["spark.dynamicAllocation.enabled"] = "true"
    settings["spark.dynamicAllocation.minExecutors"] = str(budget.min_executors)
    settings["spark.dynamicAllocation.maxExecutors"] = str(executors)
    settings["spark.dynamicAllocation.shuffleTracking.enabled"] = "true"
    decisions.append(Decision("spark.dynamicAllocation.maxExecutors", str(executors), reason))

    settings["spark.executor.cores"] = str(budget.executor_cores)
    decisions.append(
        Decision("spark.executor.cores", str(budget.executor_cores), "the budget's core count")
    )

    # --- memory -------------------------------------------------------------
    memory = budget.executor_memory_gb
    memory_reason = "the budget's baseline"
    if cached:
        memory = min(
            budget.max_executor_memory_gb, memory + cached * budget.cache_memory_gb
        )
        memory_reason = "{} cached dataframe(s) need storage memory".format(cached)
    if rewrites_whole_table(pipeline):
        memory = min(budget.max_executor_memory_gb, memory + budget.cache_memory_gb)
        memory_reason += "; an SCD2/CDC target reads the table as well as the batch"
    settings["spark.executor.memory"] = "{}g".format(memory)
    decisions.append(Decision("spark.executor.memory", "{}g".format(memory), memory_reason))

    # --- partitions ---------------------------------------------------------
    partitions = _partitions_for(rows, executors, budget.executor_cores)
    settings["spark.sql.shuffle.partitions"] = str(partitions)
    decisions.append(Decision(
        "spark.sql.shuffle.partitions",
        str(partitions),
        "{} rows at ~{} per partition{}".format(
            rows, ROWS_PER_PARTITION,
            "" if history.has_rows else " (assumed; runs so far recorded no row counts)",
        ),
    ))

    # Adaptive execution coalesces an over-estimate at run time, which is why
    # the estimate above can afford to be generous rather than exact.
    settings["spark.sql.adaptive.enabled"] = "true"
    settings["spark.sql.adaptive.coalescePartitions.enabled"] = "true"
    decisions.append(Decision(
        "spark.sql.adaptive.enabled",
        "true",
        "lets Spark coalesce the estimate above once it sees the real sizes",
    ))
    if shuffles:
        settings["spark.sql.adaptive.skewJoin.enabled"] = "true"
        decisions.append(Decision(
            "spark.sql.adaptive.skewJoin.enabled", "true",
            "{} join(s): a skewed key otherwise holds the whole stage".format(shuffles),
        ))

    return Allocation(
        settings=settings,
        decisions=tuple(decisions),
        recommendations=tuple(_recommendations(pipeline, history)),
        history=history,
    )


def _partitions_for(rows: Optional[int], executors: int, cores: int) -> int:
    """Enough partitions to keep every core busy, sized to the data."""
    slots = max(1, executors * cores)
    by_volume = math.ceil((rows or ASSUMED_ROWS) / ROWS_PER_PARTITION)
    # At least one partition per core, or the cluster idles; rounded up to a
    # multiple of the slot count so the last wave is not a single straggler.
    partitions = max(by_volume, slots)
    partitions = int(math.ceil(partitions / slots) * slots)
    return max(MIN_PARTITIONS, min(partitions, MAX_PARTITIONS))


def _recommendations(pipeline: PipelineDefinition, history: RunHistory) -> List[str]:
    """What allocation cannot fix, stated plainly."""
    notes: List[str] = []

    single = unpartitioned_reads(pipeline)
    if single:
        notes.append(
            "{} read(s) through one JDBC connection ({}): set partitionColumn and "
            "numPartitions, or executors past the first will idle through the read.".format(
                len(single), ", ".join(single)
            )
        )

    for block in pipeline.blocks:
        source = block.source
        if isinstance(source, DatabaseSource) and source.mode is DatabaseMode.SQL:
            options = {key.lower() for key in (source.options or {})}
            if "fetchsize" not in options:
                notes.append(
                    "{} reads SQL without a fetchsize; the driver's default is often "
                    "10 rows per round trip.".format(block.name)
                )

    if not history.informed:
        notes.append(
            "No successful run recorded yet, so sizing is from the plan's shape. "
            "It will use measurements once this pipeline has run."
        )
    elif not history.has_rows:
        notes.append(
            "Recent runs recorded duration but no row counts, so partition sizing is "
            "still an assumption. A writer reports rows only when the format gives "
            "them away for free."
        )
    return notes
