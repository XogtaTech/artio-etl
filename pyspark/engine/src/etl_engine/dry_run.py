"""Dry-run adapters and analysis (blueprint row 21, §11).

A dry run answers one question: would this pipeline run? It uses the same
validator, planner, transforms and join executor as a real run — only source
acquisition and target persistence are replaced. That is the whole design: if
dry run had its own execution path, a green dry run would prove only that the
dry-run path works.

What it proves:

* every name and reference resolves;
* the source schemas the fixtures declare satisfy the block's declared columns;
* transforms analyze and produce a compatible output type;
* join keys resolve, non-key names do not collide, filters analyze;
* target keys and metadata columns exist in the dataframe being written.

What it cannot prove: anything value-dependent. An empty dataframe analyzes
identically whether or not the data would violate an SCD2 or CDC precondition,
which is why tiny-row golden tests stay mandatory for joins, SCD2 and CDC.

Fixtures live in one directory, keyed by source block name:

    fixtures/
      df_customers.schema.json     {"columns": [{"name": "cust_id", "type": "bigint"}]}
      df_customers.rows.json       [{"cust_id": 1}]
      df_accounts.schema.json

Rows are optional; without them the block reads as an empty dataframe of the
declared schema.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from etl_engine import compat
from etl_engine.errors import (
    ErrorCode,
    ResolutionError,
    ValidationError,
    pointer,
)
from etl_engine.interpreter.execute import ExecutionResult, WriteResult, execute_plan
from etl_engine.interpreter.plan import ExecutionPlan, build_plan
from etl_engine.models import (
    BlockSpec,
    LoadMode,
    PipelineDefinition,
    TargetSpec,
)
from etl_engine.parameters import TypedValue
from etl_engine.targets.append import check_supported, qualified_name
from etl_engine.validation.semantic import SemanticReport, validate_semantics

SCHEMA_SUFFIX = ".schema.json"
ROWS_SUFFIX = ".rows.json"


class FixtureSourceReader:
    """Builds dataframes from fixture schemas and optional rows."""

    def __init__(self, spark: Any, root: Path) -> None:
        self._spark = spark
        self._root = Path(root)

    def read(self, block: BlockSpec, artifacts: Mapping[str, bytes]) -> Any:
        empty = compat.create_dataframe(self._spark, [], self._read_schema(block))
        # The column list comes from Spark rather than from parsing the DDL,
        # because a type such as decimal(12,2) contains the separator a naive
        # split would use.
        rows = self._read_rows(block, empty.columns)
        if not rows:
            return empty
        return compat.create_dataframe(self._spark, _coerce(rows, empty.schema), empty.schema)

    def _read_schema(self, block: BlockSpec) -> str:
        path = self._root / "{}{}".format(block.name, SCHEMA_SUFFIX)
        if not path.exists():
            raise ResolutionError([
                ValidationError(
                    ErrorCode.SOURCE_SCHEMA_MISMATCH,
                    pointer("fixtures", block.name),
                    "No fixture schema for {!r}; expected {}.".format(block.name, path.name),
                    {"dataframe": block.name, "expected": path.name},
                )
            ])
        document = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(document, Mapping) and "ddl" in document:
            return str(document["ddl"])
        columns = _fixture_columns(document, block.name)
        return ", ".join("`{}` {}".format(name, data_type) for name, data_type in columns)

    def _read_rows(self, block: BlockSpec, names: Sequence[str]) -> List[tuple]:
        path = self._root / "{}{}".format(block.name, ROWS_SUFFIX)
        if not path.exists():
            # An empty dataframe still proves every analysis-level property.
            return []
        document = json.loads(path.read_text(encoding="utf-8"))
        return [tuple(row.get(name) for name in names) for row in document]


def _coerce(rows: Sequence[tuple], schema: Any) -> List[tuple]:
    """Turn JSON scalars into the Python types Spark's schema demands.

    JSON has no date, timestamp or exact-decimal type, so fixtures write those
    as strings. Handing Spark the string instead would fail with a type error
    that says nothing about the fixture that caused it.
    """
    from pyspark.sql.types import (
        DateType,
        DecimalType,
        TimestampNTZType,
        TimestampType,
    )

    converters = []
    for field in schema.fields:
        if isinstance(field.dataType, DecimalType):
            converters.append(lambda value: Decimal(str(value)) if value is not None else None)
        elif isinstance(field.dataType, DateType):
            converters.append(
                lambda value: date.fromisoformat(value) if isinstance(value, str) else value
            )
        elif isinstance(field.dataType, (TimestampType, TimestampNTZType)):
            converters.append(
                lambda value: datetime.fromisoformat(value.replace("Z", "+00:00"))
                if isinstance(value, str) else value
            )
        else:
            converters.append(lambda value: value)
    return [
        tuple(convert(value) for convert, value in zip(converters, row)) for row in rows
    ]


def _fixture_columns(document: Any, name: str) -> Tuple[Tuple[str, str], ...]:
    columns = document.get("columns") if isinstance(document, Mapping) else None
    if not columns:
        raise ResolutionError([
            ValidationError(
                ErrorCode.SOURCE_SCHEMA_MISMATCH,
                pointer("fixtures", name),
                "Fixture schema for {!r} declares no columns.".format(name),
                {"dataframe": name},
            )
        ])
    return tuple((column["name"], column["type"]) for column in columns)


class LocalArtifactProvider(Mapping):
    """Reads layout artifacts from one explicit fixture root and nowhere else.

    It *is* the artifact map the executor receives, rather than a loader that
    fills one up front. That keeps lookups lazy — a pipeline whose first block
    has a fixture problem reports that problem, not a missing copybook three
    blocks later — and it lets `require_artifacts` answer "was this fetched?"
    with a containment check.

    A dry run is often pointed at a developer's working tree, so any ref that
    escapes the root is refused rather than trusted.
    """

    def __init__(self, root: Path) -> None:
        self._root = Path(root).resolve()

    def _resolve(self, ref: str) -> Path:
        candidate = (self._root / ref).resolve()
        if not candidate.is_relative_to(self._root):
            raise ResolutionError([
                ValidationError(
                    ErrorCode.SOURCE_SCHEMA_MISMATCH,
                    pointer("fixtures", ref),
                    "Layout ref {!r} resolves outside the fixture root.".format(ref),
                    {"ref": ref},
                )
            ])
        return candidate

    def read(self, ref: str) -> bytes:
        return self._resolve(ref).read_bytes()

    def __getitem__(self, ref: str) -> bytes:
        candidate = self._resolve(ref)
        if not candidate.is_file():
            raise KeyError(ref)
        return candidate.read_bytes()

    def __contains__(self, ref: object) -> bool:
        if not isinstance(ref, str):
            return False
        try:
            return self._resolve(ref).is_file()
        except ResolutionError:
            return False

    def __iter__(self):
        for path in sorted(self._root.rglob("*")):
            if path.is_file():
                yield str(path.relative_to(self._root))

    def __len__(self) -> int:
        return sum(1 for _ in iter(self))


class AnalysisTargetWriter:
    """Checks a target without persisting anything.

    Compatibility is checked against the dataframe that would be written: the
    load mode is one a writer implements, and every column the mode names is
    present. A zero-row action then forces Spark's analyzer to resolve the whole
    lineage — the projection, the transforms, the join and its filters — which is
    the difference between "the plan looks right" and "Spark accepts it".
    """

    def __init__(self, force_analysis: bool = True) -> None:
        self._force_analysis = force_analysis
        self.analysed: List[str] = []

    def write(self, dataframe: Any, target: TargetSpec, index: int = 0) -> WriteResult:
        if target.load.mode in (LoadMode.APPEND, LoadMode.OVERWRITE):
            check_supported(target, index)
        name = qualified_name(target, index)

        _require_target_columns(dataframe, target, index)
        if self._force_analysis:
            _force_analysis(dataframe, target, index)

        self.analysed.append(name)
        return WriteResult(rows_written=None, details={"table": name, "action": "analysed"})


def _required_columns(target: TargetSpec) -> Tuple[str, ...]:
    """Input columns the load mode names. Metadata columns belong to the target."""
    load = target.load
    if load.mode is LoadMode.SCD2:
        return tuple(load.keys) + tuple(load.tracked_columns) + tuple(
            [load.effective_from] if load.effective_from else []
        )
    if load.mode is LoadMode.CDC:
        return tuple(load.keys) + tuple(
            name for name in (load.operation_column, load.sequence_column) if name
        )
    return ()


def _require_target_columns(dataframe: Any, target: TargetSpec, index: int) -> None:
    available = set(dataframe.columns)
    errors = [
        ValidationError(
            ErrorCode.TARGET_KEY_NOT_FOUND,
            pointer("pipeline", "targets", index, "load"),
            "Column {!r} is required by the {} load but is not in {!r}.".format(
                name, str(target.load.mode), target.block
            ),
            {"column": name, "dataframe": target.block},
        )
        for name in _required_columns(target)
        if name not in available
    ]
    if errors:
        raise ResolutionError(errors)


def _force_analysis(dataframe: Any, target: TargetSpec, index: int) -> None:
    try:
        dataframe.limit(0).collect()
    except Exception as failure:  # noqa: BLE001 - re-raised as a typed error
        raise ResolutionError([
            ValidationError(
                ErrorCode.SQL_PARSE_ERROR,
                pointer("pipeline", "targets", index),
                "Spark could not analyse the dataframe for {!r}: {}".format(
                    target.table, str(failure).splitlines()[0][:500]
                ),
                {"table": target.table, "dataframe": target.block},
            )
        ]) from failure


class MemoryManifestSink:
    """Captures manifests instead of publishing them."""

    def __init__(self) -> None:
        self.manifests: List[Mapping[str, Any]] = []

    def emit(self, manifest: Mapping[str, Any]) -> None:
        self.manifests.append(manifest)

    @property
    def last(self) -> Optional[Mapping[str, Any]]:
        return self.manifests[-1] if self.manifests else None


def build_local_session(master: str = "local[*]", catalogs: Optional[Mapping[str, str]] = None) -> Any:
    """A local Spark session for a dry run.

    Delegates to the shared builder so a dry run starts the same way a real run
    does — same JDK discovery, same worker interpreter, same jars. A dry run
    that ran on a differently-assembled session would prove less than it claims.
    """
    from etl_engine.session import build_session

    return build_session(master=master, application="etl-engine-dry-run", catalogs=catalogs)


@dataclass(frozen=True, slots=True)
class DryRunReport:
    pipeline_name: str
    plan: ExecutionPlan
    execution: ExecutionResult
    warnings: Tuple[ValidationError, ...] = ()
    analysed_targets: Tuple[str, ...] = ()

    @property
    def ok(self) -> bool:
        return self.execution.status == "succeeded"

    def to_dict(self) -> dict:
        return {
            "pipeline": self.pipeline_name,
            "mode": "dry-run",
            "status": self.execution.status,
            "stages": [stage.to_dict() for stage in self.execution.stages],
            "targets": list(self.analysed_targets),
            "warnings": [warning.to_dict() for warning in self.warnings],
        }


def dry_run(
    spark: Any,
    pipeline: PipelineDefinition,
    fixtures: Path,
    registry: Mapping[str, Any],
    parameters: Optional[Mapping[str, TypedValue]] = None,
    force_analysis: bool = True,
) -> DryRunReport:
    """Validate, plan and analyse a pipeline against a fixture bundle."""
    report: SemanticReport = validate_semantics(pipeline, registry=registry)
    if report.errors:
        raise ResolutionError(report.errors)

    plan = build_plan(pipeline, parameters)
    reader = FixtureSourceReader(spark, fixtures)
    writer = AnalysisTargetWriter(force_analysis=force_analysis)

    execution = execute_plan(
        plan,
        pipeline,
        reader,
        writer,
        registry,
        artifacts=LocalArtifactProvider(fixtures),
        parameters=parameters,
        # A rowCount guard answered against fixtures would report a fact about
        # the fixtures as a fact about production. Both arms stay open and both
        # get analysed (ADR 0006).
        resolve_data_guards=False,
        # Fixtures are not protected values; a dry run calls no vault.
        reveal=False,
    )
    return DryRunReport(
        pipeline_name=pipeline.name,
        plan=plan,
        execution=execution,
        warnings=report.warnings,
        analysed_targets=tuple(writer.analysed),
    )
