"""Run manifest lifecycle and sink port (blueprint row 23, §12).

A manifest is the durable record of one run: what ran, against which commit, how
long each stage took, what was written, and — if it failed — a stable code an
operator can act on. It is a public artifact served by the control-plane API, so
three rules shape this module:

* **No secrets, ever.** Parameter values are recorded because v1 pipeline
  parameters are non-secret by policy, and every other value passes through a
  redactor first. Stack traces stay in engine logs.
* **Sortable IDs.** A run ID is a UUIDv7 (or ULID), so listing runs in creation
  order needs no secondary sort and no clock skew tie-break.
* **Deterministic under test.** The clock and the ID generator are injected, so
  a manifest can be asserted field for field rather than pattern-matched.

Emission goes through a sink port; the engine never talks to the API directly.
`schemas/run-manifest.schema.json` is the contract both sides validate against.
"""

from __future__ import annotations

import json
import threading
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Protocol, Sequence, Tuple

from etl_engine.errors import ErrorCode, PipelineValidationError, Stage, ValidationError
from etl_engine.interpreter.execute import ExecutionResult, StageResult
from etl_engine.models import PipelineDefinition, TargetSpec

MANIFEST_VERSION = "1.0"

RUNNING = "running"
SUCCEEDED = "succeeded"
FAILED = "failed"
CANCELLED = "cancelled"

#: Failures worth retrying unchanged. Everything else is a defect in the
#: pipeline or the environment that a retry would only repeat.
RETRYABLE_CODES = frozenset({
    ErrorCode.CONNECTION_UNAVAILABLE,
    ErrorCode.FETCH_FAILED,
    ErrorCode.WRITE_CONFLICT,
})


class ManifestSink(Protocol):
    def emit(self, manifest: Mapping[str, Any]) -> None:
        ...


def new_run_id() -> str:
    """A sortable run ID. UUIDv7 embeds the timestamp in its high bits."""
    generator = getattr(uuid, "uuid7", None)
    if generator is not None:
        return str(generator())
    # Python < 3.14: build a v7 by hand rather than fall back to v4, which
    # would silently lose the ordering the API pages on. Within one
    # millisecond the order comes from a counter in the 12 bits after the
    # version (RFC 9562, method 1), as the stdlib's does: random bits there
    # put two ids made in the same millisecond in either order.
    global _last_ms, _counter
    with _v7_lock:
        milliseconds = int(datetime.now(timezone.utc).timestamp() * 1000)
        if milliseconds <= _last_ms:
            milliseconds = _last_ms
            _counter += 1
            if _counter > 0xFFF:  # 4,096 in one millisecond: borrow the next
                milliseconds += 1
                _counter = 0
        else:
            _counter = 0
        _last_ms = milliseconds
        counter = _counter
    raw = bytearray(uuid.uuid4().bytes)
    raw[0:6] = milliseconds.to_bytes(6, "big")
    raw[6] = 0x70 | (counter >> 8)
    raw[7] = counter & 0xFF
    raw[8] = 0x80 | (raw[8] & 0x3F)
    return str(uuid.UUID(bytes=bytes(raw)))


_v7_lock = threading.Lock()
_last_ms = -1
_counter = 0


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _format_time(moment: datetime) -> str:
    """ISO 8601 in UTC with a `Z` suffix, matching the manifest schema."""
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _scalar(value: Any) -> Any:
    """Render a parameter value as a JSON scalar without losing precision."""
    if isinstance(value, bool) or value is None or isinstance(value, (int, str)):
        return value
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return _format_time(value)
    if isinstance(value, float):
        return value
    return str(value)


def recorded_parameters(parameters: Optional[Mapping[str, Any]]) -> Dict[str, Any]:
    """Flatten typed parameter values for the manifest.

    Accepts either the parsed `TypedValue` mapping or plain values, because the
    CLI has one and the executor the other.
    """
    recorded: Dict[str, Any] = {}
    for name, value in (parameters or {}).items():
        recorded[name] = _scalar(getattr(value, "value", value))
    return recorded


def error_record(failure: BaseException) -> Dict[str, Any]:
    """Reduce an engine failure to the manifest's error shape.

    Only the first error is recorded: a manifest is an operational record, not a
    validation report. The full list stays in the CLI output and the API's
    validation endpoint.
    """
    if isinstance(failure, PipelineValidationError):
        first: ValidationError = failure.errors[0]
        return {
            "code": str(first.code),
            "stage": str(failure.stage),
            "message": first.message,
            "path": first.path,
            "retryable": first.code in RETRYABLE_CODES,
            "details": dict(first.details),
        }
    return {
        "code": "UNEXPECTED_ERROR",
        "stage": str(Stage.RUNTIME),
        # Sanitised: the type and one line, never a traceback.
        "message": "{}: {}".format(type(failure).__name__, str(failure).splitlines()[0][:500]),
        "retryable": False,
        "details": {},
    }


def target_records(
    pipeline: PipelineDefinition, execution: Optional[ExecutionResult]
) -> List[Dict[str, Any]]:
    """One record per declared target, with what the run managed to do to it."""
    written = {
        stage.name: stage
        for stage in (execution.stages if execution else ())
        if stage.kind == "target"
    }
    records = []
    for target in pipeline.targets:
        stage = written.get(_target_stage_name(target))
        record: Dict[str, Any] = {
            "block": target.block,
            "table": target.table,
            "catalog": target.catalog,
            "format": str(target.format),
            "mode": str(target.load.mode),
            "status": stage.status if stage else "skipped",
        }
        if stage is not None and stage.rows_written is not None:
            record["rowsWritten"] = stage.rows_written
        if stage is not None:
            if "action" in stage.details:
                record["action"] = stage.details["action"]
            if "snapshotId" in stage.details:
                record["snapshotId"] = stage.details["snapshotId"]
            if "manifestListPath" in stage.details:
                record["manifestListPath"] = stage.details["manifestListPath"]
        records.append(record)
    return records


def _target_stage_name(target: TargetSpec) -> str:
    return "{} -> {}".format(target.block, target.table)


def stage_records(execution: Optional[ExecutionResult]) -> List[Dict[str, Any]]:
    return [stage.to_dict() for stage in (execution.stages if execution else ())]


@dataclass(frozen=True, slots=True)
class RunContext:
    """What identifies a run, fixed before the first stage starts."""

    pipeline_name: str
    commit_sha: str
    mode: str = "run"
    path: Optional[str] = None
    ref: Optional[str] = None

    def to_dict(self) -> dict:
        record = {"name": self.pipeline_name, "commitSha": self.commit_sha}
        if self.path:
            record["path"] = self.path
        if self.ref:
            record["ref"] = self.ref
        return record


class RunRecorder:
    """Builds a manifest across a run's lifecycle and emits it once it ends.

    A `running` manifest is emitted at the start so an operator can see a run
    that is still going — and, more importantly, so a run that dies without
    reaching its own failure path is still visible rather than absent.
    """

    def __init__(
        self,
        context: RunContext,
        pipeline: Optional[PipelineDefinition] = None,
        sink: Optional[ManifestSink] = None,
        clock: Callable[[], datetime] = utc_now,
        run_id: Optional[str] = None,
        parameters: Optional[Mapping[str, Any]] = None,
    ) -> None:
        self.context = context
        self.pipeline = pipeline
        self.sink = sink
        self._clock = clock
        self.run_id = run_id or new_run_id()
        self.parameters = recorded_parameters(parameters)
        self.started_at = clock()
        self.finished_at: Optional[datetime] = None
        self.status = RUNNING
        self.execution: Optional[ExecutionResult] = None
        self.error: Optional[Mapping[str, Any]] = None
        #: Catalogs reached without verifying their server's certificate
        #: (etl_engine.catalogs.unverified): the owner's choice, recorded.
        self.catalog_tls: List[Mapping[str, str]] = []

    # --- lifecycle ---------------------------------------------------------

    def start(self) -> Mapping[str, Any]:
        manifest = self.to_dict()
        self._emit(manifest)
        return manifest

    def succeeded(self, execution: ExecutionResult) -> Mapping[str, Any]:
        self.execution = execution
        self.status = SUCCEEDED
        return self._finish()

    def failed(
        self, failure: BaseException, execution: Optional[ExecutionResult] = None
    ) -> Mapping[str, Any]:
        self.execution = execution or self.execution
        self.status = FAILED
        self.error = error_record(failure)
        return self._finish()

    def cancelled(self) -> Mapping[str, Any]:
        self.status = CANCELLED
        return self._finish()

    def _finish(self) -> Mapping[str, Any]:
        self.finished_at = self._clock()
        manifest = self.to_dict()
        self._emit(manifest)
        return manifest

    def _emit(self, manifest: Mapping[str, Any]) -> None:
        if self.sink is not None:
            self.sink.emit(manifest)

    # --- serialisation -----------------------------------------------------

    def to_dict(self) -> Dict[str, Any]:
        manifest = {
            "manifestVersion": MANIFEST_VERSION,
            "runId": self.run_id,
            "pipeline": self.context.to_dict(),
            "mode": self.context.mode,
            "status": self.status,
            "startedAt": _format_time(self.started_at),
            "finishedAt": _format_time(self.finished_at) if self.finished_at else None,
            "parameters": dict(self.parameters),
            "stages": stage_records(self.execution),
            # Every declared target appears, so a failed run still lists what it
            # aimed at; one it never reached is `skipped`, which is the
            # difference between "not written" and "not in the manifest".
            "targets": target_records(self.pipeline, self.execution) if self.pipeline else [],
            "error": dict(self.error) if self.error else None,
        }
        if self.catalog_tls:
            manifest["catalogTls"] = [dict(entry) for entry in self.catalog_tls]
        return manifest


def build_manifest(
    context: RunContext,
    pipeline: PipelineDefinition,
    execution: Optional[ExecutionResult] = None,
    failure: Optional[BaseException] = None,
    parameters: Optional[Mapping[str, Any]] = None,
    run_id: Optional[str] = None,
    started_at: Optional[datetime] = None,
    finished_at: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Build a complete manifest in one call, for callers not using the recorder."""
    recorder = RunRecorder(
        context,
        pipeline,
        run_id=run_id,
        parameters=parameters,
        clock=lambda: finished_at or utc_now(),
    )
    if started_at is not None:
        recorder.started_at = started_at
    if failure is not None:
        return dict(recorder.failed(failure, execution))
    if execution is not None:
        return dict(recorder.succeeded(execution))
    return recorder.to_dict()


class MemoryManifestSink:
    """Captures manifests in memory. Used by tests and dry runs."""

    def __init__(self) -> None:
        self.manifests: List[Mapping[str, Any]] = []

    def emit(self, manifest: Mapping[str, Any]) -> None:
        self.manifests.append(dict(manifest))

    @property
    def last(self) -> Optional[Mapping[str, Any]]:
        return self.manifests[-1] if self.manifests else None


class FileManifestSink:
    """Writes each manifest to `<directory>/<runId>.json`, overwriting in place.

    The running manifest is replaced by the finished one, so the file for a run
    always holds its latest known state — a partially written directory after a
    crash still says which runs were in flight.
    """

    def __init__(self, directory: Path) -> None:
        self._directory = Path(directory)

    def emit(self, manifest: Mapping[str, Any]) -> None:
        self._directory.mkdir(parents=True, exist_ok=True)
        path = self._directory / "{}.json".format(manifest["runId"])
        path.write_text(
            json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
