"""Target writers and the dispatch that picks one per load mode.

`build_target_writer` is the composition point, mirroring
`sources.build_source_registry`: one place decides which writer owns which mode,
so a caller assembling a run cannot wire three quarters of the mapping.

Dispatch is closed. A mode with no registered writer is a typed error rather
than a fallback to append — degrading SCD2 to an append would look like a
successful run and silently lose history.
"""

from typing import Any, Dict, Optional

from etl_engine.errors import (
    ErrorCode,
    SemanticValidationError,
    ValidationError,
    pointer,
)
from etl_engine.interpreter.execute import WriteResult
from etl_engine.models import LoadMode, TargetSpec


class TargetWriterRegistry:
    """Routes a target to the writer that implements its load mode."""

    def __init__(self, writers: Optional[Dict[LoadMode, Any]] = None) -> None:
        self._writers: Dict[LoadMode, Any] = dict(writers or {})

    def register(self, mode: LoadMode, writer: Any) -> None:
        if mode in self._writers:
            raise ValueError("a writer is already registered for {}".format(mode))
        self._writers[mode] = writer

    @property
    def supported(self) -> tuple:
        return tuple(sorted(str(mode) for mode in self._writers))

    def resolve(self, target: TargetSpec, index: int = 0) -> Any:
        writer = self._writers.get(target.load.mode)
        if writer is None:
            raise SemanticValidationError([
                ValidationError(
                    ErrorCode.UNSUPPORTED_TARGET_COMBINATION,
                    pointer("pipeline", "targets", index, "load", "mode"),
                    "No writer is registered for load mode {!r}.".format(str(target.load.mode)),
                    {"mode": str(target.load.mode), "supported": list(self.supported)},
                )
            ])
        return writer

    def write(self, dataframe: Any, target: TargetSpec, index: int = 0) -> WriteResult:
        return self.resolve(target, index).write(dataframe, target, index)


def build_target_writer(
    spark: Any,
    create_missing: bool = False,
    watermarks: Any = None,
    merge_strategy: str = "merge",
    staging_root: Optional[str] = None,
    parameters: Optional[Any] = None,
) -> TargetWriterRegistry:
    """Register every writer the engine implements today.

    `merge_strategy` selects how SCD2 and CDC apply their batch (ADR 0004):
    `merge` needs a format with row-level writes and commits atomically;
    `rewrite` replaces the whole table and runs anywhere Spark can write.
    """
    from etl_engine.targets.append import AppendTargetWriter
    from etl_engine.targets.cdc import CdcTargetWriter
    from etl_engine.targets.scd2 import Scd2TargetWriter

    append = AppendTargetWriter(spark, create_missing=create_missing, parameters=parameters)
    registry = TargetWriterRegistry()
    registry.register(LoadMode.APPEND, append)
    registry.register(LoadMode.OVERWRITE, append)
    registry.register(
        LoadMode.SCD2,
        Scd2TargetWriter(spark, strategy=merge_strategy, staging_root=staging_root),
    )
    registry.register(
        LoadMode.CDC,
        CdcTargetWriter(spark, watermarks, strategy=merge_strategy, staging_root=staging_root),
    )
    return registry


__all__ = ["TargetWriterRegistry", "build_target_writer"]
