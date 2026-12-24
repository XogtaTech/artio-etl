"""CDC target writer (blueprint row 31, §10).

Change events arrive with an operation and a sequence. Applying them correctly
is mostly about deciding what *not* to do: within a batch only the greatest
sequence per key survives, a replay at or below the recorded watermark is
ignored rather than reapplied, and an event whose operation is ambiguous stops
the batch instead of guessing.

Idempotence is the property that matters. The target commit and the watermark
update are not atomic (§10), so a crash between them is normal, and the next run
replays events it may already have applied. Every rule here is chosen so that
replaying produces the same table: dedup by greatest sequence, a watermark that
filters at-or-below, and a merge whose insert/update/delete are decided per key
rather than per event.

As in `scd2.py`, the decisions are pure functions and Spark appears only in the
writer, so the replay matrix in blueprint §16 is exercised on plain rows.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Protocol, Sequence, Tuple

from etl_engine.errors import (
    ErrorCode,
    ResolutionError,
    RuntimeExecutionError,
    SemanticValidationError,
    ValidationError,
    pointer,
)
from etl_engine.interpreter.execute import WriteResult
from etl_engine.models import LoadMode, LoadSpec, TargetFormat, TargetSpec
from etl_engine.targets.iceberg import (
    committed_snapshot_evidence,
    supports_snapshot_metadata,
)
from etl_engine.targets.append import qualified_name
from etl_engine.targets.scd2 import (
    MAX_COMMIT_RETRIES,
    MERGE,
    REWRITE,
    SAMPLE_LIMIT,
    is_commit_conflict,
    key_of,
    quote,
    require_strategy,
)

INSERT = "insert"
UPDATE = "update"
DELETE = "delete"

OPERATION_COLUMN = "__cdc_operation"

#: The column a soft delete sets, unless the load names another.
DEFAULT_DELETED_FLAG = "is_deleted"


@dataclass(frozen=True, slots=True)
class CdcColumns:
    keys: Tuple[str, ...]
    operation: str
    sequence: str
    operations: Mapping[str, Tuple[str, ...]]
    delete_mode: str = "hard"
    #: `deleteMode: soft` keeps a deleted key's row and sets this column on it
    #: (artio-etl's name for it, which a cdc load cannot override).
    deleted_flag: str = DEFAULT_DELETED_FLAG

    @property
    def soft(self) -> bool:
        return self.delete_mode == "soft"


def resolve_columns(load: LoadSpec) -> CdcColumns:
    return CdcColumns(
        keys=tuple(load.keys),
        operation=load.operation_column or "",
        sequence=load.sequence_column or "",
        operations={group: tuple(codes) for group, codes in load.operations.items()},
        delete_mode=str(load.delete_mode) if load.delete_mode else "hard",
        deleted_flag=load.deleted_flag or DEFAULT_DELETED_FLAG,
    )


def category_of(code: Any, operations: Mapping[str, Sequence[str]]) -> Optional[str]:
    """Which category an operation code belongs to, or None when it belongs to none.

    A code in two categories is not resolved here: `operation_problems` reports
    it, because silently preferring one category would apply half a batch the
    author did not intend.
    """
    for group in (INSERT, UPDATE, DELETE):
        if code in tuple(operations.get(group, ())):
            return group
    return None


def operation_problems(
    rows: Sequence[Mapping[str, Any]], columns: CdcColumns, index: int = 0
) -> List[ValidationError]:
    """Events whose operation or sequence cannot be interpreted."""
    path = pointer("pipeline", "targets", index, "load")
    problems: List[ValidationError] = []

    ambiguous = sorted({
        code
        for group in (INSERT, UPDATE, DELETE)
        for code in columns.operations.get(group, ())
        if sum(1 for other in (INSERT, UPDATE, DELETE) if code in columns.operations.get(other, ())) > 1
    })
    if ambiguous:
        problems.append(ValidationError(
            ErrorCode.UNSUPPORTED_TARGET_COMBINATION,
            path + pointer("operations"),
            "Operation code(s) {} belong to more than one category.".format(", ".join(map(str, ambiguous))),
            {"codes": ambiguous},
        ))

    unknown = sorted({
        str(row.get(columns.operation))
        for row in rows
        if category_of(row.get(columns.operation), columns.operations) is None
    })
    if unknown:
        problems.append(ValidationError(
            ErrorCode.UNSUPPORTED_TARGET_COMBINATION,
            path + pointer("operations"),
            "Operation code(s) {} are not configured.".format(", ".join(unknown[:SAMPLE_LIMIT])),
            {"codes": unknown[:SAMPLE_LIMIT]},
        ))

    null_sequence = [row for row in rows if row.get(columns.sequence) is None]
    if null_sequence:
        problems.append(ValidationError(
            ErrorCode.TARGET_KEY_NOT_FOUND,
            path + pointer("sequenceColumn"),
            "{} event(s) have a null {!r}; ordering would be undefined.".format(
                len(null_sequence), columns.sequence
            ),
            {"rows": len(null_sequence), "column": columns.sequence},
        ))

    null_keys = [row for row in rows if any(row.get(name) is None for name in columns.keys)]
    if null_keys:
        problems.append(ValidationError(
            ErrorCode.TARGET_KEY_NOT_FOUND,
            path + pointer("keys"),
            "{} event(s) have a null business key.".format(len(null_keys)),
            {"rows": len(null_keys)},
        ))

    return problems


def latest_per_key(
    rows: Sequence[Mapping[str, Any]], columns: CdcColumns, index: int = 0
) -> Tuple[List[Mapping[str, Any]], List[ValidationError]]:
    """Keep the greatest sequence per key (§10).

    Two events sharing the greatest sequence for one key are only acceptable if
    they are identical — otherwise the batch has no defined outcome, and
    choosing either would make the result depend on partition order.
    """
    grouped: Dict[Tuple[Any, ...], List[Mapping[str, Any]]] = {}
    for row in rows:
        grouped.setdefault(key_of(row, columns.keys), []).append(row)

    kept: List[Mapping[str, Any]] = []
    conflicts: List[Tuple[Any, ...]] = []
    for identity, events in grouped.items():
        greatest = max(event[columns.sequence] for event in events)
        tied = [event for event in events if event[columns.sequence] == greatest]
        if len(tied) > 1 and any(dict(event) != dict(tied[0]) for event in tied[1:]):
            conflicts.append(identity)
            continue
        kept.append(tied[0])

    problems = []
    if conflicts:
        problems.append(ValidationError(
            ErrorCode.UNSUPPORTED_TARGET_COMBINATION,
            pointer("pipeline", "targets", index, "load", "sequenceColumn"),
            "{} key(s) have conflicting events at the same sequence, e.g. {}.".format(
                len(conflicts), [list(item) for item in conflicts[:SAMPLE_LIMIT]]
            ),
            {"keys": [list(item) for item in conflicts[:SAMPLE_LIMIT]]},
        ))
    kept.sort(key=lambda row: str(key_of(row, columns.keys)))
    return kept, problems


def above_watermark(
    rows: Sequence[Mapping[str, Any]], columns: CdcColumns, watermark: Optional[Any]
) -> Tuple[List[Mapping[str, Any]], int]:
    """Drop replays: an event at or below the watermark was already applied.

    Returns the events to apply and how many were ignored, because "ignored" is
    a number an operator needs — a run that silently discards its whole batch
    looks identical to one that had nothing to do.
    """
    if watermark is None:
        return list(rows), 0
    kept = [row for row in rows if row[columns.sequence] > watermark]
    return kept, len(rows) - len(kept)


@dataclass(frozen=True, slots=True)
class CdcPlan:
    """What the deduplicated batch does, per category."""

    inserts: Tuple[Mapping[str, Any], ...] = ()
    updates: Tuple[Mapping[str, Any], ...] = ()
    deletes: Tuple[Mapping[str, Any], ...] = ()
    ignored: int = 0
    #: Deletes for keys the target does not hold: a no-op, but a counted one.
    missing_deletes: int = 0

    @property
    def watermark_candidates(self) -> Tuple[Mapping[str, Any], ...]:
        return self.inserts + self.updates + self.deletes

    def to_dict(self) -> dict:
        return {
            "inserted": len(self.inserts),
            "updated": len(self.updates),
            "deleted": len(self.deletes),
            "ignoredReplays": self.ignored,
            "missingDeletes": self.missing_deletes,
        }


def plan(
    rows: Sequence[Mapping[str, Any]],
    existing_keys: Sequence[Tuple[Any, ...]],
    columns: CdcColumns,
    watermark: Optional[Any] = None,
    index: int = 0,
) -> Tuple[CdcPlan, List[ValidationError]]:
    """Decide the effect of a batch against the keys the target already holds."""
    problems = operation_problems(rows, columns, index)
    if problems:
        return CdcPlan(), problems

    deduplicated, problems = latest_per_key(rows, columns, index)
    if problems:
        return CdcPlan(), problems

    applicable, ignored = above_watermark(deduplicated, columns, watermark)
    present = set(existing_keys)

    inserts, updates, deletes = [], [], []
    missing_deletes = 0
    failures: List[ValidationError] = []
    path = pointer("pipeline", "targets", index, "load")

    for row in applicable:
        identity = key_of(row, columns.keys)
        category = category_of(row.get(columns.operation), columns.operations)
        if category == INSERT:
            if identity in present:
                # An insert for a key that exists means the stream and the table
                # disagree about history; applying it would double the row.
                failures.append(ValidationError(
                    ErrorCode.TARGET_WRITE_FAILED,
                    path,
                    "Insert event for existing key {}.".format(list(identity)),
                    {"key": list(identity), "operation": INSERT},
                ))
            else:
                inserts.append(row)
        elif category == UPDATE:
            if identity in present:
                updates.append(row)
            else:
                failures.append(ValidationError(
                    ErrorCode.TARGET_WRITE_FAILED,
                    path,
                    "Update event for missing key {}.".format(list(identity)),
                    {"key": list(identity), "operation": UPDATE},
                ))
        elif category == DELETE:
            if identity in present:
                deletes.append(row)
            else:
                # A delete for an absent key is the one asymmetry: replaying a
                # delete must stay harmless, so it is counted, not failed.
                missing_deletes += 1

    return (
        CdcPlan(
            inserts=tuple(inserts),
            updates=tuple(updates),
            deletes=tuple(deletes),
            ignored=ignored,
            missing_deletes=missing_deletes,
        ),
        failures,
    )


def next_watermark(rows: Sequence[Mapping[str, Any]], columns: CdcColumns, current: Optional[Any]) -> Optional[Any]:
    """The greatest sequence applied, never moving backwards."""
    if not rows:
        return current
    greatest = max(row[columns.sequence] for row in rows)
    if current is None:
        return greatest
    return max(current, greatest)


# --- watermark storage ------------------------------------------------------


def as_instant(value: Any) -> Any:
    """A timestamp sequence value as an aware UTC datetime; any other as it is.

    Spark hands a TIMESTAMP over as a naive datetime in this process's zone,
    where the two passes of the hour a change to winter time repeats compare as
    one: a later event looked like a replay. A recorded watermark is text.
    """
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    return value.astimezone(timezone.utc) if isinstance(value, datetime) else value


class WatermarkStore(Protocol):
    def get(self, target: str) -> Optional[Any]: ...
    def set(self, target: str, value: Any) -> None: ...


class MemoryWatermarkStore:
    def __init__(self, initial: Optional[Mapping[str, Any]] = None) -> None:
        self._values: Dict[str, Any] = dict(initial or {})

    def get(self, target: str) -> Optional[Any]:
        return self._values.get(target)

    def set(self, target: str, value: Any) -> None:
        self._values[target] = value


class FileWatermarkStore:
    """Watermarks in one JSON file, keyed by qualified table name.

    Written after the target commit, never before: a watermark ahead of the
    table would make the next run skip events that were never applied, and a
    watermark behind it only causes a replay the merge is built to absorb.
    """

    def __init__(self, path: Path) -> None:
        self._path = Path(path)

    def _read(self) -> Dict[str, Any]:
        if not self._path.exists():
            return {}
        return json.loads(self._path.read_text(encoding="utf-8"))

    def get(self, target: str) -> Optional[Any]:
        return self._read().get(target)

    def set(self, target: str, value: Any) -> None:
        values = self._read()
        # A timestamp with its offset, never a bare wall clock (as_instant).
        values[target] = value.isoformat() if isinstance(value, datetime) else value
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._path.write_text(json.dumps(values, indent=2, sort_keys=True) + "\n", encoding="utf-8")


# --- SQL --------------------------------------------------------------------


def payload_columns(available: Sequence[str], columns: CdcColumns) -> List[str]:
    """The columns the target holds: everything except the change metadata.

    The operation and sequence drive the decision; they are not part of the
    dimension. §10 says an update touches non-metadata columns, and writing the
    metadata would leave the target carrying a column whose meaning changes with
    every event.
    """
    metadata = {columns.operation, columns.sequence}
    return [name for name in available if name not in metadata]


def rewrite_frame(target: Any, staged: Any, decided: "CdcPlan", columns: CdcColumns) -> Any:
    """The table's complete new state, computed in Spark (ADR 0004).

    Deleted and updated keys are removed from what is kept, then the winning
    events are added back — which is the same per-key decision the merge makes,
    expressed as a set operation.

    A soft delete keeps the key's row as the table holds it and sets the deleted
    flag; an insert for a key whose row is soft-deleted brings it back.
    """
    from pyspark.sql import functions as F  # noqa: N812

    keys = list(columns.keys)
    ordered = target.columns

    def key_frame(rows) -> Any:
        if not rows:
            return target.select(*keys).limit(0)
        identities = [tuple(row[name] for name in keys) for row in rows]
        return staged.sparkSession.createDataFrame(identities, target.select(*keys).schema)

    if columns.soft:
        replaced = key_frame(list(decided.updates) + list(decided.deletes) + list(decided.inserts))
        kept = target.join(replaced, keys, "left_anti")
        flagged = (
            target.join(key_frame(decided.deletes), keys, "inner")
            .withColumn(columns.deleted_flag, F.lit(True))
        )
        written = list(decided.updates) + list(decided.inserts)
        result = kept.select(*ordered).unionByName(flagged.select(*ordered))
    else:
        replaced = key_frame(list(decided.updates) + list(decided.deletes))
        kept = target.join(replaced, keys, "left_anti")
        written = list(decided.updates) + list(decided.inserts)
        result = kept.select(*ordered)

    written_keys = [tuple(row[name] for name in keys) for row in written]
    if not written_keys:
        return result

    condition = None
    for identity in written_keys:
        match = None
        for name, value in zip(keys, identity):
            part = F.col(name).eqNullSafe(F.lit(value))
            match = part if match is None else (match & part)
        condition = match if condition is None else (condition | match)

    applied = staged.filter(condition)
    if columns.soft:
        applied = applied.withColumn(columns.deleted_flag, F.lit(False))
    return result.unionByName(applied.select(*ordered))


def merge_statement(table: str, source: str, columns: CdcColumns, insert_columns: Sequence[str]) -> str:
    """One merge that inserts, updates and deletes by category.

    The staged source carries one row per key — the winning event — tagged with
    its category, so the merge decides per key. Only identifiers are
    interpolated; values arrive through the staged dataframe.

    With `deleteMode: soft` a delete sets the deleted flag on the row the table
    holds and leaves its values; an update, and an insert for a key whose row is
    soft-deleted, write the values and clear the flag.
    """
    on = " AND ".join("t.{key} = s.{key}".format(key=quote(key)) for key in columns.keys)
    assignments = ", ".join(
        "t.{name} = s.{name}".format(name=quote(name)) for name in insert_columns
    )
    projected = ", ".join(quote(name) for name in insert_columns)
    values = ", ".join("s.{}".format(quote(name)) for name in insert_columns)
    operation = quote(OPERATION_COLUMN)

    if columns.soft:
        flag = quote(columns.deleted_flag)
        return (
            "MERGE INTO {table} t\n"  # nosec B608 -- identifiers are validated by qualified_name()/IDENTIFIER_PART and quoted
            "USING {source} s\n"
            "ON {on}\n"
            "WHEN MATCHED AND s.{operation} = 'delete' THEN UPDATE SET t.{flag} = true\n"
            "WHEN MATCHED AND s.{operation} IN ('update', 'insert') THEN UPDATE SET {assignments}, t.{flag} = false\n"
            "WHEN NOT MATCHED AND s.{operation} = 'insert' THEN INSERT ({projected}, {flag}) VALUES ({values}, false)"
        ).format(
            table=table,
            source=source,
            on=on,
            operation=operation,
            flag=flag,
            assignments=assignments,
            projected=projected,
            values=values,
        )

    return (
        "MERGE INTO {table} t\n"  # nosec B608 -- identifiers are validated by qualified_name()/IDENTIFIER_PART and quoted
        "USING {source} s\n"
        "ON {on}\n"
        "WHEN MATCHED AND s.{operation} = 'delete' THEN DELETE\n"
        "WHEN MATCHED AND s.{operation} = 'update' THEN UPDATE SET {assignments}\n"
        "WHEN NOT MATCHED AND s.{operation} = 'insert' THEN INSERT ({projected}) VALUES ({values})"
    ).format(
        table=table,
        source=source,
        on=on,
        operation=operation,
        assignments=assignments,
        projected=projected,
        values=values,
    )


# --- writer -----------------------------------------------------------------


def check_supported(target: TargetSpec, index: int = 0) -> None:
    errors = []
    path = pointer("pipeline", "targets", index)
    load = target.load

    if load.mode is not LoadMode.CDC:
        errors.append(ValidationError(
            ErrorCode.UNSUPPORTED_TARGET_COMBINATION,
            path + pointer("load", "mode"),
            "The CDC writer does not handle load mode {!r}.".format(str(load.mode)),
            {"mode": str(load.mode)},
        ))
    if target.format is TargetFormat.DELTA:
        # Delta accepts inserts only in v1 (§3.5); update and delete events are
        # rejected rather than applied through a path that has not been proven.
        mutating = [group for group in (UPDATE, DELETE) if load.operations.get(group)]
        if mutating:
            errors.append(ValidationError(
                ErrorCode.UNSUPPORTED_TARGET_COMBINATION,
                path + pointer("load", "operations"),
                "Delta CDC accepts inserts only in v1; remove the {} operation(s).".format(
                    ", ".join(mutating)
                ),
                {"operations": mutating},
            ))
    if errors:
        raise SemanticValidationError(errors)


class CdcTargetWriter:
    """Applies a change batch, then records the watermark it reached.

    Either strategy applies the same per-key decisions (ADR 0004): `merge`
    issues one `MERGE INTO` against a format with row-level writes, `rewrite`
    replaces the table with its computed new state and runs anywhere.
    """

    def __init__(
        self,
        spark: Any,
        watermarks: Optional[WatermarkStore] = None,
        strategy: str = MERGE,
        staging_root: Optional[str] = None,
    ) -> None:
        self._spark = spark
        self._watermarks = watermarks or MemoryWatermarkStore()
        self._strategy = require_strategy(strategy)
        self._staging_root = staging_root

    def write(self, dataframe: Any, target: TargetSpec, index: int = 0) -> WriteResult:
        check_supported(target, index)
        columns = resolve_columns(target.load)
        table = qualified_name(target, index)

        self._verify_schema(dataframe, columns, index)
        watermark = self._watermarks.get(table)

        # The batch is small by construction — one row per key after dedup — so
        # deciding in Python keeps every rule in one testable place.
        rows = [row.asDict() for row in dataframe.collect()]
        if dataframe.schema[columns.sequence].dataType.typeName() == "timestamp":
            watermark = as_instant(watermark)
            for row in rows:
                row[columns.sequence] = as_instant(row[columns.sequence])
        existing = self._existing_keys(table, columns, rows)
        decided, problems = plan(rows, existing, columns, watermark, index)
        if problems:
            raise ResolutionError(problems)

        applied: Dict[str, Any] = {}
        capture_snapshot = False
        if decided.watermark_candidates:
            capture_snapshot = target.format is TargetFormat.ICEBERG and (
                supports_snapshot_metadata(self._spark, table)
            )
            applied = self._apply(dataframe, decided, columns, table, target, index)

        # After the commit, never before: a watermark ahead of the table would
        # skip events that were never applied.
        self._watermarks.set(table, next_watermark(decided.watermark_candidates, columns, watermark))

        details = {
            "table": table,
            "mode": "cdc",
            "strategy": self._strategy,
            **decided.to_dict(),
            **applied,
        }
        if capture_snapshot:
            details.update(committed_snapshot_evidence(self._spark, table))
        return WriteResult(
            rows_written=len(decided.inserts) + len(decided.updates),
            details=details,
        )

    def _apply(
        self,
        dataframe: Any,
        decided: CdcPlan,
        columns: CdcColumns,
        table: str,
        target: TargetSpec,
        index: int,
    ) -> Dict[str, Any]:
        # Only payload columns reach the target; the operation and sequence
        # decided what to do and are not part of its schema.
        written = payload_columns(dataframe.columns, columns)
        staged_view = self._stage(dataframe, decided, columns)

        if self._strategy == MERGE:
            self._commit(merge_statement(table, staged_view, columns, written), target, index)
            return {}

        from etl_engine.targets.replace import replace_table

        existing = self._spark.table(table)
        staged = self._spark.table(staged_view)
        if columns.soft:
            from pyspark.sql import functions as F  # noqa: N812

            staged = staged.withColumn(columns.deleted_flag, F.lit(False))
        staged = staged.select(*existing.columns)
        state = rewrite_frame(existing, staged, decided, columns)
        replacement = replace_table(
            self._spark, table, state, self._staging_root, run_token=str(index)
        )
        return replacement.to_dict()

    def _verify_schema(self, dataframe: Any, columns: CdcColumns, index: int) -> None:
        available = set(dataframe.columns)
        missing = [
            name
            for name in (*columns.keys, columns.operation, columns.sequence)
            if name and name not in available
        ]
        if missing:
            raise ResolutionError([
                ValidationError(
                    ErrorCode.TARGET_KEY_NOT_FOUND,
                    pointer("pipeline", "targets", index, "load"),
                    "Column(s) {} are required by the CDC load but not produced.".format(
                        ", ".join(sorted(missing))
                    ),
                    {"columns": sorted(missing)},
                )
            ])

    def _existing_keys(
        self, table: str, columns: CdcColumns, rows: Sequence[Mapping[str, Any]]
    ) -> List[Tuple[Any, ...]]:
        """Which of the batch's keys the target already holds."""
        try:
            target = self._spark.table(table)
        except Exception:  # noqa: BLE001 - absent table; the merge reports it
            return []
        wanted = {key_of(row, columns.keys) for row in rows}
        if columns.soft:
            # A soft-deleted row is not a live key: an insert may bring it back,
            # and a delete for it has nothing left to delete.
            from pyspark.sql import functions as F  # noqa: N812

            target = target.filter(~F.coalesce(F.col(columns.deleted_flag), F.lit(False)))
        present = [
            key_of(row.asDict(), columns.keys)
            for row in target.select(*columns.keys).collect()
        ]
        return [identity for identity in present if identity in wanted]

    def _stage(self, dataframe: Any, decided: CdcPlan, columns: CdcColumns) -> str:
        from pyspark.sql import functions as F  # noqa: N812

        categories = {
            key_of(row, columns.keys): category
            for category, group in (
                (INSERT, decided.inserts), (UPDATE, decided.updates), (DELETE, decided.deletes)
            )
            for row in group
        }
        winning = {key_of(row, columns.keys): row[columns.sequence] for row in decided.watermark_candidates}

        condition = None
        for identity, sequence in winning.items():
            match = None
            for name, value in zip(columns.keys, identity):
                part = F.col(name).eqNullSafe(F.lit(value))
                match = part if match is None else (match & part)
            match = match & (F.col(columns.sequence) == F.lit(sequence))
            condition = match if condition is None else (condition | match)

        staged = dataframe.filter(condition) if condition is not None else dataframe.limit(0)

        operation = F.lit(None).cast("string")
        for identity, category in categories.items():
            match = None
            for name, value in zip(columns.keys, identity):
                part = F.col(name).eqNullSafe(F.lit(value))
                match = part if match is None else (match & part)
            operation = F.when(match, F.lit(category)).otherwise(operation)

        view = "cdc_staged_{}".format(abs(hash(tuple(dataframe.columns))) % 10_000_000)
        staged.withColumn(OPERATION_COLUMN, operation).createOrReplaceTempView(view)
        return view

    def _commit(self, statement: str, target: TargetSpec, index: int) -> None:
        attempts = 0
        while True:
            try:
                self._spark.sql(statement)
                return
            except Exception as failure:  # noqa: BLE001 - re-raised as a typed error
                attempts += 1
                if is_commit_conflict(failure) and attempts <= MAX_COMMIT_RETRIES:
                    continue
                code = (
                    ErrorCode.WRITE_CONFLICT if is_commit_conflict(failure)
                    else ErrorCode.TARGET_WRITE_FAILED
                )
                raise RuntimeExecutionError([
                    ValidationError(
                        code,
                        pointer("pipeline", "targets", index),
                        "CDC merge into {!r} failed after {} attempt(s): {}".format(
                            target.table, attempts, str(failure).splitlines()[0][:400]
                        ),
                        {"table": target.table, "attempts": attempts},
                    )
                ]) from failure
