"""SCD2 target writer (blueprint row 30, §9).

A slowly-changing dimension keeps history: when a tracked value changes, the
current row is closed and a new version is inserted. Both halves must land
together — a close without its insert loses the record, an insert without its
close gives the key two current rows — so the write is one `MERGE`, and the
table format commits it atomically.

The decisions live in pure functions at the top of this module: what a row does
against the target, whether the batch is safe to apply at all, and what SQL to
emit. Spark appears only in the writer at the bottom. That split is what lets
the scenario matrix in blueprint §16 be tested exhaustively on plain rows,
including the cases (duplicate keys, late arrivals, conflicting retries) that
would otherwise need a live Iceberg catalog to reach.

Equality on tracked values is null-safe: a value that changes from NULL to
something, or back, is a change. A change hash exists to make the merge
predicate cheap, but the column comparison stays the oracle — a hash collision
must never be able to report "unchanged".
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple, Union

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
from etl_engine.targets.append import IDENTIFIER_PART, qualified_name

#: What one incoming row does to the target.
INSERT = "insert"
UNCHANGED = "unchanged"
CLOSE_AND_INSERT = "close_and_insert"

#: How the batch is applied (ADR 0004). `merge` rewrites affected files and
#: commits atomically but needs a format with row-level writes; `rewrite`
#: replaces the whole table and runs anywhere Spark can write.
MERGE = "merge"
REWRITE = "rewrite"
STRATEGIES = (MERGE, REWRITE)


def require_strategy(strategy: str) -> str:
    if strategy not in STRATEGIES:
        raise ValueError(
            "unknown merge strategy {!r}; expected one of {}".format(strategy, ", ".join(STRATEGIES))
        )
    return strategy

#: Defaults for the target metadata columns when the load does not name them.
DEFAULT_EFFECTIVE_TO = "effective_to"
DEFAULT_CURRENT_FLAG = "is_current"

#: The open-ended end of a current row.
OPEN_EFFECTIVE_TO = None

#: How many offending keys a precondition failure reports. Enough to diagnose,
#: not enough to turn an error message into a data dump.
SAMPLE_LIMIT = 5

#: Retries for a recognised commit conflict (§9). An unknown write failure is
#: never retried: repeating an operation whose effect is unknown is how a
#: dimension acquires duplicate versions.
MAX_COMMIT_RETRIES = 2

CONFLICT_MARKERS = (
    "commit conflict",
    "concurrent",
    "conflictingcommit",
    "validationexception: cannot commit",
    "commitfailedexception",
    "concurrentmodificationexception",
)


@dataclass(frozen=True, slots=True)
class Scd2Columns:
    """The columns SCD2 reads and writes, resolved once."""

    keys: Tuple[str, ...]
    tracked: Tuple[str, ...]
    effective_from: str
    effective_to: str
    current_flag: str
    #: Contract 1.6. The column a deletion is recorded in: `true` on a version
    #: closed by a delete event, `false` on every other version.
    deleted_flag: Optional[str] = None
    #: `deletes.detectedBy: operation` (ADR 0003): the incoming column carrying
    #: each row's operation code, and the codes that mean "delete". A delete row
    #: closes the key's open version at its own effectiveFrom, marks it deleted
    #: and opens nothing; the row itself is not written. Empty when the load
    #: declares `none`.
    operation: Optional[str] = None
    delete_codes: Tuple[str, ...] = ()

    @property
    def metadata(self) -> Tuple[str, ...]:
        base = (self.effective_to, self.current_flag)
        return base + ((self.deleted_flag,) if self.deleted_flag else ())


def resolve_columns(load: LoadSpec) -> Scd2Columns:
    deletes = load.deletes or {}
    by_operation = deletes.get("detectedBy") == "operation"
    return Scd2Columns(
        keys=tuple(load.keys),
        tracked=tuple(load.tracked_columns),
        effective_from=load.effective_from or "",
        effective_to=load.effective_to or DEFAULT_EFFECTIVE_TO,
        current_flag=load.current_flag or DEFAULT_CURRENT_FLAG,
        deleted_flag=load.deleted_flag,
        operation=deletes.get("operationColumn") if by_operation else None,
        delete_codes=tuple(deletes.get("codes", ())) if by_operation else (),
    )


def null_safe_equal(left: Any, right: Any) -> bool:
    """`NULL == NULL` is true here, and NaN equals itself.

    SQL's three-valued logic would make an unchanged NULL look like a change and
    rewrite history on every run.
    """
    if left is None or right is None:
        return left is None and right is None
    if isinstance(left, float) and isinstance(right, float):
        if left != left and right != right:  # both NaN
            return True
    return bool(left == right)


def classify(
    incoming: Mapping[str, Any],
    current: Optional[Mapping[str, Any]],
    tracked: Sequence[str],
) -> str:
    """What this row does: insert, nothing, or close-and-insert (§9)."""
    if current is None:
        return INSERT
    if all(null_safe_equal(incoming.get(name), current.get(name)) for name in tracked):
        return UNCHANGED
    return CLOSE_AND_INSERT


def change_hash(values: Iterable[Any]) -> str:
    """A canonical digest of tracked values.

    Used to keep the merge predicate short. It is an optimisation, never the
    decision: the writer still compares columns, so a collision cannot cause a
    change to be missed.
    """
    parts = ["\x00" if value is None else repr(value) for value in values]
    return hashlib.sha256("\x1f".join(parts).encode("utf-8")).hexdigest()[:32]


def key_of(row: Mapping[str, Any], keys: Sequence[str]) -> Tuple[Any, ...]:
    return tuple(row.get(name) for name in keys)


# --- preconditions ----------------------------------------------------------


def input_problems(
    rows: Sequence[Mapping[str, Any]], columns: Scd2Columns, index: int = 0
) -> List[ValidationError]:
    """Everything wrong with the incoming batch, checked before any mutation.

    SCD2 is only well-defined when a batch carries at most one row per business
    key: two rows for one key have no defined order, so which becomes current
    would depend on Spark's partitioning that day.
    """
    path = pointer("pipeline", "targets", index, "load")
    problems: List[ValidationError] = []

    null_keys = [row for row in rows if any(row.get(name) is None for name in columns.keys)]
    if null_keys:
        problems.append(ValidationError(
            ErrorCode.TARGET_KEY_NOT_FOUND,
            path + pointer("keys"),
            "{} incoming row(s) have a null business key.".format(len(null_keys)),
            {"rows": len(null_keys)},
        ))

    seen: Dict[Tuple[Any, ...], int] = {}
    for row in rows:
        identity = key_of(row, columns.keys)
        seen[identity] = seen.get(identity, 0) + 1
    duplicates = sorted(
        (identity for identity, count in seen.items() if count > 1), key=lambda item: str(item)
    )
    if duplicates:
        problems.append(ValidationError(
            ErrorCode.TARGET_KEY_NOT_FOUND,
            path + pointer("keys"),
            "SCD2 input must hold at most one row per key; {} key(s) repeat, e.g. {}.".format(
                len(duplicates), _sample(duplicates)
            ),
            {"duplicates": len(duplicates), "sample": [list(item) for item in duplicates[:SAMPLE_LIMIT]]},
        ))

    if columns.effective_from:
        missing = [row for row in rows if row.get(columns.effective_from) is None]
        if missing:
            problems.append(ValidationError(
                ErrorCode.TARGET_KEY_NOT_FOUND,
                path + pointer("effectiveFrom"),
                "{} incoming row(s) have a null {!r}.".format(len(missing), columns.effective_from),
                {"rows": len(missing), "column": columns.effective_from},
            ))

    return problems


def target_problems(
    current: Sequence[Mapping[str, Any]], columns: Scd2Columns, index: int = 0
) -> List[ValidationError]:
    """The target's own invariants: one current row per key, metadata present."""
    path = pointer("pipeline", "targets", index, "load")
    problems: List[ValidationError] = []

    seen: Dict[Tuple[Any, ...], int] = {}
    for row in current:
        identity = key_of(row, columns.keys)
        seen[identity] = seen.get(identity, 0) + 1
    duplicates = sorted(
        (identity for identity, count in seen.items() if count > 1), key=lambda item: str(item)
    )
    if duplicates:
        # Two current rows for one key means an earlier run half-committed, and
        # merging into it would compound the damage.
        problems.append(ValidationError(
            ErrorCode.TARGET_KEY_NOT_FOUND,
            path + pointer("keys"),
            "Target holds more than one current row for {} key(s), e.g. {}.".format(
                len(duplicates), _sample(duplicates)
            ),
            {"duplicates": len(duplicates), "sample": [list(item) for item in duplicates[:SAMPLE_LIMIT]]},
        ))
    return problems


def late_arrival_problems(
    rows: Sequence[Mapping[str, Any]],
    current_by_key: Mapping[Tuple[Any, ...], Mapping[str, Any]],
    columns: Scd2Columns,
    index: int = 0,
) -> List[ValidationError]:
    """An incoming version must be newer than the row it would close (§9).

    Closing a current row with an earlier timestamp produces a version whose
    validity range runs backwards, which no reader can interpret.
    """
    late = []
    for row in rows:
        current = current_by_key.get(key_of(row, columns.keys))
        if current is None:
            continue
        incoming_from = row.get(columns.effective_from)
        current_from = current.get(columns.effective_from)
        if incoming_from is None or current_from is None:
            continue
        if incoming_from < current_from:
            late.append(key_of(row, columns.keys))

    if not late:
        return []
    return [ValidationError(
        ErrorCode.TARGET_KEY_NOT_FOUND,
        pointer("pipeline", "targets", index, "load", "effectiveFrom"),
        "{} incoming row(s) are older than the current version, e.g. {}.".format(
            len(late), _sample(late)
        ),
        {"keys": len(late), "sample": [list(item) for item in late[:SAMPLE_LIMIT]]},
    )]


def _sample(items: Sequence[Tuple[Any, ...]]) -> str:
    return ", ".join(str(list(item)) for item in items[:SAMPLE_LIMIT])


# --- planning ---------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Scd2Plan:
    """What the batch would do, before anything is written."""

    inserts: Tuple[Mapping[str, Any], ...]
    closes: Tuple[Mapping[str, Any], ...]
    unchanged: Tuple[Mapping[str, Any], ...]

    @property
    def rows_written(self) -> int:
        # Every close is paired with the insert of its successor.
        return len(self.inserts) + len(self.closes)

    def to_dict(self) -> dict:
        return {
            "inserted": len(self.inserts),
            "closed": len(self.closes),
            "unchanged": len(self.unchanged),
        }


def plan(
    rows: Sequence[Mapping[str, Any]],
    current: Sequence[Mapping[str, Any]],
    columns: Scd2Columns,
) -> Scd2Plan:
    """Classify every incoming row against the target's current rows."""
    current_by_key = {key_of(row, columns.keys): row for row in current}
    inserts, closes, unchanged = [], [], []

    for row in rows:
        existing = current_by_key.get(key_of(row, columns.keys))
        decision = classify(row, existing, columns.tracked)
        if decision == INSERT:
            inserts.append(row)
        elif decision == UNCHANGED:
            unchanged.append(row)
        else:
            closes.append(row)
            inserts.append(row)

    return Scd2Plan(tuple(inserts), tuple(closes), tuple(unchanged))


# --- SQL --------------------------------------------------------------------


def quote(identifier: str) -> str:
    """Backtick-quote one identifier part, refusing anything unquotable."""
    if not IDENTIFIER_PART.match(identifier):
        raise SemanticValidationError([
            ValidationError(
                ErrorCode.UNSUPPORTED_TARGET_COMBINATION,
                pointer("pipeline", "targets"),
                "Column name {!r} is not a plain identifier.".format(identifier),
                {"column": identifier},
            )
        ])
    return "`{}`".format(identifier.replace("`", "``"))


MERGE_KEY = "__scd2_merge_key"
ACTION_COLUMN = "__scd2_action"


def merge_statement(table: str, source: str, columns: Scd2Columns, insert_columns: Sequence[str]) -> str:
    """The single statement that closes current rows and inserts new versions.

    A merge cannot insert a row for a key it has just matched, so the staged
    source carries each changed key twice: once with the real key (to close the
    current row) and once with a null merge key (to insert the new version).
    That is what makes close-and-insert one atomic commit instead of two
    statements with a window between them.

    No data value is interpolated here — only identifiers, each quoted and
    validated. Values arrive through the staged dataframe.
    """
    on = " AND ".join(
        "t.{key} = s.{key}".format(key=quote(key)) for key in columns.keys
    )
    projected = ", ".join(quote(name) for name in insert_columns)
    values = ", ".join("s.{}".format(quote(name)) for name in insert_columns)

    # A delete event closes the open version exactly as a superseding row does,
    # and also records that it was a deletion. The action literals are fixed
    # text, so still no data is interpolated.
    if columns.operation and columns.deleted_flag:
        actions = "IN ('close', 'delete')"
        deleted = ", t.{} = (s.{} = 'delete')".format(quote(columns.deleted_flag), quote(ACTION_COLUMN))
    elif columns.operation:
        actions = "IN ('close', 'delete')"
        deleted = ""
    else:
        actions = "= 'close'"
        deleted = ""

    return (
        "MERGE INTO {table} t\n"  # nosec B608 -- identifiers are validated by qualified_name()/IDENTIFIER_PART and quoted
        "USING {source} s\n"
        "ON s.{merge_key} IS NOT NULL AND {on}\n"
        "WHEN MATCHED AND s.{action} " + actions + " AND t.{flag} = true THEN\n"  # nosec B608 -- identifiers are validated by qualified_name()/IDENTIFIER_PART and quoted
        "  UPDATE SET t.{effective_to} = s.{effective_from}, t.{flag} = false" + deleted + "\n"
        "WHEN NOT MATCHED THEN\n"
        "  INSERT ({projected}) VALUES ({values})"
    ).format(
        table=table,
        source=source,
        merge_key=quote(MERGE_KEY),
        on=on,
        action=quote(ACTION_COLUMN),
        flag=quote(columns.current_flag),
        effective_to=quote(columns.effective_to),
        effective_from=quote(columns.effective_from),
        projected=projected,
        values=values,
    )


def is_commit_conflict(failure: BaseException) -> bool:
    """Whether a write failure is the one kind worth retrying (§9)."""
    text = "{}: {}".format(type(failure).__name__, failure).lower()
    return any(marker in text for marker in CONFLICT_MARKERS)


# --- rewrite strategy -------------------------------------------------------


def rewrite_frame(target: Any, incoming: Any, columns: Scd2Columns) -> Any:
    """The table's complete new state, computed in Spark (ADR 0004).

    Same rules as the merge, expressed as dataframe operations so they run on a
    format with no row-level writes: history untouched, current rows for changed
    keys closed, everything else left alone, new versions appended.

    Returned in the target's column order — `insertInto` matches by position,
    and a silently reordered column would land in the wrong field.
    """
    from pyspark.sql import functions as F  # noqa: N812

    keys = list(columns.keys)
    flag = columns.current_flag

    # Delete events (`detectedBy: operation`) are taken out of the batch first:
    # they close an open version and open nothing, and the delete row itself is
    # never written.
    deletions = None
    if columns.operation:
        is_delete = F.coalesce(F.col(columns.operation).isin(list(columns.delete_codes)), F.lit(False))
        deletions = incoming.filter(is_delete)
        incoming = incoming.filter(~is_delete)

    current = target.filter(F.col(flag) == True)  # noqa: E712
    history = target.filter((F.col(flag) != True) | F.col(flag).isNull())  # noqa: E712

    # A key changes when any tracked value differs, null-safely. `eqNullSafe`
    # is what keeps an unchanged NULL from looking like a change.
    matched = current.alias("t").join(incoming.alias("s"), keys, "inner")
    differs = None
    for name in columns.tracked:
        condition = ~F.col("t.{}".format(name)).eqNullSafe(F.col("s.{}".format(name)))
        differs = condition if differs is None else (differs | condition)
    changed_keys = (
        matched.filter(differs).select(*[F.col("t.{}".format(key)).alias(key) for key in keys]).distinct()
        if differs is not None
        else current.select(*keys).limit(0)
    )

    closed = (
        current.join(changed_keys, keys, "inner")
        .drop(columns.effective_to, flag)
        .join(
            incoming.select(*keys, F.col(columns.effective_from).alias("__closing_at")),
            keys,
            "inner",
        )
        .withColumn(columns.effective_to, F.col("__closing_at"))
        .withColumn(flag, F.lit(False))
        .drop("__closing_at")
    )
    closed_by_delete = None
    ended_keys = changed_keys
    if deletions is not None:
        closed_by_delete = (
            current.join(
                deletions.select(*keys, F.col(columns.effective_from).alias("__closing_at")),
                keys,
                "inner",
            )
            .drop(columns.effective_to, flag)
            .withColumn(columns.effective_to, F.col("__closing_at"))
            .withColumn(flag, F.lit(False))
            .drop("__closing_at")
        )
        if columns.deleted_flag:
            closed_by_delete = closed_by_delete.withColumn(columns.deleted_flag, F.lit(True))
        ended_keys = changed_keys.unionByName(deletions.select(*keys)).distinct()
    untouched = current.join(ended_keys, keys, "left_anti")

    # New versions: the changed keys, plus keys the target has never seen.
    unseen = incoming.join(current.select(*keys), keys, "left_anti").select(*keys)
    inserting = incoming.join(changed_keys.unionByName(unseen).distinct(), keys, "inner")
    inserts = (
        inserting.withColumn(columns.effective_to, F.lit(None).cast(_effective_type(incoming, columns)))
        .withColumn(flag, F.lit(True))
    )
    if columns.deleted_flag:
        inserts = inserts.withColumn(columns.deleted_flag, F.lit(False))

    ordered = target.columns
    state = (
        history.select(*ordered)
        .unionByName(untouched.select(*ordered))
        .unionByName(closed.select(*ordered))
        .unionByName(inserts.select(*ordered))
    )
    if closed_by_delete is not None:
        state = state.unionByName(closed_by_delete.select(*ordered))
    return state


def _effective_type(incoming: Any, columns: Scd2Columns) -> Any:
    """`effective_to` carries the same type as `effective_from`."""
    return incoming.schema[columns.effective_from].dataType


# --- writer -----------------------------------------------------------------


def check_supported(target: TargetSpec, index: int = 0, strategy: str = MERGE) -> None:
    errors = []
    path = pointer("pipeline", "targets", index)
    if target.load.mode is not LoadMode.SCD2:
        errors.append(ValidationError(
            ErrorCode.UNSUPPORTED_TARGET_COMBINATION,
            path + pointer("load", "mode"),
            "The SCD2 writer does not handle load mode {!r}.".format(str(target.load.mode)),
            {"mode": str(target.load.mode)},
        ))
    if strategy == MERGE and target.format is not TargetFormat.ICEBERG:
        # `MERGE INTO` needs a format with row-level writes; Delta's is not
        # proven here, and a plain table rejects the statement outright. The
        # rewrite strategy has no such requirement (ADR 0004).
        errors.append(ValidationError(
            ErrorCode.UNSUPPORTED_TARGET_COMBINATION,
            path + pointer("format"),
            "SCD2 by merge requires an Iceberg target; {!r} needs --merge-strategy rewrite.".format(
                str(target.format)
            ),
            {"format": str(target.format), "strategy": strategy},
        ))
    if errors:
        raise SemanticValidationError(errors)


class Scd2TargetWriter:
    """Applies an SCD2 batch, by merge or by rewrite (ADR 0004).

    Preconditions are checked against the input and the target *before* either
    strategy runs, so a batch that cannot be applied correctly leaves the table
    exactly as it was.

    `merge` issues one `MERGE INTO`: it rewrites only the affected files and
    commits atomically, and needs a format with row-level writes. `rewrite`
    computes the table's new state and replaces the table, which works on any
    format Spark can write and costs a full rewrite. The choice is the caller's
    and is never inferred — falling back would turn an atomic write into a
    non-atomic one with nobody deciding to.
    """

    def __init__(
        self,
        spark: Any,
        sample_limit: int = SAMPLE_LIMIT,
        strategy: str = MERGE,
        staging_root: Optional[str] = None,
    ) -> None:
        self._spark = spark
        self._sample_limit = sample_limit
        self._strategy = require_strategy(strategy)
        self._staging_root = staging_root

    def write(self, dataframe: Any, target: TargetSpec, index: int = 0) -> WriteResult:
        check_supported(target, index, strategy=self._strategy)
        columns = resolve_columns(target.load)
        table = qualified_name(target, index)

        self._verify_schema(dataframe, columns, table, index)
        self._verify_input(dataframe, columns, index)
        self._verify_target(table, columns, index)

        capture_snapshot = target.format is TargetFormat.ICEBERG and (
            supports_snapshot_metadata(self._spark, table)
        )

        if self._strategy == REWRITE:
            applied = self._rewrite(dataframe, columns, table, target, index)
        else:
            def statement() -> str:
                # Staged per attempt: a retry resolves the table again and
                # decides against the snapshot that beat it, whatever the
                # catalog cached when the first attempt's view was made.
                staged = self._stage(dataframe, columns, table)
                return merge_statement(
                    table, staged, columns, self._insert_columns(dataframe, columns)
                )

            applied = self._commit(statement, target, index)

        details = {"table": table, "mode": "scd2", "strategy": self._strategy, **applied}
        if capture_snapshot:
            details.update(committed_snapshot_evidence(self._spark, table))
        return WriteResult(
            # Present when the strategy already knew the number; a merge does
            # not, and inventing one would cost the extra pass §12 avoids.
            rows_written=applied.pop("rowsWritten", None),
            details=details,
        )

    def _rewrite(
        self, dataframe: Any, columns: Scd2Columns, table: str, target: TargetSpec, index: int
    ) -> Dict[str, Any]:
        from etl_engine.targets.replace import replace_table

        try:
            existing = self._spark.table(table)
        except Exception as failure:  # noqa: BLE001 - re-raised as a typed error
            raise RuntimeExecutionError([
                ValidationError(
                    ErrorCode.TARGET_WRITE_FAILED,
                    pointer("pipeline", "targets", index, "table"),
                    "Target {} could not be read for a rewrite: {}".format(
                        table, str(failure).splitlines()[0][:300]
                    ),
                    {"table": target.table, "strategy": REWRITE},
                )
            ]) from failure

        state = rewrite_frame(existing, dataframe, columns)
        replacement = replace_table(
            self._spark, table, state, self._staging_root, run_token=str(index)
        )
        return {"attempts": 1, **replacement.to_dict()}

    # -- checks ---------------------------------------------------------------

    def _verify_schema(self, dataframe: Any, columns: Scd2Columns, table: str, index: int) -> None:
        available = set(dataframe.columns)
        missing = [
            name
            for name in (*columns.keys, *columns.tracked, columns.effective_from, columns.operation)
            if name and name not in available
        ]
        if missing:
            raise ResolutionError([
                ValidationError(
                    ErrorCode.TARGET_KEY_NOT_FOUND,
                    pointer("pipeline", "targets", index, "load"),
                    "Column(s) {} are required by the SCD2 load but not produced.".format(
                        ", ".join(sorted(missing))
                    ),
                    {"columns": sorted(missing)},
                )
            ])

        target_columns = self._target_columns(table)
        if target_columns is None:
            return
        absent = [name for name in columns.metadata if name not in target_columns]
        if absent:
            raise ResolutionError([
                ValidationError(
                    ErrorCode.SOURCE_SCHEMA_MISMATCH,
                    pointer("pipeline", "targets", index, "load"),
                    "Target {} lacks SCD2 metadata column(s) {}.".format(
                        table, ", ".join(sorted(absent))
                    ),
                    {"columns": sorted(absent), "table": table},
                )
            ])
        # Schema evolution is disabled in v1 (§9): a column the target does not
        # know about would silently vanish from the history it is meant to keep.
        unknown = [
            name
            for name in dataframe.columns
            if name not in target_columns
        ]
        if unknown:
            raise ResolutionError([
                ValidationError(
                    ErrorCode.SOURCE_SCHEMA_MISMATCH,
                    pointer("pipeline", "targets", index),
                    "Column(s) {} are not in target {}; schema evolution is disabled in v1.".format(
                        ", ".join(sorted(unknown)), table
                    ),
                    {"columns": sorted(unknown), "table": table},
                )
            ])

    def _verify_input(self, dataframe: Any, columns: Scd2Columns, index: int) -> None:
        problems = self._input_problems_via_spark(dataframe, columns, index)
        if problems:
            raise ResolutionError(problems)

    def _input_problems_via_spark(
        self, dataframe: Any, columns: Scd2Columns, index: int
    ) -> List[ValidationError]:
        """Same rules as `input_problems`, evaluated without collecting the batch."""
        from pyspark.sql import functions as F  # noqa: N812

        path = pointer("pipeline", "targets", index, "load")
        problems: List[ValidationError] = []

        null_key = None
        for name in columns.keys:
            condition = F.col(name).isNull()
            null_key = condition if null_key is None else (null_key | condition)
        checks = dataframe.agg(
            F.sum(F.when(null_key, 1).otherwise(0)).alias("null_keys"),
            F.sum(F.when(F.col(columns.effective_from).isNull(), 1).otherwise(0)).alias("null_from"),
        ).collect()[0]

        if checks["null_keys"]:
            problems.append(ValidationError(
                ErrorCode.TARGET_KEY_NOT_FOUND,
                path + pointer("keys"),
                "{} incoming row(s) have a null business key.".format(checks["null_keys"]),
                {"rows": int(checks["null_keys"])},
            ))
        if checks["null_from"]:
            problems.append(ValidationError(
                ErrorCode.TARGET_KEY_NOT_FOUND,
                path + pointer("effectiveFrom"),
                "{} incoming row(s) have a null {!r}.".format(
                    checks["null_from"], columns.effective_from
                ),
                {"rows": int(checks["null_from"]), "column": columns.effective_from},
            ))

        repeated = (
            dataframe.groupBy(*columns.keys)
            .count()
            .filter(F.col("count") > 1)
            .limit(self._sample_limit)
            .collect()
        )
        if repeated:
            sample = [[row[name] for name in columns.keys] for row in repeated]
            problems.append(ValidationError(
                ErrorCode.TARGET_KEY_NOT_FOUND,
                path + pointer("keys"),
                "SCD2 input must hold at most one row per key; e.g. {}.".format(sample),
                {"sample": sample},
            ))
        return problems

    def _verify_target(self, table: str, columns: Scd2Columns, index: int) -> None:
        from pyspark.sql import functions as F  # noqa: N812

        try:
            current = self._spark.table(table).filter(F.col(columns.current_flag) == True)  # noqa: E712
        except Exception:  # noqa: BLE001 - a missing table is reported by the merge
            return
        repeated = (
            current.groupBy(*columns.keys).count().filter(F.col("count") > 1).limit(self._sample_limit).collect()
        )
        if repeated:
            sample = [[row[name] for name in columns.keys] for row in repeated]
            raise ResolutionError([
                ValidationError(
                    ErrorCode.TARGET_KEY_NOT_FOUND,
                    pointer("pipeline", "targets", index, "load", "keys"),
                    "Target {} holds more than one current row for e.g. {}.".format(table, sample),
                    {"table": table, "sample": sample},
                )
            ])

    # -- staging and commit ---------------------------------------------------

    def _insert_columns(self, dataframe: Any, columns: Scd2Columns) -> List[str]:
        return [name for name in dataframe.columns] + list(columns.metadata)

    def _stage(self, dataframe: Any, columns: Scd2Columns, table: str) -> str:
        """Register the staged rows as a temporary view for the merge.

        Changed rows appear twice: once to close the current version and once
        to insert the new one. New rows appear only as inserts, and unchanged
        rows do not enter the merge.
        """
        from pyspark.sql import functions as F  # noqa: N812

        keys = list(columns.keys)
        current = self._spark.table(table).filter(F.col(columns.current_flag) == True)  # noqa: E712
        original = dataframe
        deleting = None
        if columns.operation:
            is_delete = F.coalesce(F.col(columns.operation).isin(list(columns.delete_codes)), F.lit(False))
            deleting = dataframe.filter(is_delete)
            dataframe = dataframe.filter(~is_delete)
        matched = current.alias("t").join(dataframe.alias("s"), keys, "inner")
        differs = None
        for name in columns.tracked:
            condition = ~F.col("t.{}".format(name)).eqNullSafe(F.col("s.{}".format(name)))
            differs = condition if differs is None else (differs | condition)
        changed = matched.filter(differs).select(
            *[F.col("s.{}".format(name)).alias(name) for name in dataframe.columns]
        )
        unseen = dataframe.join(current.select(*keys), keys, "left_anti")
        inserting = changed.unionByName(unseen)

        close_rows = changed.select(
            *changed.columns,
            F.lit(None).cast(dataframe.schema[columns.effective_from].dataType).alias(columns.effective_to),
            F.lit(False).alias(columns.current_flag),
            F.concat_ws("\x1f", *[F.col(key).cast("string") for key in columns.keys]).alias(MERGE_KEY),
            F.lit("close").alias(ACTION_COLUMN),
        )
        insert_rows = inserting.select(
            *inserting.columns,
            F.lit(None).cast(dataframe.schema[columns.effective_from].dataType).alias(columns.effective_to),
            F.lit(True).alias(columns.current_flag),
            F.lit(None).cast("string").alias(MERGE_KEY),
            F.lit("insert").alias(ACTION_COLUMN),
        )

        if columns.deleted_flag:
            close_rows = close_rows.withColumn(columns.deleted_flag, F.lit(False))
            insert_rows = insert_rows.withColumn(columns.deleted_flag, F.lit(False))
        staged = close_rows.unionByName(insert_rows)
        if deleting is not None:
            # A delete is staged only for a key that has an open version: a
            # replayed delete, or one for a key never seen, changes nothing.
            delete_rows = deleting.join(current.select(*keys), keys, "left_semi").select(
                *dataframe.columns,
                F.lit(None).cast(dataframe.schema[columns.effective_from].dataType).alias(columns.effective_to),
                F.lit(False).alias(columns.current_flag),
                F.concat_ws("\x1f", *[F.col(key).cast("string") for key in columns.keys]).alias(MERGE_KEY),
                F.lit("delete").alias(ACTION_COLUMN),
            )
            if columns.deleted_flag:
                delete_rows = delete_rows.withColumn(columns.deleted_flag, F.lit(False))
            staged = staged.unionByName(delete_rows)
        view = "scd2_staged_{}".format(abs(hash(tuple(original.columns))) % 10_000_000)
        staged.createOrReplaceTempView(view)
        return view

    def _commit(self, statement: Union[str, Callable[[], str]], target: TargetSpec, index: int) -> Dict[str, Any]:
        """Run the merge, retrying only a recognised commit conflict.

        Each retry rebuilds against a fresh snapshot by re-running the same
        statement: Iceberg's optimistic concurrency re-reads the table, so the
        second attempt sees the writer that beat it.
        """
        attempts = 0
        while True:
            try:
                self._spark.sql(statement() if callable(statement) else statement)
                return {"attempts": attempts + 1}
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
                        "SCD2 merge into {!r} failed after {} attempt(s): {}".format(
                            target.table, attempts, str(failure).splitlines()[0][:400]
                        ),
                        {"table": target.table, "attempts": attempts},
                    )
                ]) from failure

    def _target_columns(self, table: str) -> Optional[set]:
        try:
            return set(self._spark.table(table).columns)
        except Exception:  # noqa: BLE001 - absent table; the merge reports it
            return None
