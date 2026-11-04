# engine · targets/

Writes dataframes to target tables (Iceberg or Delta) through a named catalog (Polaris / Unity Catalog). `targets` is an array — multi-target makes no difference: the engine loops the writers, and auto-caching covers any dataframe feeding several targets. Load modes:

- **append / overwrite** — direct writes.
- **scd2** — merge on `keys`; where any `trackedColumns` changed, close the current row (effective-to + current flag) and insert the new version; unchanged rows untouched. `effectiveFrom` drives version timestamps.
- **cdc** — change-capture apply. **Iceberg-first** (copy-on-write merge is fully supported); Delta stays append-basic per the design decision.

Catalog wiring (Polaris REST / Unity Catalog) is configured at the engine level, referenced by catalog name from the JSON.

## `append.py`

Writes go through `df.writeTo(...)` (`DataFrameWriterV2`), so a commit is the
table format's transaction rather than a file rename. The identifier is built
from `catalog` + `table`, each part validated and backtick-quoted; a part that
cannot be quoted is refused instead of escaped.

Two deliberate refusals:

- **SCD2 and CDC are not handled here.** Degrading them to an append would look
  like a successful run and lose history.
- **Tables are not created implicitly** (`create_missing=False`). Targets name a
  governed catalog where DDL lives outside the pipeline, so a typo in `table`
  must fail rather than produce a new table. Dry runs and local development pass
  `create_missing=True`.

## `scd2.py`

Close-and-insert is **one** `MERGE`. A merge cannot insert a row for a key it
has just matched, so the staged source carries each changed key twice: once with
the real key (closing the current row) and once with a null merge key (inserting
the new version). That is what makes the pair a single atomic commit rather than
two statements with a window between them in which the key has zero — or two —
current rows.

Preconditions run against the input *and* the target before the merge: unique
non-null keys, non-null effective-from, one current row per key in the target,
metadata columns present, no late arrivals, no unknown columns (schema evolution
is off in v1). A batch that cannot be applied correctly leaves the table exactly
as it was.

Tracked-value comparison is null-safe — SQL's three-valued logic would treat an
unchanged `NULL` as a change and rewrite history every run. `change_hash` exists
to keep the merge predicate short and is never the decision, so a collision
cannot report "unchanged".

Only a recognised commit conflict is retried (twice). An unknown write failure
is never retried: repeating an operation whose effect is unknown is how a
dimension acquires duplicate versions.

## `cdc.py`

Idempotence is the point. The target commit and the watermark update are not
atomic, so a crash between them is normal and the next run replays events it may
already have applied. Three rules make that safe:

- **Dedup by greatest sequence per key**, so a batch's effect is per key, not per
  event. Two conflicting events at the same greatest sequence are refused —
  picking one would make the result depend on partition order.
- **The watermark filters at-or-below**, and is written *after* the commit. A
  watermark ahead of the table would skip events that never landed; one behind
  it only causes a replay the merge absorbs.
- **Insert-over-existing and update-of-missing fail**; delete-of-missing is a
  counted no-op. That asymmetry is deliberate: replaying a delete must stay
  harmless, while a duplicate insert means the stream and the table disagree
  about history.

Delta accepts inserts only in v1, and SCD2 requires Iceberg — both refused with a
typed error rather than applied through a path nothing has proven.

## Two merge strategies (ADR 0004)

`MERGE INTO` needs a format with row-level writes. A plain Spark table rejects
it outright:

```text
[UNSUPPORTED_FEATURE.TABLE_OPERATION] Table `spark_catalog`.`gold`.`dim`
does not support MERGE INTO TABLE.
```

So SCD2 and CDC each ship two ways of applying the same decisions, chosen with
`--merge-strategy`:

| | `merge` (default) | `rewrite` |
|---|---|---|
| Statement | one `MERGE INTO` | compute new state, replace table |
| Cost scales with | the batch | the **table** |
| Atomic | yes, one commit | on Iceberg/Delta yes; on a plain table it truncates and writes |
| Requires | row-level writes (Iceberg) | anything Spark can write |
| Concurrency | row-level conflict, retryable | last writer replaces |

The choice is never inferred. Detecting the target's capability and falling back
would turn an atomic write into a non-atomic one with nobody deciding to — and
`rewrite` reports which kind of replacement it performed rather than claiming
atomicity it may not have.

A rewrite materialises to a staging location first, because Spark refuses to
overwrite a table it is still reading (`UNSUPPORTED_OVERWRITE.TABLE`).

## Testing boundary

The decisions — classification, preconditions, dedup, watermark arithmetic, the
merge SQL, conflict retry — are pure functions covered exhaustively against
blueprint §16's matrices.

The *outcomes* are covered too, through the rewrite strategy against real tables
(`test_targets_rewrite.py`): a changed key closed and re-versioned, an unchanged
batch leaving history alone, CDC insert/update/delete, replay idempotence. Those
rules are strategy-independent, so what they prove holds for `merge` as well.

The `merge` **commit** is proven by `test_targets_registry.py` against the pinned
source build of apache/iceberg main at ea73769 for Spark 4.2. Set
`ETL_ENGINE_ICEBERG_JAR` to that shaded runtime, or set
`ETL_ENGINE_ICEBERG_PACKAGE` once a matching release exists. The tests skip when
neither is configured; no released Iceberg artifact targets Spark 4.2 today.
