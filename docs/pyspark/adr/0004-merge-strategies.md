# 0004 — SCD2 and CDC support two merge strategies

- **Status**: Accepted
- **Date**: 2026-07-31
- **Affects**: `docs/IMPLEMENTATION_BLUEPRINT.md` §9 and §10,
  `engine/src/etl_engine/targets/scd2.py`, `.../cdc.py`, `.../replace.py`

## Context

Rows 30 and 31 applied SCD2 and CDC with a single `MERGE INTO` statement, on the
reasoning that one statement is one commit and therefore atomic. That reasoning
holds, but it silently assumed the target supports row-level operations. Spark's
own tables do not:

```text
[UNSUPPORTED_FEATURE.TABLE_OPERATION] Table `spark_catalog`.`gold`.`dim`
does not support MERGE INTO TABLE.
```

`MERGE INTO` needs a v2 table implementing row-level writes — Iceberg, Delta, or
another format that opts in. On everything else the writer could not run at all,
which had two consequences worth taking seriously:

1. **A whole class of deployment was excluded.** A team landing dimensions in
   parquet or ORC through the Hive metastore could not use SCD2 or CDC, despite
   the read-modify-write pattern being ordinary, well understood, and older than
   `MERGE` support in Spark.
2. **The behaviour was unverifiable here.** No Iceberg release targets Spark 4.2,
   so every test that would prove a close-and-insert actually lands, or that a
   delete removes a row, was skipped. The scenario matrices tested the decisions
   and not the outcome.

The read-modify-write alternative — compute the table's new state in Spark and
replace the table — was measured on stock Spark 4.2 and produces the correct
SCD2 result. It has one wrinkle: Spark refuses to overwrite a table it is still
reading (`UNSUPPORTED_OVERWRITE.TABLE`), so the new state has to be materialised
to a staging location first.

## Decision

Both strategies ship, chosen explicitly per run.

**`merge`** (default) — one `MERGE INTO`. Rewrites only the files holding
affected rows, commits as one snapshot, and conflicts at row level so Iceberg's
optimistic concurrency can retry. Requires a format supporting row-level
operations.

**`rewrite`** — read the target, compute the new state, materialise it to
staging, replace the table. Works on any format Spark can write.

The choice is a flag (`--merge-strategy`), never inferred. Detecting the
target's capability and falling back would turn an atomic write into a
non-atomic one without anyone deciding to, which is the failure mode this
codebase refuses elsewhere (closed dispatch in sources and targets, no silent
degradation of SCD2 to append).

The cost difference is not a detail: `merge` scales with the batch, `rewrite`
scales with the **table**. A nightly 10k-row delta into a 500M-row dimension is
a few files rewritten under `merge` and a full rewrite under `rewrite`.

`rewrite` reports its atomicity in the write result rather than claiming it:
replacing an Iceberg or Delta table is a single commit and atomic; replacing a
plain Hive table truncates and writes, leaving a window in which a reader sees
a partial table. That window is a property of the format, and an operator
choosing `rewrite` on a non-transactional target should know it exists.

## Alternatives considered

- **`merge` only** (the shipped position). Correct and cheap where it works, and
  unusable everywhere else — including every environment available to test in
  today.
- **`rewrite` only.** Portable, verifiable, and quietly ruinous at scale: a
  dimension's cost per run becomes its size rather than its change rate.
- **Detect and fall back.** Convenient, and it hides exactly the fact an
  operator most needs: whether their write is atomic.
- **`INSERT OVERWRITE` of affected partitions.** Cheaper than a full rewrite
  where the dimension is partitioned by something the batch aligns with, which
  is not true in general and not knowable from the pipeline document. A future
  strategy, not a replacement for either of these.

## Consequences

- SCD2 and CDC run on plain Spark tables, so their behaviour is now covered by
  tests that assert rows — close-and-insert, unchanged batches, insert/update/
  delete, and replay idempotence — rather than only by tests that assert
  decisions.
- Two apply paths share one planner. The decision functions (`classify`, `plan`,
  `latest_per_key`, watermark arithmetic) are strategy-independent, so a rule
  cannot hold under one strategy and not the other.
- `rewrite` needs a staging location. It defaults to a run-scoped directory
  under the warehouse and is configurable, because a cluster's writable path is
  a deployment fact.
- CDC now writes payload columns only: the operation and sequence columns drive
  the decision and are not part of the target's schema, which was implied by
  §10's "update non-metadata columns" and is explicit under both strategies.
