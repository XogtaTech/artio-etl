# Roadmap

## v1.0 — current

The engine computes real pipelines end to end: eight join types, 312 scalar
functions (254 of them verified against Spark 4.2) plus 16 window functions, nested types
(list/struct/map) through storage, reads, writes and declarations, container-
capable filters via GoSQLX-parsed expressions, block-level quality gates,
guards, memory budgets with honest spilling, staged overwrites, native
connections to eight database dialects, a generated-catalog designer UI, and
a differential conformance harness against real Spark.

## v1.1 — extensibility: generic UDF support instead of lambda syntax

**Decision:** no lambda syntax in the contract. Higher-order functions in
Spark SQL (`transform`, `filter`, `exists`) are answered by a generic UDF
mechanism that any third-party logic can plug into, in three phases:

- **A. Expression UDFs.** Named scalar functions declared as expressions over
  parameters, in a registry file alongside connections:

      { "udfs": [{
          "name": "categorize_amount",
          "params": ["amount_cents"],
          "expression": "amount_cents >= 500 ? 'high' : 'low'"
      }]}

  Parsed by GoSQLX, evaluated by composing the existing function registry per
  row. Sandboxed by construction (closed grammar, no I/O), deterministic, and
  callable everywhere a registered function is — transforms, filters, nested
  inside other expressions. Reuses everything: the parser already parses
  arbitrary expressions; the registry already evaluates them.

- **B. Named-function array HOFs.** The container family grows forms that
  take a *function name* rather than lambda syntax:

      array_transform(items, 'upper')
      array_filter(entries, 'udf_is_recent', 30)

  No new contract grammar; works with all built-ins plus every phase-A UDF;
  covers most of what Spark lambdas are used for.

- **C. External code (WASM or subprocess).** Genuinely custom third-party
  logic in other languages. Deferred until a concrete customer requirement
  exists — the isolation and marshalling engineering is real, and nothing in
  the current workload shape demands it.

**Why not lambda syntax:** it would fork the document contract from the
PySpark engine, which cannot honour it — breaking cross-engine portability,
the project's core promise, for expressiveness the UDF path delivers anyway.
Spark-routed documents using real lambdas remain a typed refusal naming the
feature.

## v1.2 — governed writes: the blocker moved

SCD2 and CDC are still absent, but **not for the reason `docs/FEASIBILITY.md`
and the README give**. `iceberg-go` is already a direct dependency and ships
row deltas, equality deletes, data-file replacement and `SnapshotAsOf`, so
MERGE semantics are no longer what is missing. Nor are the SCD2 semantics open:
the contract's `loadScd2` already fixes `effectiveFrom` as an input column and
`effectiveTo`/`currentFlag` as stored interval metadata.

What is actually missing is catalog access and a merge strategy. See
[ADR 0001](adr/0001-iceberg-writes-without-spark.md).

- **Done.** Catalog kinds `rest` and `glue` beside `hadoop`, with per-catalog
  `properties` carrying auth and cloud FileIO config — so `s3://`, `gs://` and
  `abfss://` warehouses are reachable, which a hadoop catalog cannot be. A
  catalog declares `access`, defaulting to read-only.
- **Done.** Both merge encodings, selected by the target's Iceberg format
  version and reported in the result — v2 and later take merge-on-read, v1
  takes copy-on-write, and an explicit merge-on-read on v1 is refused rather
  than silently downgraded. See
  [ADR 0002](adr/0002-merge-encoding-follows-the-target.md).
- **Done.** Retention is declared per merge and has no default: a `historized`
  merge supersedes only the row a key has open, so closed versions can never be
  matched. The first cut matched every version of a key and destroyed history —
  see ADR 0002's addendum.
- **Done.** Close-and-insert: the open version is read and re-emitted carrying
  its end date before the new version lands, so nothing is discarded and
  compaction has nothing unique left to reclaim. Both encodings, verified
  against real v1 and v2 tables.
- **Done.** Soft deletes, and they are the only kind: a mandatory `deletedFlag`
  means a deletion closes and marks the open version instead of removing it.
  The contract's `deleteMode: "soft"` had no reference implementation — upstream
  parses it and never reads it — so the semantics are defined in ADR 0002.
- **Done.** Deletion by absence: a merge declares whether its batch is a `delta`
  or a full `snapshot`, and a key missing from a snapshot is closed and marked
  deleted. With change detection over tracked columns, so a daily snapshot does
  not reopen every key every run.
- **Proposed.** The contract change that unblocks documents: `loadScd2` gains a
  required `deletedFlag` and a required `deletes` object declaring how a
  deletion arrives — an explicit operation code, absence from a full snapshot,
  or none at all. A batch does not reveal which, and guessing "snapshot" for a
  delta closes every key the batch omits. See
  [ADR 0003](adr/0003-scd2-declares-how-deletes-arrive.md) and
  [the patch](proposals/loadScd2.proposed.json). Needs the contract owner's
  agreement: the schema lives in the PySpark engine's repo.
- **Next, once that lands.** Runner and load-spec wiring, where the read-only
  catalog refusal from ADR 0001 becomes enforceable.
- **Open.** Late-arriving rows, whose `effectiveFrom` precedes the current open
  interval, split history rather than close it. Refused until designed.

## Final-phase items (scheduled, not started)

- Live verification of the remaining connection dialects. Run live so far:
  Postgres, MySQL, Oracle, MongoDB and Kafka (the change-feed suites, see the
  verification matrix in docs/CDC.md), and SQL Server batch reads (the
  platform demo's 18 SQL Server pipelines, a42bce0). Not yet run against a
  real endpoint: ClickHouse and Trino batch reads, SQL Server change data
  capture, Snowflake and Databricks (no account or workspace).
- A Spark INT column hashes as 4 bytes where this engine's integers are
  always 64-bit; documents written against INT keys must be read as BIGINT.
  Documented divergence, revisited only if INT-key hashing becomes a real
  compatibility complaint.
