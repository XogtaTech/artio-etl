# Roadmap

## v1.0 — current

The engine computes real pipelines end to end: eight join types, 312 scalar
functions (254 of them conformance-tested against Spark 4.2; the README's Status
section says what each count measures) plus 16 window functions, nested types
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
  Postgres, MySQL, Oracle, MongoDB, SQL Server (2022) and Kafka (the
  change-feed suites, see the verification matrix in docs/CDC.md), SQL
  Server batch reads (the platform demo's 18 SQL Server pipelines, a42bce0),
  and ClickHouse and Trino batch reads (2026-12-07, below). All of these
  except the SQL Server batch reads now run nightly in
  `.github/workflows/live.yml`. Not yet run
  against a real endpoint: Snowflake and Databricks (no account or
  workspace).
- ClickHouse and Trino batch reads, run live on an Apple M4 Pro (12 cores,
  Go 1.26, the servers in Colima's arm64 VM, 4 CPUs, 16 GiB):
  ClickHouse 26.11.12.3 (clickhouse/clickhouse-server) and Trino 484
  (trinodb/trino, tpch and memory catalogs, file password authenticator
  over https). The suites are `internal/runner/batch_clickhouse_live_test.go`
  and `batch_trino_live_test.go`, each a document run as `artio-etl run` runs
  it into an Iceberg table, compared cell by cell with the server's own
  rendering. Verified: every scalar type in the contract (ClickHouse: Int8
  to Int64, UInt8 to UInt64, Int128 as text, Decimal(10,2), (18,4) and
  (38,10) as text, Float32/64, String, FixedString, LowCardinality, Enum8,
  Date, Date32, DateTime and DateTime64 in named zones, Bool, UUID,
  Nullable; Trino: tinyint to bigint, decimal, real, double, varchar, char,
  date, timestamp(0) to (9) with and without a zone, boolean, uuid, time,
  json); the filters and the limit as the servers' query logs recorded them
  (system.query_log; system.runtime.queries); the jdbc:, userinfo and
  properties URL forms; a Trino password over https; and the errors for a
  refused credential, a missing table and a missing column, with the Trino
  suite run under TZ=Asia/Kolkata, America/New_York and UTC. Throughput into
  a local Iceberg table, one connection: ClickHouse 5,000,000 rows of six
  columns (Int64, String, Decimal(18,2), Float64, DateTime64, Date) in 2.3 s,
  2.2M rows/s, peak RSS 763 MiB; Trino tpch.sf1.orders, 1,500,000 rows in
  4.7 s, 320k rows/s, peak RSS 886 MiB, and tpch.sf1.lineitem, 6,001,215 rows
  in 21.7 s, 277k rows/s, peak RSS 1,132 MiB (Trino's JSON protocol and the
  tpch generator are in that figure), each checked by count, key sum, CRC32
  of a text column and date sum against the server.
  The first run found the Trino reader had never worked (the user rode in a
  `?user=` parameter the driver ignores, so every statement was refused
  with 401; the password was dropped; the catalog and schema in the path
  were ignored) and that ClickHouse integers narrower or wider than int64
  landed as 0, LowCardinality(Nullable) as a pointer's address, and arrays
  and maps as Go's rendering of them; Trino zone-less dates and timestamps
  depended on the process's time zone. All fixed in the same change.
- A Spark INT column hashes as 4 bytes where this engine's integers are
  always 64-bit; documents written against INT keys must be read as BIGINT.
  Documented divergence, revisited only if INT-key hashing becomes a real
  compatibility complaint.
