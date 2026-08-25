# etl-engine-go

A second execution engine for the xogtatech pipeline contract, in pure Go, with
no JVM.

It is **not** a replacement for the PySpark engine and does not modify it. Both
read the same pipeline document; they differ only in how they execute it. The
PySpark engine remains the reference implementation and the one that owns the
hard cases — SCD2, CDC, quality gates, governed-table writes at scale.

## Why a second engine

The PySpark engine pays a fixed cost before it reads a single row: a JVM, a
Spark session, and — on a cluster — container allocation. Measured on this
machine, locally, with no cluster involved:

| | cost before any row is read |
|---|---|
| `validate` (no Spark) | 0.12 s |
| PySpark session + first action | **3.88 s** |
| Go engine, whole run against live Postgres | **0.021 s** |

For the batch sizes much of this platform actually moves, that fixed cost is the
run. This engine exists to find out how much of the contract can be executed
without paying it.

## What works today

Verified against the live e2e fixtures (`~/Desktop/xogtatech-e2e`), reading the
same pipeline documents the PySpark engine runs:

- **All eight join types**, reproducing the answer key in the manual testing
  guide §3 — inner 3, left 5, right 5, full 7, semi 3, anti 2, cross 25,
  passthrough 3.
- **SQL null semantics**: a null key never matches, which is why an inner join
  drops the null-customer order and an anti join keeps it. Outer joins pad with
  typed nulls.
- **Transforms**: **~250 functions** (246 scalar + window functions), each
  verified against Spark by a differential harness rather than against a
  reading of the docs — string, math, datetime, hash (bit-exact keyed
  hashing), bitwise, conditional, JSON extraction and Avro codecs, with null
  propagation, tagged literal/column arguments, and function calls usable
  inside filter expressions. See `docs/PARITY.md`.
- **Sources**: native connections to Postgres, MySQL, ClickHouse, Trino/Presto,
  SQL Server / Azure Synapse / Fabric, Snowflake and Databricks — each dialect's
  own URL scheme (`clickhouse://`, `snowflake://`, …), with a leading `jdbc:`
  stripped for documents written against the other engine. The projection is
  pushed into the database; partitioned reads split one table across
  connections on Postgres.
- **Targets**: landed CSV/JSONL files plus a run manifest.
- **Aggregation**: `groupBy`/`aggregates`/`having` (ADR 0008) with 25
  aggregate functions including median, mode, first/last, bit and boolean
  families, skewness/kurtosis and approx_count_distinct — swept against
  Spark 4.2 (`docs/PARITY.md` §8).
- **Window functions**: `row_number`, `rank`, `dense_rank`, `percent_rank`,
  `cume_dist`, `ntile`, `lag`, `lead`, `nth_value` over declared
  partition/order clauses.
- **Nested types**: lists, structs and maps stored child-column style,
  read from Iceberg/Parquet container columns, landed back as native
  Parquet containers (JSON text in CSV, native structures in JSONL), and
  declarable in documents as `array<string>`, `map<string,bigint>`,
  `struct<...>`.
- **`when` guards** on blocks, joins and targets; a skipped target leaves no
  lineage edge.
- **Quality gates**: six column rule kinds, row predicates, tolerance, and a
  dead-letter that appends.
- **Iceberg sources**, read through the catalog rather than by path.
- **Parquet output**, verified readable by Spark with nulls intact.
- **Nested types end to end**: lists, structs and maps stored child-column
  style, read from Iceberg/Parquet container columns, navigated by ~20
  container functions and by filter expressions, declared in documents as
  `array<string>` / `map<string,bigint>` / `struct<...>`, landed back as
  native Parquet containers (JSON text in CSV, native structures in JSONL).
- **Test pipelines** (`testdata/pipelines/`): five documents with pinned
  expectations and a one-command runner against a seeded Postgres database.
- **UI**: a block-canvas pipeline designer (`ui/`) whose function catalog is
  generated from this engine's own registry.
- **CLI**: `validate`, `plan`, `lineage`, `run` — the same verbs as the PySpark
  engine.

Against the 25 real pipeline documents in the e2e suite: **25 validate, 23 run**.
The two that do not are `customer_scd2` and `orders_cdc`, both needing MERGE.

## What is deliberately not here

- **Governed-table commits.** `pushparq` already commits landed Parquet into
  Iceberg and Delta without a JVM, including copy-on-write upsert. This engine
  lands files and a manifest; committing them is that tool's job.
- **SCD2 and CDC.** They need MERGE semantics and a watermark. The design is
  sketched in `docs/FEASIBILITY.md`; nothing is half-implemented here.
- **Higher-order functions.** `transform`, `filter`, `exists` and their kin
  arrive in v1.1 as generic UDF support — named expression functions plus
  function-name-based array operations — rather than lambda syntax that
  would fork the document contract from the other engine.
  See `docs/ROADMAP.md`.
- **Direct MPP writes.** Reads go over native connections; writes land
  columnar files plus a manifest, and `pushparq` commits them into Iceberg,
  Delta and the warehouses that read from those. Writing *into* a warehouse
  would duplicate a connector that already exists.

## Connections

The connections file carries each dialect's own URL scheme — no JDBC shim
needed, though a leading `jdbc:` is stripped for documents written against the
other engine:

```json
{
  "connections": {
    "finance_pg":  {"url": "postgres://u:p@db.internal:5432/finance"},
    "mysql_ops":   {"url": "mysql://db.internal:3306/ops"},
    "ch_olap":     {"url": "clickhouse://ch.internal:9000/analytics",
                    "properties": {"user": "etl", "password": "..."}},
    "trino_lake":  {"url": "trino://q.internal:8080/iceberg/analytics"},
    "synapse":     {"url": "sqlserver://wh.internal?database=synapse",
                    "properties": {"user": "etl", "password": "..."}},
    "snowflake":   {"url": "snowflake://acct.snowflakecomputing.com/finance/public?warehouse=ETL",
                    "properties": {"user": "etl", "password": "..."}},
    "databricks":  {"url": "databricks://dbc-abc.cloud.databricks.com:443?httpPath=/sql/1.0/warehouses/abc",
                    "properties": {"token": "dapipat"}}
  }
}
```

Partitioned reads (splitting one table across connections) are Postgres-only;
every other dialect streams over a single connection, which is the default
anyway because splitting gives up the order rows arrive in.

## Usage

```bash
go build ./cmd/etlgo

W=~/Desktop/xogtatech-e2e/live/work
./etlgo validate --file $W/join_inner.pipeline.json
./etlgo plan     --file $W/join_inner.pipeline.json
./etlgo lineage  --file $W/join_inner.pipeline.json
./etlgo run      --file $W/join_inner.pipeline.json \
                 --connections-file $W/connections.json \
                 --warehouse ./warehouse --format jsonl
```

`run` prints a JSON result carrying per-node row counts, what was written, and a
typed error when it fails. Write it to a file with `--manifest-dir`.

Point `--warehouse` somewhere of your own. The Go engine never writes into the
shared lake that the e2e stack asserts against.

## Testing

```bash
go test ./...
```

The join tests encode the guide's answer key directly, against the fixture rows
by hand. `docs/CONFORMANCE.md` explains how to re-run the whole set against the
live databases.

## Layout

| package | what it holds |
|---|---|
| `internal/contract` | the pipeline document, parsed and validated with typed errors and JSON pointers |
| `internal/frame` | the materialised dataframe, and the null rules every operator obeys |
| `internal/joins` | the eight join types as hash joins |
| `internal/transforms` | the curated function registry |
| `internal/predicate` | the small closed grammar a passthrough filter is written in |
| `internal/sources` | JDBC reads, projection pushed down |
| `internal/targets` | landed files |
| `internal/aggregate` | grouping and the seven registered aggregates |
| `internal/guards` | `when` conditions, and why an unresolvable one errors |
| `internal/quality` | rules, tolerance, and the dead-letter's evidence columns |
| `internal/runner` | eager execution, and the capability check that refuses what it cannot honour |
