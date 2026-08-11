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
- **Transforms**: string, math, datetime, hash and conditional groups, with null
  propagation (`upper` of a null stays null) and tagged literal/column
  arguments.
- **Sources**: JDBC against Postgres and MySQL, with the projection pushed into
  the database.
- **Targets**: landed CSV/JSONL files plus a run manifest.
- **CLI**: `validate`, `plan`, `lineage`, `run` — the same verbs as the PySpark
  engine.

## What is deliberately not here

- **Governed-table commits.** `pushparq` already commits landed Parquet into
  Iceberg and Delta without a JVM, including copy-on-write upsert. This engine
  lands files and a manifest; committing them is that tool's job.
- **SCD2 and CDC.** They need MERGE semantics and a watermark. The design is
  sketched in `docs/FEASIBILITY.md`; nothing is half-implemented here.
- **Quality gates and dead-letter.**
- **Spill to disk.** Every frame is resident. Data larger than memory is the
  boundary of this design, not a tuning problem.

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
| `internal/runner` | eager execution of blocks, joins and targets |
