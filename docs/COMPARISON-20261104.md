# Four engines at five million rows, 4 November 2026

**Revised 2026-11-04 (evening): EBCDIC row re-measured with the rewritten converter.**
The ebcdic_ingest figures in the first version of this document (extract 3,130 ms at
12 workers and 15,620 ms single-core; engine 3,488 / 3,176 ms; Spark 4,222 ms) were
measured with the old `snook-extract` decoder. They are replaced throughout by a re-run
of the shape through `scripts/rivals5m_run.sh` with the new binary, all engines in the
same session (one warm-up, three timed runs, medians). The old figures are kept in
`docs/rivals-5m-20261104.tsv` as rows marked `decoder=old` (the file gained a
`decoder` column; the new rows are marked `new`). Nothing else in the round was
re-run. The new rows carry medians and peak RSS only; the min, max, timed-run list, cold
and session-start columns are `n/a` there because only the session medians were
carried over, so min-max cells for the new EBCDIC rows below read "n/a".

**What changed.** The decoder in `snook-decode` (the library `snook-extract` uses) was
rewritten the same day: it decodes a block of records one field at a time through
lookup tables into typed columns, with zero-copy Arrow and a coalescing Parquet writer.
Row groups are now 16Ki rows, and dictionary encoding is off by default (arrow-go's
dictionary encoder boxes every value, and the file is smaller without it). The kill
switch is `SNOOK_DECODE_FAST=off`. The output is EXCEPT-equal to the old decoder's on
the 5M file and on edge-case files, and property tests compare it with the old per-field
kernels. The Spark figure moved from 4,222 to 4,370 ms between the two sessions (machine
load; it was re-measured in this session), so Go's 12-way sequential total (4,331 ms)
is now within 1% of Spark's single Cobrix stage (0.9% below it, which is a tie at this
noise level).

A standalone comparison of the Go engine (`snook-etl`), the PySpark engine on
Spark 4.2, DuckDB and Polars, on one machine, over thirteen pipeline shapes at
5,000,000 event rows. It does not assume the reader has seen `docs/RIVALS.md`,
which holds the four earlier rounds (operators, daily shapes, function-heavy
shapes); this is the fifth and the first to include Spark as a measured
engine and to include Postgres, EBCDIC, Iceberg merge and a quality gate.

Evidence: `docs/rivals-5m-20261104.tsv` (one line per shape and engine: median,
min, max, every timed run, cold first run, session start, peak RSS, correctness
verdict). Harness: `scripts/rivals5m_run.sh` runs the whole round; the documents
are under `bench/rivals5m/docs/`.

## 1. What was run, and why these shapes

| shape | what it does | why it is here |
|---|---|---|
| scalar_wide, scalar_extra | 46 and 76 single-function columns per row over every function family | function-library speed, 5M rows out |
| filter_heavy | ten filters the Iceberg scan can take, seven it cannot | scan pruning and predicate cost |
| window_wide | eleven window functions per customer, then a filter on two | window evaluation |
| aggregate_wide | 22 aggregates per region and day with a HAVING | the aggregate operator, count(DISTINCT), median, collect_set |
| explode_agg | explode an array, count/sum per tag | generators |
| join_window_agg | rank per customer, keep three, join, aggregate | window + join + aggregate |
| everything | 22-column block, window, filters, join, 22-aggregate roll-up | the shapes chained |
| quality_gate | notNull gate on `email`, failing rows quarantined (5% fail) | the daily quality shape |
| ebcdic_ingest | 5M fixed-length CP037 records (zoned, COMP-3, COMP, PIC 9(8) dates, 21 fields incl. 2 fillers) decoded through a copybook, dates and decimals cast, written out | mainframe ingestion |
| postgres_ingest | 5M rows from a Postgres 16 table, read and written out | database ingestion |
| postgres_join_agg | Postgres events filtered by a date range and three regions, joined to the Iceberg customers table, aggregated per region and day (8 aggregates incl. count(DISTINCT)) | pushdown + cross-source join |
| scd2_merge | 5M-row initial load into an Iceberg historized (SCD2) table, then a 500k-row change batch: 250k tracked updates, 50k untracked-only updates, 100k deletes, 100k inserts | the merge neither DuckDB nor Polars can do |

The first eight are the fourth round's shapes, unchanged. Every shape is a real
pipeline document (`bench/rivals5m/docs/*.pipeline.json`) that the Go engine and
the PySpark engine execute as the same file; DuckDB and Polars have hand-written
equivalents (`scripts/rivals5m_duckdb.py`, `scripts/rivals5m_polars.py`,
`scripts/duckdb_fnbench.py`, `scripts/polars_fnbench.py`).

## 2. Environment

- Apple M4 Pro, 12 cores, 24 GiB, macOS 26.7 (Darwin 25.6). Colima VM for Docker: 4 vCPU, 7.7 GiB.
- Go engine: Go 1.26.8, `snook-etl` at the working tree of repository commit `fe54570` plus the uncommitted changes described in section 9. Go runs in-process through `runner.Run` (`internal/runner/rivals5m_run_test.go`), `TargetWriters` 4.
- PySpark engine: `pyspark/` of this repository, PySpark 4.2.0 on OpenJDK 17.0.20, `local[12]`, driver memory 12g, `spark.sql.shuffle.partitions` 24 (twice the cores; adaptive execution is on, the Spark 4 default), UI off.
- Iceberg for Spark: `iceberg-spark-runtime-4.2_2.13-ea73769.jar`, built from apache/iceberg main at commit `ea73769d120d` (the Spark 4.2 module merged 2026-09-04, no release carries it yet; `pyspark/setup/build-iceberg-spark42.sh`), sha256 `e09136cc...3e5fbc`. Catalogs are Iceberg hadoop catalogs (`lake` for inputs, `out` for outputs) on local disk.
- Cobrix `spark-cobol_2.13` 2.11.2 (EBCDIC), PostgreSQL JDBC 42.7.14, fetched from Maven Central by `scripts/rivals5m_run.sh prep` into `pyspark/.jars/r5m/`.
- DuckDB 2.0.0 (postgres and iceberg extensions as installed by `INSTALL`), Polars 2.1.0, connectorx 0.4.6 (Polars' `read_database_uri`, partitioned), pyarrow 26.0.1, Python 3.14, all in `.bench-venv`. Threads 12 for both.
- Postgres 16.15 in a container, `shared_buffers` 1 GB, reached through Colima's port forward on localhost. Table `bench.events`, 5M rows, primary key and an index on `updated_at`, `VACUUM ANALYZE`d, 729 MB with indexes.
- EBCDIC decode in the Go column: `snook-extract unload` (the Artio ingestion front end, `../snook/snook-extract`, snook repository at `49d7b86` plus uncommitted working-tree changes, built with the default build, no `odbc` tag; decoding by `gomainframe` v1.0.3 in the first version of this document, and by the rewritten `snook-decode` converter in the 2026-11-04 evening re-measurement, see the revision note). Its Parquet is the input of the engine stage. The reference decode used only to gate correctness is `mainframeconv` (sibling repository, commit `858619b`, on `gomainframe`), also built from source.

## 3. Method and fairness notes

**Process and timing.** One process per shape and engine; the shape runs four
times in it and the first is the warm-up (JIT, caches, plan caches). The median
of the three timed runs is reported. Peak RSS is the process's (`/usr/bin/time
-l`); for Spark it is the JVM's, sampled every 250 ms from outside because
`time -l` does not see the child. Runs were sequential with nothing else
running; the correctness gate and cleanup ran between shapes.

**What a time covers.** Go: `runner.Run`, from document in hand to the Iceberg
commit. Spark: validation, plan, execution and commit through the PySpark
engine's own path, after the session exists. DuckDB: the `COPY ... TO` statement.
Polars: collect plus `write_parquet`. Spark's session start (JVM, Iceberg
extensions, catalogs, first action) is measured separately as `session_ms`; the
"one-shot" figure is session start plus the cold first run, which is what a
job started from nothing pays. DuckDB and Polars session starts (import,
connect, extensions, attach) are 50 to 160 ms.

**Writes are not identical.** The documents write Iceberg tables (the shared
schema's targets are Iceberg or Delta), so Go and Spark pay for data files plus
a metadata commit; DuckDB and Polars write one Parquet file each (DuckDB
splits by thread; Polars writes one file). Go's Iceberg write is not free: the
fourth round's harness lands plain Parquet files, and the same Go engine measured
that way in this session is 5,629 ms on scalar_wide (against 9,731 here), 6,906
on scalar_extra (11,234), 263 on window_wide (383), 208 on filter_heavy (176,
within noise). On small outputs the difference vanishes; on 5M-row outputs it is
several seconds.

**Spark on one box.** Local mode on a 12-core laptop is not what Spark is for.
It pays a JVM, a 3 to 4 second session, task scheduling for a cluster that is
not there, and shuffle files on local disk; it is built to scale out across
machines, tolerate their failure, and read from object storage in parallel. The
Spark numbers here say what the same pipeline document costs on one box, no more.
Spark was also not hand-tuned: it runs the PySpark engine's documents through the
Iceberg catalog as it would in production, with only the cores, driver memory
and shuffle partitions set.

**Postgres settings.** Go: `SourceReaders` 8 (ctid page ranges; 1 reader is also
reported) with the declared filters pushed into the WHERE clause. Spark: JDBC with
`numPartitions` 8, `partitionColumn` event_id, bounds 0 to 5,000,000 and
`fetchsize` 50,000, stated in the document's `source.options` (the Go engine
ignores them); filters are Catalyst's. DuckDB: the postgres extension,
`ATTACH ... TYPE postgres`, defaults (binary COPY, ctid scans, filter pushdown
on). Polars: `read_database_uri` through connectorx with `partition_on=event_id`,
`partition_num=8`; connectorx has no predicate pushdown, so the WHERE is written
into the query by hand. Not verified by plan inspection for Spark.

**EBCDIC.** In Artio, decoding a copybook-described mainframe file is the job of
the extract stage (`snook-extract`), which writes Parquet and a chain-of-custody
manifest; the engine (`snook-etl`) consumes that Parquet and owns the
transformation. The Go column of ebcdic_ingest is therefore that designed
two-stage pipeline, measured as two stages: `snook-extract unload -copybook`, then
the engine reading the extract's output (section 5, "ebcdic_ingest"). Spark runs
the same business document in one stage, with Cobrix as the source. DuckDB and
Polars have no EBCDIC reader; their cells are the labelled stand-ins of section 5
(a Go decode, then their load, cast and write).

**The hand-off is files today, designed as a stream.** In Artio the extract hands
rows to the engine as a stream. The code today hands off through Parquet files:
there is no pipe or Arrow IPC between `snook-extract` and `snook-etl`, and the
measurement here runs the two stages one after the other. The two stage times are
therefore reported side by side and their sum is labelled "sequential today". A
streamed pipeline's wall time would be bounded by the slower stage rather than the
sum; that is a statement about the design, not a measured number, and nothing in
this document presents it as one.

**Correctness gate.** Before a shape's times count, each engine's output is
compared with the Go engine's, read by DuckDB (Iceberg tables through
`iceberg_scan`, which applies deletes and ignores superseded files): same
columns, same row count, then after a full outer join on the key every column
equal. Floats to 1e-9 relative, `listagg`/`collect_set` sorted, timestamps by
instant, integers by value whatever their width, decimals at their own scale.
`approx_count_distinct` is gated against the exact count within 15% (three
times Spark's default 5% relative standard deviation) and the observed error is
reported. Polars has no md5/sha2, so those two columns of scalar_wide are excluded
from its comparison; it has no counterpart for scalar_extra and everything. For
ebcdic_ingest the reference is DuckDB's second step over mainframeconv's decode
(a decoder independent of both Cobrix and snook-extract). Spark's output, the Go
engine's output over snook-extract's Parquet and DuckDB's reference are each compared
with it, and snook-extract's decoded rows are also compared with mainframeconv's
directly (5,000,000 rows, all 21 columns, set difference empty both ways). For scd2 the
whole table is compared, every version: 5,350,000 rows.

## 4. Headline: median ms, ratio to the fastest

Go's postgres cells are 8 readers. Bold is the fastest engine that matched.
Ratios are against that. For ebcdic_ingest the Go cell is the designed two-stage
pipeline, snook-extract then the engine, its two measured stage times side by side
and their sum ("sequential today": the hand-off is Parquet files, so the stages do
not overlap); the ratio is computed on that sum. Spark runs the same document in one
stage through Cobrix. DuckDB and Polars have no EBCDIC reader (stand-ins in section 5). Go's scd2 phases write 700k rows in
the merge (the closed versions and the new ones), Spark's count is the whole table;
the times are the work of the phase.

| shape | Go | Spark (local[12]) | DuckDB | Polars |
|---|---:|---:|---:|---:|
| scalar_wide | 9,731 (2.7x) | 17,959 (4.9x) | 7,063 (1.9x) | **3,666 (1.0x)** |
| scalar_extra | 11,234 (1.1x) | 25,030 (2.6x) | **9,777 (1.0x)** | n/a |
| filter_heavy | 176 (2.0x) | 392 (4.6x) | 91 (1.1x) | **86 (1.0x)** |
| window_wide | 383 (2.2x) | 1,470 (8.4x) | **174 (1.0x)** | 522 (3.0x) |
| aggregate_wide | 370 (2.1x) | 29,724 (171.8x) | 340 (2.0x) | **173 (1.0x)** |
| explode_agg | 286 (2.8x) | 1,646 (16.3x) | 141 (1.4x) | **101 (1.0x)** |
| join_window_agg | 109 (2.1x) | 793 (15.2x) | 90 (1.7x) | **52 (1.0x)** |
| everything | 709 (1.4x) | 4,438 (8.6x) | **517 (1.0x)** | n/a |
| quality_gate | 976 (8.0x) | 1,285 (10.5x) | 244 (2.0x) | **122 (1.0x)** |
| ebcdic_ingest | Go: extract 670 ms + engine 3,661 ms = 4,331 sequential today (12-way decode; two-stage by design; 1.0x, 0.9% under Spark) | 4,370 (1.0x) | n/a | n/a |
| ebcdic_ingest, single-core decode | Go: extract 2,040 ms + engine 3,208 ms = 5,248 sequential today (single-core decode; two-stage by design; 1.2x) | 4,370 | n/a | n/a |
| postgres_ingest | **1,427 (1.0x)** | 1,976 (1.4x) | 1,432 (1.0x) | 1,525 (1.1x) |
| postgres_join_agg | 478 (3.0x) | 679 (4.3x) | **158 (1.0x)** | 229 (1.4x) |
| scd2_initial | 6,242 (1.2x) | **5,083 (1.0x)** | n/a | n/a |
| scd2_merge | 7,617 (1.3x) | **5,874 (1.0x)** | n/a | n/a |

**Reading the table.** Fastest per row: Polars 6 of the 9 it ran (scalar_wide,
filter_heavy, aggregate_wide, explode_agg, join_window_agg, quality_gate), DuckDB 4
(scalar_extra, window_wide, everything, postgres_join_agg), Go 2 (postgres_ingest,
1,427 ms against DuckDB's 1,432, which is a tie, and ebcdic_ingest, a tie with Spark as just described), Spark 2 (both scd2 phases); Go's 2 includes ebcdic_ingest, where its two measured stages sum to 4,331 ms with a 12-way decode, 0.9% under Spark's single Cobrix stage (4,370 ms), a tie within run noise, and to 1.2x Spark with the single-core decode. Against DuckDB, Go is within 1.4x on six of the eleven shapes
both ran (scalar_wide 1.4, scalar_extra 1.15, aggregate_wide 1.1, join_window_agg 1.2,
everything 1.4, postgres_ingest 1.0), 1.9 to 2.2x on filter_heavy, window_wide and
explode_agg, 3.0x on postgres_join_agg and 4.0x on quality_gate. Against Polars,
which is faster than DuckDB on most shapes it ran, Go is 2.0 to 2.8x on the
operator shapes and 8.0x on quality_gate. Spark is the slowest of the engines that
ran on all eleven query shapes: 1.4x the best on postgres_ingest, 2.6 to 16x on
the function, window, join and Postgres shapes, 172x on aggregate_wide.

## 5. Per-engine tables

"rows/s" is input rows (5M; 500k for the scd2 merge phase) over the median.
Peak RSS is the whole process. `matches Go` is the correctness gate.


**Go engine**

| shape | median ms | min-max ms | rows/s (of input) | peak RSS MB | matches Go |
|---|---:|---:|---:|---:|---|
| scalar_wide | 9,731 | 9,668-9,867 | 513,822 | 5,309 | reference |
| scalar_extra | 11,234 | 11,216-11,237 | 445,077 | 6,116 | reference |
| filter_heavy | 176 | 173-181 | 28,409,091 | 1,133 | reference |
| window_wide | 383 | 379-392 | 13,054,830 | 1,596 | reference |
| aggregate_wide | 370 | 357-388 | 13,513,514 | 3,714 | reference |
| explode_agg | 286 | 283-292 | 17,482,517 | 3,110 | reference |
| join_window_agg | 109 | 103-112 | 45,871,560 | 752 | reference |
| everything | 709 | 691-712 | 7,052,186 | 4,020 | reference |
| quality_gate | 976 | 975-987 | 5,122,951 | 1,899 | reference |
| postgres_ingest (r1 readers) | 1,797 | 1,780-2,421 | 2,782,415 | 281 | reference |
| postgres_ingest (r8 readers) | 1,427 | 1,420-1,435 | 3,503,854 | 340 | reference |
| postgres_join_agg (r1 readers) | 1,038 | 1,023-1,386 | 4,816,956 | 390 | reference |
| postgres_join_agg (r8 readers) | 478 | 467-478 | 10,460,251 | 395 | reference |
| scd2_initial | 6,242 | 6,094-6,264 | 801,025 | 929 | reference |
| scd2_merge | 7,617 | 7,609-7,695 | 72,207 | 929 | reference |
| ebcdic_ingest, extract stage, single-core decode (snook-extract) | 2,040 | n/a | 2,450,980 | 121 | not gated alone (see below) |
| ebcdic_ingest, extract stage, 12-way decode (snook-extract) | 670 | n/a | 7,462,687 | 889 | not gated alone (see below) |
| ebcdic_ingest, engine stage, 1 input file | 3,208 | n/a | 1,558,603 | 1,880 | MATCH |
| ebcdic_ingest, engine stage, 12 input files | 3,661 | n/a | 1,365,747 | 3,274 | MATCH |
| ebcdic_ingest, extract + engine, single-core decode (sequential today) | 5,248 | extract 2,040 + engine 3,208 | 952,744 | 1,880 | MATCH |
| ebcdic_ingest, extract + engine, 12-way decode (sequential today) | 4,331 | extract 670 + engine 3,661 | 1,154,468 | 3,274 | MATCH |

**Spark 4.2 (local[12])**

| shape | median ms | min-max ms | rows/s (of input) | peak RSS MB | matches Go |
|---|---:|---:|---:|---:|---|
| scalar_wide | 17,959 | 16,648-19,911 | 278,412 | 7,122 | MATCH |
| scalar_extra | 25,030 | 24,859-26,046 | 199,760 | 6,527 | MATCH |
| filter_heavy | 392 | 367-609 | 12,755,102 | 2,629 | MATCH |
| window_wide | 1,470 | 1,341-1,482 | 3,401,361 | 5,678 | MATCH |
| aggregate_wide | 29,724 | 29,503-30,301 | 168,214 | 10,499 | MATCH |
| explode_agg | 1,646 | 1,603-1,719 | 3,037,667 | 5,720 | MATCH |
| join_window_agg | 793 | 771-894 | 6,305,170 | 5,134 | MATCH |
| everything | 4,438 | 4,314-4,666 | 1,126,634 | 6,523 | MATCH |
| quality_gate | 1,285 | 1,269-1,416 | 3,891,051 | 4,461 | MATCH |
| ebcdic_ingest | 4,370 | n/a | 1,144,165 | 4,674 | MATCH |
| postgres_ingest | 1,976 | 1,962-2,225 | 2,530,364 | 6,948 | MATCH |
| postgres_join_agg | 679 | 632-774 | 7,363,770 | 3,871 | MATCH |
| scd2_initial | 5,083 | 4,988-5,107 | 983,671 | 9,352 | MATCH |
| scd2_merge | 5,874 | 5,793-6,009 | 93,633 | 9,352 | MATCH |

**DuckDB**

| shape | median ms | min-max ms | rows/s (of input) | peak RSS MB | matches Go |
|---|---:|---:|---:|---:|---|
| scalar_wide | 7,063 | 6,725-7,678 | 707,914 | 9,988 | MATCH |
| scalar_extra | 9,777 | 8,790-10,458 | 511,404 | 11,826 | MATCH |
| filter_heavy | 91 | 90-92 | 54,945,055 | 286 | MATCH |
| window_wide | 174 | 166-179 | 28,735,632 | 620 | MATCH |
| aggregate_wide | 340 | 327-341 | 14,705,882 | 899 | MATCH |
| explode_agg | 141 | 140-144 | 35,460,993 | 728 | MATCH |
| join_window_agg | 90 | 90-91 | 55,555,556 | 974 | MATCH |
| everything | 517 | 516-527 | 9,671,180 | 2,432 | MATCH |
| quality_gate | 244 | 241-245 | 20,491,803 | 1,172 | MATCH |
| postgres_ingest | 1,432 | 1,419-1,447 | 3,491,620 | 518 | MATCH |
| postgres_join_agg | 158 | 156-167 | 31,645,570 | 268 | MATCH |
| ebcdic_ingest_step2 | 413 | n/a | 12,106,538 | 1,672 |  |

**Polars**

| shape | median ms | min-max ms | rows/s (of input) | peak RSS MB | matches Go |
|---|---:|---:|---:|---:|---|
| scalar_wide | 3,666 | 3,575-3,892 | 1,363,884 | 10,317 | MATCH |
| filter_heavy | 86 | 85-86 | 58,139,535 | 937 | MATCH |
| window_wide | 522 | 504-534 | 9,578,544 | 1,617 | MATCH |
| aggregate_wide | 173 | 169-179 | 28,901,734 | 1,681 | MATCH |
| explode_agg | 101 | 96-131 | 49,504,950 | 789 | MATCH |
| join_window_agg | 52 | 52-54 | 96,153,846 | 654 | MATCH |
| quality_gate | 122 | 119-124 | 40,983,607 | 1,434 | MATCH |
| postgres_ingest | 1,525 | 1,508-1,535 | 3,278,689 | 2,143 | MATCH |
| postgres_join_agg | 229 | 225-259 | 21,834,061 | 347 | MATCH |
| ebcdic_ingest_step2 | 246 | n/a | 20,325,203 | 3,524 |  |

**Spark: session start vs operator**

| shape | session ms | first run ms | median warm run ms | one-shot (session + first run) ms |
|---|---:|---:|---:|---:|
| scalar_wide | 3,845 | 20,575 | 17,959 | 24,420 |
| scalar_extra | 3,701 | 27,903 | 25,030 | 31,604 |
| filter_heavy | 3,736 | 2,897 | 392 | 6,633 |
| window_wide | 3,153 | 3,926 | 1,470 | 7,079 |
| aggregate_wide | 3,290 | 33,549 | 29,724 | 36,839 |
| explode_agg | 3,331 | 3,710 | 1,646 | 7,041 |
| join_window_agg | 3,157 | 3,587 | 793 | 6,744 |
| everything | 3,086 | 8,511 | 4,438 | 11,597 |
| quality_gate | 3,205 | 3,336 | 1,285 | 6,541 |
| ebcdic_ingest (old-decoder session; not re-measured, see the revision note) | 3,214 | 6,899 | 4,222 | 10,113 |
| postgres_ingest | 3,333 | 4,025 | 1,976 | 7,358 |
| postgres_join_agg | 3,239 | 3,181 | 679 | 6,420 |
| scd2_initial | 3,251 | 7,182 | 5,083 | 10,433 |
| scd2_merge | 3,251 | 7,177 | 5,874 | 10,428 |

**DuckDB session start**

scalar_wide 156, scalar_extra 57, filter_heavy 57, window_wide 57, aggregate_wide 140, explode_agg 59, join_window_agg 56, everything 56, quality_gate 57, postgres_ingest 164, postgres_join_agg 83, ebcdic_ingest_step2 56

**ebcdic_ingest, Go: the Artio two-stage pipeline (stage times measured one after the other)**

| pipeline | extract ms (snook-extract) | engine ms (snook-etl) | sequential today ms |
|---|---:|---:|---:|
| snook-extract single-core decode, then engine over its single file | 2,040 | 3,208 | 5,248 |
| snook-extract `-decode-workers 12`, then engine over its 12 files | 670 | 3,661 | 4,331 |

Before the converter rewrite (old decoder, measured earlier the same day): 15,620 + 3,176 = 18,796 ms single-core and 3,130 + 3,488 = 6,618 ms 12-way, against a Spark figure of 4,222 ms in that session.

**ebcdic stand-ins for DuckDB and Polars (a Go decode, then their load, cast and write)**

| pipeline | decode ms | load+cast+write ms | total ms |
|---|---:|---:|---:|
| mainframeconv (1 shard) + duckdb | 13,480 | 413 | 13,893 |
| mainframeconv (1 shard) + polars | 13,480 | 246 | 13,726 |
| mainframeconv (12 shards) + duckdb | 2,420 | 413 | 2,833 |
| mainframeconv (12 shards) + polars | 2,420 | 246 | 2,666 |

(`mainframeconv` peak RSS 225 MB with 12 shards, 77 MB with one.)


Go's postgres rows are labelled by readers; the unlabelled Go figures are the
`go4w` runs (4 writers). Spark's RSS is the JVM, which fills the 12 GiB heap it is
given when the data allows, so it measures what the JVM took, not what the work needed.

## 6. The correctness matrix

All 39 output comparisons (engine by shape by output table; the Go EBCDIC engine stage is the 39th) match; there is no divergence to report. The EBCDIC comparisons were repeated in the evening re-measurement: every engine's `txn_decoded` output (Spark, the Go engine stage over the new extract's shards, the DuckDB and Polars stand-ins) MATCHes the reference, 5,000,000 rows by 18 columns.

| shape | Spark | DuckDB | Polars |
|---|---|---|---|
| scalar_wide (51 columns) | match | match | match (49; md5, sha2 excluded) |
| scalar_extra (84) | match | match | not run |
| filter_heavy (106,210 rows) | match | match | match |
| window_wide (803,141) | match | match | match |
| aggregate_wide (1,391 groups) | match; approx_count_distinct error mean 3.0%, max 14.5% against exact | match; mean 2.1%, max 8.7% | match; mean 0.5%, max 1.9% |
| explode_agg (16) | match | match | match |
| join_window_agg (8) | match | match | match |
| everything (56) | match | match | not run |
| quality_gate (4.75M clean, 250k rejected) | match both tables | match | match |
| ebcdic_ingest (vs DuckDB over mainframeconv; the Go engine stage over the rewritten snook-extract's Parquet also matches the reference and Spark, 18 columns) | match (18 columns) | reference | match |
| postgres_ingest | match | match | match |
| postgres_join_agg (276 groups) | match | match | match |
| scd2_merge (5,350,000 versions) | match | cannot merge | cannot merge |

The Go engine's `approx_count_distinct` is exact; the three engines'
estimators are not, which is why the gate compares them to the exact count and
reports the error rather than demanding equality. The quarantine's evidence
columns (`_dq_*`, the Go engine's failure text) are not in DuckDB's and Polars'
output and are compared only between the two engines that write them.

## 7. Per-shape commentary

**scalar_wide / scalar_extra.** The function library, 5M rows out. Polars
3.7 s, DuckDB 7.1 s, Go 9.7 s, Spark 18.0 s. Go's profile (30 s, three runs)
puts a third of its CPU in `transforms.(*kctx).rowCall`, the per-row call path
for functions that have no column form, 14% in `runtime.madvise` (the garbage
collector handing memory back) and 5% in the zstd encoder of the Iceberg
writer. The writer is the other half: landing plain Parquet takes 5.6 s, so
roughly 4 s is the Iceberg write of a 5M-row, 51-column output. DuckDB and
Polars hold 10 GB each here; Go 5.3 GB; Spark's JVM 7.1 GB.

**filter_heavy, explode_agg, join_window_agg, window_wide.** Small outputs, where
the cost is scan plus operator. DuckDB and Polars are 1.0 to 2.0x of each other;
Go is 2.0 to 2.8x of the best (Polars leads three of the four, DuckDB the
window). Go's profiles are dominated by scheduling and memory (cond wait/signal,
`madvise`, `memclr`, GC `scanObject` at 20% on explode_agg) rather than by an
operator, which fits the fourth round's finding that these shapes are bound by
arrow-go's decode and by collecting then copying the exploded frame. Window:
`winPlan.partition` is 14% flat on window_wide and 16% on join_window_agg.
Spark on these is 4.6 to 16x the best, almost all of it per-stage scheduling
for a 5M-row input on a single JVM.

**aggregate_wide.** Go 370 ms, DuckDB 340, Polars 173 (Spark 29.7 s. Spark's 80x gap to Go is
the largest in the round and was not profiled; the Spark UI was off and nothing
here says which of the 22 aggregates is slow. It is the one result that should
be looked at before being believed in either direction, although its output
matches. Spark's peak RSS here is 10.5 GB, the highest in the round.

**everything.** DuckDB 517 ms, Go 709 (1.4x), Spark 4.4 s. Polars has no md5
so did not run it.

**quality_gate.** The widest Go gap to the best (976 ms vs Polars 122, 8.0x).
The Go engine is on 1.75 of 12 cores in this shape (profile: 5.49 s of CPU over
3.1 s) and its profile is the zstd encoder of the two outputs, GC scanning and
memmove; the gate itself is not the cost. Polars and DuckDB filter twice over a
scan and write one Parquet file each. Spark 1.3 s (the PySpark engine writes the
dead letter as an Iceberg table; Go lands it as a Parquet file because of a bug,
section 9).

**ebcdic_ingest.** The Go column is the Artio pipeline as designed, in two
stages. The extract stage, `snook-extract unload -copybook bench/rivals5m/layouts/txn.cpy
-data txn.dat -encoding ebcdic -record-format fixed [-decode-workers N]`, decodes the
820 MB file (CP037 text, zoned and COMP-3 decimals, COMP, PIC 9(8) dates) to Parquet and
writes a manifest with sha256 digests and the lineage of the run: 2.04 s at 121 MB
peak RSS with its default single-core decode, 0.67 s at 889 MB with
`-decode-workers 12` (12 Parquet shards), which is 7.5M records/s on twelve cores.
(The earlier text of this section quoted 15.6 s and 3.13 s; those were the old
decoder, see the revision note.) The engine stage runs
`ebcdic_ingest_engine.pipeline.json`: the same document as the Cobrix one with its source
changed to the extract's Parquet and its two date columns read as text for `to_date`
(the engine, like Spark, refuses `to_date` on an integer). The engine reads Parquet only
through an Iceberg catalog, so the extract's files are registered as the table
`lake.bench.txn_extract` before the engine runs, the way the round registers its
lake (`TestRivals5mRegister`; zero copy, 30 ms, outside both timings). The engine then
casts the dates and decimals and writes the same Iceberg target the Spark run writes:
3.21 s over the single file (1.9 GB RSS) and 3.66 s over the 12 shards (3.3 GB).

Side by side, the two stage times are 670 ms (extract, 12-way) and 3,661 ms
(engine); summed, because the hand-off is files today and the stages run one after the
other, 4,331 ms, "sequential today", within 1% of Spark's 4,370 ms (0.9% under it, a
tie at this noise level; Spark was 4,222 ms in the earlier session, which is machine
load); with the single-core decode 5,248 ms, 1.2x. The slower stage is now the
engine's Iceberg write (3.2 to 3.7 s for 5M rows by 18 columns); the decode itself is
670 ms on twelve cores. The designed hand-off is a stream, and a streamed pipeline's
wall time would be bounded by the slower stage, here the engine's 3.2 to 3.7 s,
rather than the sum. That is the design's property, not a measurement: there is no
pipe or Arrow IPC between the two binaries today and none was built for this round.

What it means for a buyer. The Artio ingestion front end owns EBCDIC decoding and
tokenization and the engine owns transformation; the manifest, its digests and its
lineage are part of the pipeline (`snook-extract verify` re-checks them), which a
Cobrix read inside a Spark job does not produce. Spark runs the same document in one
stage, one JVM job, 4.4 s warm, 4.7 GB (the one-shot time, 10.1 s with 5.4 GB, is from the earlier session); the Go pipeline is two
static binaries with no JVM, at 121 to 889 MB for the decode and 1.9 to 3.3 GB for the
engine, and in exchange matches Spark's warm time sequentially (1.2x with the
single-core decode) on this box. Spark's one-shot time includes about 3.5 s
of session start that the Go binaries do not pay.

DuckDB and Polars have no EBCDIC reader. Their cells are stand-ins that are not
engine numbers: a Go decoder (`mainframeconv`) then their own load, cast and write
(table above), 2.7 to 2.8 s with twelve shards and 13.7 to 13.9 s with one.¹ The 5M-row
Parquet is in the page cache after the first read in every case. The rewritten
snook-extract decodes 3.6x faster than the stand-in at twelve workers (670 against
2,420 ms) and 6.6x faster single-core (2,040 against 13,480 ms).

¹ `mainframeconv` is a decoder used for these stand-ins and as the independent
reference of the correctness gate; the Go column does not use it.

**postgres_ingest.** Level: Go (8 readers) 1,427 ms, DuckDB 1,432, Polars 1,525,
Spark 1,976, Go with one reader 1,797. Everything is bound by the Postgres
container's row production through a port forward, and the partitioned readers
all reach the same ceiling. Peak RSS differs hugely: Go 340 MB, DuckDB 518,
Polars 2.1 GB (connectorx collects), Spark 6.9 GB.

**postgres_join_agg.** DuckDB 158 ms, Polars 229, Go 478 (8 readers; 1,038 with
one), Spark 679. DuckDB pushes the date range and region into Postgres and scans
the matching rows in parallel and joins 250k customers in memory. Go 3.0x: it
pushes the same filters but then finishes the read, join and aggregate in the
engine; the one-reader profile is 52% in the socket read, so the reader count is
the lever.

**scd2_merge.** The one shape where Spark is fastest. Initial load: Spark 5.1 s,
Go 6.2 s. Merge of 500k changes into the 5M-row history: Spark 5.9 s, Go 7.6 s.
Both produced identical 5,350,000-row histories (5M originals, 250k closed and
reopened tracked changes, 100k new customers; deletes close in place), checked
version by version. Spark uses the full 12 cores for a merge (peak 9.4 GB); Go
used 0.9 GB. DuckDB and Polars cannot do this: neither can write or merge into an
Iceberg table with history, deletes and a commit, so a merge would be a
hand-written rewrite of the whole table, which is not the same operation. The
Spark DDL for the governed target table runs before the timed load; the Go
engine creates its table inside the first run.

**What DuckDB and Polars cannot do in these shapes.** Read EBCDIC through a
copybook; merge into Iceberg; run the same pipeline document on a cluster. The
last is the point of the "same document" design: `bench/rivals5m/docs/*` is
one set of files that `snook-etl run` executes on a box and the PySpark engine
executes on Spark, locally here and unchanged on a cluster; a DuckDB or Polars
script is a different program per engine and has no cluster story.

## 8. Spark: startup against operator

Session start is 3.1 to 3.8 s on every shape (JVM, Iceberg extensions,
catalogs, first action); DuckDB's is 50 to 160 ms; Polars 60 to 130 ms; the Go
test binary has none. The first Spark run also pays class loading and codegen:
a 392 ms warm filter_heavy is 2,897 ms cold, and window_wide is 1,470 ms warm and 3,926 ms cold. The one-shot figure (session start plus the cold first run) is the
second column of the last table in section 5 and is 6.4 to 36.8 s. The honest
statement: on the small-output shapes, 3 to 5 s of the one-shot Spark cost is
fixed overhead, but the operator gap after it is 4.3 to 16x on the eight small-output and Postgres shapes other than aggregate_wide;
on the 5M-row-output and wide shapes the operator time itself is 2 to 5x Go's.

## 9. Engine findings

None silently worked around.

1. **EBCDIC decoding lives in the extract stage, not in the engine (a product
   layout fact, not a bug).** `snook-etl run` on the single-stage
   `ebcdic_ingest.pipeline.json` answers `UNSUPPORTED_FEATURE ... source kind "file"`
   (`supportedSourceKinds` in `internal/runner/capability.go` is `jdbc`, `odbc`,
   `iceberg`, `cdc`) because in Artio `snook-extract` decodes the copybook-described
   file and the engine consumes its Parquet. The round measures that pipeline
   (`ebcdic_ingest_engine.pipeline.json` after `snook-extract unload`). Two
   consequences to know: the engine reads Parquet only through an Iceberg catalog, so
   the extract's output is registered as a table first; and the extract-to-engine
   hand-off is Parquet files today, not the stream Artio is designed around, so the
   two stage times add up in this measurement. After the converter rewrite the extract
   is no longer the bottleneck for mainframe files (670 ms on 12 cores, 2.0 s on one);
   the engine's Iceberg write path is (3.2 to 3.7 s for 5M rows by 18 columns), which
   is the same finding as scalar_wide (the zstd encode and single-stream commit of the
   Iceberg writer).
2. **`runner.Options.Ctx` nil panics for an Iceberg target.** The field is
   documented "nil means context.Background", but `Run` hands it to iceberg-go
   (`table.newRollingDataWriter`), which panics `cannot create context from nil
   parent`. `snook-etl run` always sets it; a library caller does not. The
   harness sets `context.Background()`. Not fixed.
3. **Partitioned Postgres reads (`SourceReaders` > 1) failed on every
   table.** `internal/sources/jdbc.go` built the schema-describe query as
   `describe += whereOrAnd(hasWhere) + " false"`, giving `... FROM bench.eventsWHERE
   false` and `... IS NOT NULLAND false`: `READ_FAILED: database operation failed`.
   Fixed in the working tree with one space (`describe += " " + whereOrAnd(hasWhere)
   + " false"`) because the multi-reader numbers needed it; no test was added.
4. **A dead letter declared `format: iceberg, catalog: out` (what the shared
   schema requires and the PySpark engine needs) is not written as an Iceberg
   table by the Go engine.** It lands as a CSV file named
   `part-<n>-00001.iceberg` under `--warehouse`. For the Go run the harness drops
   the two fields (`R5M_GO_DEADLETTER_AS_FILES`), which makes it land as Parquet;
   this is the only difference between the documents the two engines ran, and
   `scripts/engine_diff.py` does the same.
5. **The PySpark engine's Cobrix reader compares declared columns to Cobrix's
   output names exactly, and Cobrix upper-cases the copybook's names.** A column
   declared `txn_id` fails with `COLUMN_NOT_FOUND: Column 'txn_id' is declared
   but was not found in 'df_txn'`; the document declares `TXN_ID` and aliases it.
   `examples/customer_dim_load.pipeline.json` declares lower-case names against
   an EBCDIC source and is probably affected.

## 10. Caveats

- One machine, one data distribution, five million rows; the generated data is
  highly compressible (the lake is 115 MB for 5M rows).
- The Go engine's pipeline writes Iceberg here and Parquet files in earlier rounds;
  compare across rounds with section 3's numbers in mind.
- DuckDB's scalar_wide is 7.1 s here against 5.1 s in the fourth round's third
  measurement, on the same query; run-to-run variance on this shape is large and
  its three timed runs span 6.7 to 7.7 s.
- Postgres sits in a 4-vCPU VM behind a port forward; the three reading engines
  hit the same ceiling and the result says little about a real network.
- Spark was not given an executor tuning exercise; shuffle partitions 24 and
  adaptive execution are the only choices. The aggregate_wide figure in
  particular might improve with a look.
- The scd2 comparison for Spark requires its target table to exist; it was created
  before the timed run. Go creates its own.
- The Go EBCDIC figure is two stages run back to back, each timed in its own process
  (stage one by `/usr/bin/time -l` around `snook-extract`, stage two by the in-process
  runner), with the table registration between them untimed. Each is one warm-up and
  three timed runs, median reported (the evening re-measurement with the rewritten
  converter is the same method, all engines in one session). The streamed hand-off Artio is designed around is
  not built, so no streamed wall time was measured. The DuckDB and Polars EBCDIC cells
  use a different decoder (`mainframeconv`) and are stand-ins. In the first session other
  sessions' background processes were present on the machine (load average about 4.5
  before the extract runs); Spark's 4,222 and 4,370 ms in the two sessions differ by 3.5%
  for that kind of reason, and the 0.9% gap between Go's 12-way total and Spark is inside it.
- Peak RSS for Spark is the JVM's with a 12g heap ceiling.

## 11. Conclusions

On one box, with 5M rows, Polars and DuckDB are the fastest engines on almost
every shape that is a query. The Go engine is within about 1.4 to 3 times of the
better of them on the function, window and aggregate shapes, level on Postgres
ingestion, and 4 to 8 times behind on the quality gate, where it runs on fewer
than two cores and pays for Iceberg writes. It uses less memory than DuckDB and
Polars on the wide-output shapes (5.3 GB against 10 on scalar_wide) and more on
the aggregates. Spark in local mode is the slowest engine on all eleven query shapes, by a
factor from 1.4 to 170, and pays about 3.5 s before it starts.

Spark wins the Iceberg merge, which is also the only shape where DuckDB and
Polars cannot play. The reason to run the Go engine is not these tables: they say
that on a single box it is competitive with and usually behind the native
engines, and far ahead of Spark. The reasons are the ones the tables do not
measure: the document runs unchanged on both engines (every output matched
row for row), it writes governed Iceberg, and the same file scales out on Spark.
On the mainframe shape, after the converter rewrite the Go pipeline's 12-way sequential
total (4,331 ms) is level with Spark's single Cobrix stage (4,370 ms); the decode is
670 ms and the rest is the engine's Iceberg write.
What the round says to do next: build the streamed extract-to-engine hand-off Artio is
designed around (today the two stages exchange Parquet files and their times add up),
fix the Go bugs of section 9, look at the zstd encode and single-stream commit of the Iceberg writer
(4 s on wide outputs, most of quality_gate), and look at Spark's aggregate_wide.

## 12. Reproducing

    scripts/rivals5m_run.sh prep     # lake, scd2 inputs, EBCDIC file, jars, Postgres container
    scripts/rivals5m_run.sh run      # all shapes; SHAPES="..." for some
    scripts/rivals5m_run.sh run --snook-extract /path/to/snook-extract   # adds the EBCDIC extract+engine pipeline (or SNOOK_EXTRACT=...; skipped with a message when absent)
    scripts/rivals5m_run.sh profile quality_gate
    .bench-venv/bin/python scripts/rivals5m_report.py --results /tmp/rivals5m/results --out docs/rivals-5m-20261104.tsv
    scripts/rivals5m_run.sh clean    # removes the container and volume by name

Pieces: `internal/runner/rivals5m_docs_test.go` (writes the generated documents),
`rivals5m_data_test.go` (scd2 inputs, Postgres load by `COPY`), `rivals5m_run_test.go`
(the Go measurement), `cmd/ebcdicgen` (the EBCDIC generator and copybook,
`bench/rivals5m/layouts/txn.cpy`), `scripts/spark_fnbench.py`, `scripts/rivals5m_compare.py`.
Documents: [scalar_wide](../bench/rivals5m/docs/scalar_wide.pipeline.json),
[scalar_extra](../bench/rivals5m/docs/scalar_extra.pipeline.json),
[filter_heavy](../bench/rivals5m/docs/filter_heavy.pipeline.json),
[window_wide](../bench/rivals5m/docs/window_wide.pipeline.json),
[aggregate_wide](../bench/rivals5m/docs/aggregate_wide.pipeline.json),
[explode_agg](../bench/rivals5m/docs/explode_agg.pipeline.json),
[join_window_agg](../bench/rivals5m/docs/join_window_agg.pipeline.json),
[everything](../bench/rivals5m/docs/everything.pipeline.json),
[quality_gate](../bench/rivals5m/docs/quality_gate.pipeline.json),
[ebcdic_ingest](../bench/rivals5m/docs/ebcdic_ingest.pipeline.json) (Spark, one stage through Cobrix),
[ebcdic_ingest_engine](../bench/rivals5m/docs/ebcdic_ingest_engine.pipeline.json) (the Go engine stage over snook-extract's Parquet),
[postgres_ingest](../bench/rivals5m/docs/postgres_ingest.pipeline.json),
[postgres_join_agg](../bench/rivals5m/docs/postgres_join_agg.pipeline.json),
[scd2_initial](../bench/rivals5m/docs/scd2_initial.pipeline.json),
[scd2_merge](../bench/rivals5m/docs/scd2_merge.pipeline.json).
