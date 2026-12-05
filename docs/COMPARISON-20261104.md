# Four engines at five million rows, November 2026

*Measured before the 25 November 2026 rename, when the tools were called snook-etl, snook-extract and snook-decode; the names below are today's, and the code and the numbers are unchanged.*

This document compares four engines running the same work at 5 million rows on one machine: the Go engine `artio-etl`, the PySpark engine on Spark 4.2, DuckDB and Polars. It covers thirteen shapes, measured on 2026-11-05 with every Go binary built from HEAD, and every output comparison against the Go engine matched.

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

Every shape is a real
pipeline document (`bench/rivals5m/docs/*.pipeline.json`) that the Go engine and
the PySpark engine execute as the same file; DuckDB and Polars have hand-written
equivalents (`scripts/rivals5m_duckdb.py`, `scripts/rivals5m_polars.py`,
`scripts/duckdb_fnbench.py`, `scripts/polars_fnbench.py`).

## 2. Environment

- Apple M4 Pro, 12 cores, 24 GiB, macOS 26.7 (Darwin 25.6). Colima VM for Docker: 4 vCPU, 7.7 GiB.
- Go engine: Go 1.26.8, `artio-etl` at HEAD of this repository, commit `bfd9ae4`. Go runs in-process through `runner.Run` (`internal/runner/rivals5m_run_test.go`). The default writer count for Iceberg targets is half the cores capped at eight (six on this machine); other targets keep one file.
- PySpark engine: `pyspark/` of this repository, PySpark 4.2.0 on OpenJDK 17.0.20, `local[12]`, driver memory 12g, `spark.sql.shuffle.partitions` 24 (twice the cores; adaptive execution is on, the Spark 4 default), UI off.
- Iceberg for Spark: `iceberg-spark-runtime-4.2_2.13-ea73769.jar`, built from apache/iceberg main at commit `ea73769d120d` (the Spark 4.2 module merged 2026-09-04, no release carries it yet; `pyspark/setup/build-iceberg-spark42.sh`), sha256 `e09136cc...3e5fbc`. Catalogs are Iceberg hadoop catalogs (`lake` for inputs, `out` for outputs) on local disk.
- Cobrix `spark-cobol_2.13` 2.11.2 (EBCDIC), PostgreSQL JDBC 42.7.14, fetched from Maven Central by `scripts/rivals5m_run.sh prep` into `pyspark/.jars/r5m/`.
- DuckDB 2.0.0 (postgres and iceberg extensions as installed by `INSTALL`), Polars 2.1.0, connectorx 0.4.6 (Polars' `read_database_uri`, partitioned), pyarrow 26.0.1, Python 3.14, all in `.bench-venv`. Threads 12 for both.
- Postgres 16.15 in a container, `shared_buffers` 1 GB, reached through Colima's port forward on localhost. Table `bench.events`, 5M rows, primary key and an index on `updated_at`, `VACUUM ANALYZE`d, 729 MB with indexes.
- EBCDIC decode in the Go column: `artio-extract unload` (the Artio ingestion front end, `../artio-ingest/artio-extract`, built from HEAD with the default build, no `odbc` tag; decoding by the rewritten `artio-decode` converter). Its Parquet is the input of the engine stage. The reference decode used only to gate correctness is `mainframeconv` (sibling repository, commit `858619b`, on `gomainframe`), also built from source.
- What the measured Go build contains, as a description of the build:
  - Every conjunct of a block filter that cannot be rendered as source text is compiled and handed to the fast Iceberg reader, which evaluates the whole filter in its selection pass in cost order on the columns it references, so late materialisation decodes the other columns only for the rows that survive. Routing is refused for a block with a gate, limit, window, alias or computed column. A raising conjunct raises the same typed error; a cheaper conjunct ahead of it may spare rows, as Spark allows. Selection loops are specialised per operator with pooled masks.
  - `list<string>` decodes straight into offsets and the shared text buffer, the generator expands as a window over the element column with no per-element copy, and int64, double and timestamp columns decode into the frame's storage one goroutine per column, so the Arrow record reader is not needed when every column decodes direct.
  - Merge and scd2 write partition output straight to data files through the parallel writer pool and one transaction commits them: equality delete, row delta, then `AddFiles` for merge-on-read or `ReplaceDataFiles` for copy-on-write. The open-row scan and the copy-on-write rewrite read through the fast reader with deletes applied. A first load is held in memory up to 1 GiB and written speculatively; key splitting is batched; the CDC sink's appends take the same pool.
  - Under zstd the Iceberg string dictionary is off.
  - `go.mod` pins the vendored iceberg-go fork at v0.7.0 with the copy-on-write delete fix (arrow-go v18.8.0). A merge test drives the iceberg-go fallback path through a merge-on-read merge and then a copy-on-write merge and asserts the deleted row stays gone.
  - On the PySpark side, when a `count(DISTINCT)` sits beside aggregates outside the cheap-buffer list it is computed as `size(collect_set)` (nullable structs for several columns), so the node stays one aggregation; beside cheap aggregates Spark's own plan is kept. HAVING is unchanged. A test asserts one Exchange and no Expand or collect in the plan.

## 3. Method and fairness notes

**What was run.** The whole round on the same hardware with every shape, document and engine version above: one process per shape and engine, `REPS=4` (the
first run is the warm-up), the median of the last three timed runs, all four engines in
the same session, on an idle machine, with every Go binary (the engine and
`artio-extract`) built from HEAD. An earlier pass of this round used stale binaries and
was discarded; `scripts/rivals5m_run.sh run` now rebuilds the binaries on every run. The EBCDIC shape was re-run on its
own after the `artio-extract` binary had to be rebuilt, so its figures come from a second
result directory. Raw results: `/tmp/rivals5m/results` (13 shapes: `go.tsv`, `spark.tsv`,
`duckdb.tsv`, `polars.tsv`, `rss.tsv`, `match.tsv`, `compare.log`, per-run logs) and
`/tmp/rivals5m/results-ebcdic7` (the EBCDIC shape). The EBCDIC lines of the first directory
come from the discarded first pass of that shape and are not used; the second directory is
the one that stands. Evidence: `docs/rivals-5m-20261104.tsv`, rows with `round` = 7 (the
EBCDIC rows keep the `decoder` marker `new`). Peak RSS in this document and in the TSV is
in decimal MB (bytes over 10^6).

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
splits by thread; Polars writes one file). Go's Iceberg write is not free, so
the comparison with the single-file Parquet writers is least favourable to Go on
the shapes with large outputs; on small outputs the difference vanishes.

**Spark on one box.** Local mode on a 12-core laptop is not what Spark is for.
It pays a JVM, a session of about 3 s, task scheduling for a cluster that is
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
the extract stage (`artio-extract`), which writes Parquet and a chain-of-custody
manifest; the engine (`artio-etl`) consumes that Parquet and owns the
transformation. The Go column of ebcdic_ingest is therefore that designed
two-stage pipeline, measured as two stages: `artio-extract unload -copybook`, then
the engine reading the extract's output (section 5, "ebcdic_ingest" rows). Spark runs
the same business document in one stage, with Cobrix as the source. DuckDB and
Polars have no EBCDIC reader; their cells are the labelled stand-ins of section 5
(a Go decode, then their load, cast and write).

**The hand-off is files today, designed as a stream.** In Artio the extract hands
rows to the engine as a stream. The code today hands off through Parquet files:
there is no pipe or Arrow IPC between `artio-extract` and `artio-etl`, and the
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
(a decoder independent of both Cobrix and artio-extract). Spark's output, the Go
engine's output over artio-extract's Parquet and DuckDB's reference are each compared
with it, and artio-extract's decoded rows are also compared with mainframeconv's
directly (5,000,000 rows, all 21 columns, set difference empty both ways). For scd2 the
whole table is compared, every version: 5,350,000 rows.


## 4. Headline: median ms, ratio to the fastest

Go's postgres cells are 8 readers. Bold is the fastest engine that matched; the
parenthesised ratios in the Spark, DuckDB and Polars columns are against that fastest.
"Go vs DuckDB" is Go's median over DuckDB's (below 1 means Go is faster); "Go vs fastest"
is against the fastest of the four.

| shape | Go | Go vs DuckDB | Go vs fastest | Spark | DuckDB | Polars |
|---|---:|---:|---:|---:|---:|---:|
| scalar_wide | **2,843** | 0.54x | 1.00x | 17,005 (6.0x) | 5,231 (1.8x) | 3,890 (1.4x) |
| scalar_extra | **3,595** | 0.44x | 1.00x | 25,574 (7.1x) | 8,207 (2.3x) | n/a |
| filter_heavy | 118 | 1.30x | 1.40x | 371 (4.4x) | 91 (1.1x) | **84 (1.0x)** |
| window_wide | 196 | 1.15x | 1.15x | 1,363 (8.0x) | **171 (1.0x)** | 526 (3.1x) |
| aggregate_wide | 260 | 0.79x | 1.60x | 2,272 (13.9x) | 328 (2.0x) | **163 (1.0x)** |
| explode_agg | 126 | 0.88x | 1.22x | 1,659 (16.1x) | 143 (1.4x) | **103 (1.0x)** |
| join_window_agg | 100 | 1.14x | 1.92x | 795 (15.3x) | 88 (1.7x) | **52 (1.0x)** |
| everything | **430** | 0.79x | 1.00x | 4,567 (10.6x) | 547 (1.3x) | n/a |
| quality_gate | 269 | 1.10x | 2.17x | 1,382 (11.1x) | 245 (2.0x) | **124 (1.0x)** |
| postgres_ingest | 1,449 | 1.03x | 1.03x | 1,988 (1.4x) | **1,410 (1.0x)** | 1,469 (1.0x) |
| postgres_join_agg | 197 | 1.25x | 1.25x | 656 (4.2x) | **157 (1.0x)** | 237 (1.5x) |
| scd2_initial | **333** | n/a | 1.00x | 5,442 (16.3x) | n/a | n/a |

For ebcdic_ingest the Go cell is the two-stage pipeline (artio-extract, then the engine;
the hand-off is Parquet files, so the stages add): **extract 670 ms + engine 3,399 ms =
4,069 ms sequential with the 12-way decode**, and extract
2,020 ms + engine 3,163 ms = 5,183 ms with the default decode. Spark's one Cobrix stage
is 4,092 ms, so Go's 12-way total is
0.6% under it, a tie at this noise level, and the default-decode total is 1.27x Spark.
DuckDB and Polars have no EBCDIC reader.

**Reading the table.** Fastest per row: Go 5 (scalar_wide, scalar_extra, everything,
and both scd2 phases; on scalar_extra and everything Polars did not run, so there the
comparison is with DuckDB only), Polars 5 of the 9 it ran (filter_heavy, aggregate_wide,
explode_agg, join_window_agg, quality_gate), DuckDB 3 (window_wide, postgres_ingest,
postgres_join_agg), and a tie on ebcdic_ingest. Against DuckDB, Go is faster on five
shapes (scalar_wide 0.54x, scalar_extra 0.44x, aggregate_wide 0.79x, explode_agg 0.88x,
everything 0.79x), level on postgres_ingest (1.03x), and within 1.3x on the other five:
filter_heavy 1.30x (the furthest), postgres_join_agg 1.25x, window_wide 1.15x,
join_window_agg 1.14x and quality_gate 1.10x.
Against Polars, Go is ahead on scalar_wide (2,843 against 3,890, 0.73x),
window_wide (196 against 526) and postgres_join_agg (197 against 237), level on
postgres_ingest (1,449 against 1,469), and behind on filter_heavy 1.40x, aggregate_wide
1.60x, explode_agg 1.22x, join_window_agg 1.92x and quality_gate 2.17x. Spark is
the slowest engine on every query shape (1.4x the best on postgres_ingest, 4 to 16x on the
function, window, join and Postgres shapes), and its aggregate_wide is 2.3 s, 13.9x the fastest.

*Since this measurement* (tenth, 2026-11-05 afternoon, Go and DuckDB only, all comparisons
MATCH): after a fourth wave on the writer (column-parallel, batch-at-a-time Parquet
encoding), the window planner, the predicate kernels and the reader's admission, the Go
engine is faster than DuckDB on every shared query shape but filter_heavy, where it is level
(89 against 90 ms): scalar_wide 2,551 against 5,908, window_wide 145 against 174,
aggregate_wide 233 against 332, explode_agg 104 against 142, join_window_agg 71 against 89,
everything 404 against 539, quality_gate 204 against 247. The Postgres shapes were not
re-measured. The table, the commits and what was measured and not taken are in
`docs/RIVALS.md` under "Tenth measurement"; rows in `docs/rivals-5m-20261104.tsv`
(`round` = 10). An eleventh measurement the same evening (Go, Polars and DuckDB together,
`round` = 11) has the Go engine ahead of or level with Polars on five of the seven shapes
Polars runs (scalar_wide 2,513 against 3,460, window_wide 159 against 518, explode_agg 103
against 108, filter_heavy 86 against 88, aggregate_wide 183 against 177) and behind on two:
quality_gate 183 against 129, which is the Go zstd encoder against the C library's at equal
output size and stays so by decision (one static binary, no cgo), and join_window_agg 70
against 55, a pipeline-fusion gap recorded in `docs/RIVALS.md` under "Eleventh
measurement". A twelfth, the next morning (`round` = 12, Postgres included), after the
remaining engine items (integer `to_date` kernel, shared-sort aggregate finish, page-parallel
column decode, fused window passes, parallel tail-page compression): aggregate_wide 169 against
Polars' 193 and DuckDB's 334, window_wide 139, scalar_wide 2,290, the EBCDIC single stage 557
ms (7.3x Spark's Cobrix stage), postgres_ingest 1,408 (level with DuckDB, ahead of Polars),
postgres_join_agg 189 (1.23x DuckDB, ahead of Polars); and the memory findings (peak RSS is
twice the live set at the default GOGC; the knobs and their costs) under "Twelfth measurement".

## 5. Per-engine tables

"rows/s" is input rows (5M; 500k for the scd2 merge phase) over the median. Peak RSS is
the whole process (from `rss.tsv`; for Spark the JVM's, sampled from outside). The
`min-max` cells are the three timed runs. The Go postgres_ingest single-reader row
carries one fast outlier (1,669 ms against 2,451 and 2,487) and is reported as measured;
it is not in the headline.

**Go engine**

| shape | median ms | min-max ms | rows/s (of input) | peak RSS MB | matches Go |
|---|---:|---:|---:|---:|---|
| scalar_wide | 2,843 | 2,843-2,848 | 1,758,706 | 5,508 | reference |
| scalar_extra | 3,595 | 3,573-3,613 | 1,390,821 | 4,557 | reference |
| filter_heavy | 118 | 112-119 | 42,372,881 | 847 | reference |
| window_wide | 196 | 194-202 | 25,510,204 | 1,815 | reference |
| aggregate_wide | 260 | 257-265 | 19,230,769 | 1,956 | reference |
| explode_agg | 126 | 122-129 | 39,682,540 | 1,158 | reference |
| join_window_agg | 100 | 98-105 | 50,000,000 | 687 | reference |
| everything | 430 | 410-432 | 11,627,907 | 3,073 | reference |
| quality_gate | 269 | 269-274 | 18,587,361 | 1,568 | reference |
| postgres_ingest (r1 reader) | 2,451 | 1,669-2,487 | 2,039,984 | 724 | reference |
| postgres_ingest (r8 readers) | 1,449 | 1,413-1,458 | 3,450,656 | 802 | reference |
| postgres_join_agg (r1 reader) | 333 | 330-334 | 15,015,015 | 275 | reference |
| postgres_join_agg (r8 readers) | 197 | 183-203 | 25,380,711 | 279 | reference |
| scd2_initial | 333 | 331-335 | 15,015,015 | 2,310 | reference |
| scd2_merge | 2,391 | 2,355-2,395 | 209,118 | 2,310 | reference |
| ebcdic_ingest, extract stage, default decode (artio-extract) | 2,020 | 2,010-2,020 | 2,475,248 | 130 | not gated alone |
| ebcdic_ingest, extract stage, 12-way decode (artio-extract) | 670 | 670-680 | 7,462,687 | 1,079 | not gated alone |
| ebcdic_ingest, engine stage, 1 input file | 3,163 | 3,153-3,179 | 1,580,778 | 3,014 | MATCH |
| ebcdic_ingest, engine stage, 12 input files | 3,399 | 3,367-3,445 | 1,471,021 | 2,794 | MATCH |
| ebcdic_ingest, extract + engine, default decode (sequential today) | 5,183 | extract 2020 + engine 3163 | 964,692 | 3,014 | MATCH |
| ebcdic_ingest, extract + engine, 12-way decode (sequential today) | 4,069 | extract 670 + engine 3399 | 1,228,803 | 2,794 | MATCH |

**Spark 4.2 (local[12])**

| shape | median ms | min-max ms | rows/s (of input) | peak RSS MB | matches Go |
|---|---:|---:|---:|---:|---|
| scalar_wide | 17,005 | 16,334-17,014 | 294,031 | 6,758 | MATCH |
| scalar_extra | 25,574 | 25,333-25,987 | 195,511 | 7,507 | MATCH |
| filter_heavy | 371 | 360-569 | 13,477,089 | 2,711 | MATCH |
| window_wide | 1,363 | 1,341-1,471 | 3,668,379 | 6,774 | MATCH |
| aggregate_wide | 2,272 | 2,230-2,395 | 2,200,704 | 5,340 | MATCH |
| explode_agg | 1,659 | 1,588-1,718 | 3,013,864 | 5,759 | MATCH |
| join_window_agg | 795 | 785-862 | 6,289,308 | 4,772 | MATCH |
| everything | 4,567 | 4,550-4,591 | 1,094,811 | 6,940 | MATCH |
| quality_gate | 1,382 | 1,371-1,498 | 3,617,945 | 4,098 | MATCH |
| postgres_ingest | 1,988 | 1,955-2,110 | 2,515,091 | 6,685 | MATCH |
| postgres_join_agg | 656 | 623-751 | 7,621,951 | 4,597 | MATCH |
| scd2_initial | 5,442 | 5,378-5,593 | 918,780 | 10,658 | MATCH |
| scd2_merge | 5,719 | 5,654-5,857 | 87,428 | 10,658 | MATCH |
| ebcdic_ingest (Cobrix, one stage) | 4,092 | 4,042-4,224 | 1,221,896 | 5,656 | MATCH |

**DuckDB 2.0.0**

| shape | median ms | min-max ms | rows/s (of input) | peak RSS MB | matches Go |
|---|---:|---:|---:|---:|---|
| scalar_wide | 5,231 | 5,147-5,884 | 955,840 | 13,910 | MATCH |
| scalar_extra | 8,207 | 8,034-8,709 | 609,236 | 14,264 | MATCH |
| filter_heavy | 91 | 90-94 | 54,945,055 | 278 | MATCH |
| window_wide | 171 | 169-181 | 29,239,766 | 668 | MATCH |
| aggregate_wide | 328 | 326-336 | 15,243,902 | 870 | MATCH |
| explode_agg | 143 | 142-145 | 34,965,035 | 795 | MATCH |
| join_window_agg | 88 | 87-90 | 56,818,182 | 854 | MATCH |
| everything | 547 | 545-560 | 9,140,768 | 2,391 | MATCH |
| quality_gate | 245 | 242-250 | 20,408,163 | 1,219 | MATCH |
| postgres_ingest | 1,410 | 1,403-1,424 | 3,546,099 | 537 | MATCH |
| postgres_join_agg | 157 | 149-176 | 31,847,134 | 264 | MATCH |
| ebcdic stand-in (step 2 over mainframeconv's Parquet) | 406 | 398-413 | 12,315,271 | 1,619 | reference |

**Polars 2.1.0**

| shape | median ms | min-max ms | rows/s (of input) | peak RSS MB | matches Go |
|---|---:|---:|---:|---:|---|
| scalar_wide | 3,890 | 3,470-4,276 | 1,285,347 | 10,520 | MATCH |
| filter_heavy | 84 | 82-84 | 59,523,810 | 925 | MATCH |
| window_wide | 526 | 509-532 | 9,505,703 | 1,631 | MATCH |
| aggregate_wide | 163 | 161-182 | 30,674,847 | 1,782 | MATCH |
| explode_agg | 103 | 102-106 | 48,543,689 | 789 | MATCH |
| join_window_agg | 52 | 52-53 | 96,153,846 | 657 | MATCH |
| quality_gate | 124 | 123-124 | 40,322,581 | 1,415 | MATCH |
| postgres_ingest | 1,469 | 1,450-1,495 | 3,403,676 | 2,199 | MATCH |
| postgres_join_agg | 237 | 237-244 | 21,097,046 | 372 | MATCH |
| ebcdic stand-in (step 2) | 264 | 255-270 | 18,939,394 | 3,680 | MATCH |

## 6. Correctness matrix

The two `match.tsv` files hold 42 comparisons (38 in `results`, 4 in `results-ebcdic7`;
engine by shape by output table, including the Go EBCDIC engine stage) and all 42 are
MATCH; there is no divergence. Three of the 38 are EBCDIC lines from the discarded first
pass of that shape, so the comparisons that stand number 39, and the four in
`results-ebcdic7` are the ones that count for ebcdic_ingest (5,000,000 by 18, against
Spark, DuckDB's and Polars' stand-in pipelines, and the Go engine stage). Per shape:
scalar_wide (51 columns; Polars 49, `s_md5` and `s_sha2` excluded), scalar_extra (84),
filter_heavy (106,210 rows), window_wide (803,141), aggregate_wide (1,391 groups),
explode_agg (16), join_window_agg (8), everything (56), quality_gate (4.75M clean and 250k
rejected, both tables), postgres_ingest, postgres_join_agg (276 groups) and scd2_merge
(5,350,000 versions, Spark only) all MATCH for every engine that ran them. Two things are
worth noting. The `approx_count_distinct` column of aggregate_wide is compared against the
exact count, because the Go engine's is exact and the others' estimators are not: Spark
mean error 3.0% (max 14.5%, 810 groups over 2%), DuckDB mean 2.05% (max 8.7%, 606 groups
over 2%), Polars mean 0.46% (max 1.9%, no group over 2%). And the quarantine's evidence
columns (`_dq_dataframe`, `_dq_failures`, `_dq_rejected_at`, `_dq_run_id`) are not in
DuckDB's and Polars' output, so for those two the `events_rejected` comparison excludes
them and compares the rejected rows' data columns only. The selection-pass routing, the
direct list and fixed-column decode, the parallel merge writers and the PySpark
`size(collect_set)` rewrite are therefore checked at 5M rows against three other engines,
on top of their own tests (the PySpark rewrite also against 19 of 19 differential
documents).

## 7. Per-shape commentary

**scalar_wide / scalar_extra.** The function library, 5M rows out. Go 2.8 s and 3.6 s;
DuckDB 5.2 s and 8.2 s, Polars 3.9 s on scalar_wide (it did not run scalar_extra), Spark
17.0 s and 25.6 s. Go is 0.54x and 0.44x of DuckDB and 0.73x of Polars on scalar_wide, so
on both shapes it is the fastest engine that ran. Much of Go's time here is the Iceberg
target: the zstd write without string dictionaries and the parallel writer pool; a
snappy-or-dictionary run of the shape alone was not made. Go holds 5.5 and 4.6 GB
against DuckDB's 13.9 and 14.3 GB and Polars' 10.5 GB.

**aggregate_wide.** Go 260 ms, DuckDB 328, Polars 163, Spark 2,272. Go is 0.79x
DuckDB and 1.60x Polars, with RSS 1,956 MB (DuckDB 870, Polars 1,782). Spark is still the
slowest engine on the shape (13.9x the fastest), and the Go and Spark outputs MATCH. What
shapes Spark's time is the PySpark engine's plan for this document: Spark's
`RewriteDistinctAggregates` would split `count(DISTINCT cust_id)` plus 21 other
aggregates into a customer-keyed first-level aggregate that carries every buffer,
including a HyperLogLog, through a 91-column shuffle. The engine instead computes the
distinct count as `size(collect_set)` beside the heavy aggregates and keeps one
aggregation node, one Exchange.

**explode_agg.** Go 126 ms, DuckDB 143, Polars 103, Spark 1,659. Go is 0.88x DuckDB and
1.22x Polars. The list column decodes directly into the frame and the generator expands as
a window over it with no per-element copy. RSS 1,158 MB against DuckDB's 795.

**everything.** Go 430 ms, DuckDB 547, Spark 4,567. Go is 0.79x DuckDB; Polars did
not run it. The shape chains the block, window, filters, join and 22-aggregate roll-up,
so it exercises the selection pass and the list decode together. Go's
3.1 GB against DuckDB's 2.4 GB is the memory gap on this shape.

**window_wide, join_window_agg.** Window: Go 196 ms, DuckDB 171, Polars 526, so
Go is 1.15x DuckDB and 2.7x ahead of Polars. join_window_agg: Go 100 ms, DuckDB 88,
Polars 52, Go 1.14x DuckDB and 1.92x Polars. join_window_agg's 1.92x to the fastest
(Polars, 52 ms) is the second-largest ratio to the fastest on any shape after
quality_gate (2.17x).

**filter_heavy (Go 118 ms against DuckDB 91 and Polars 84, 1.30x and 1.40x).** The
furthest shape from DuckDB. Routing every conjunct into the scan's selection pass means
the other columns decode only for the 2% of rows that survive, instead of for the 54% the
pushed filters keep. What remains, by the working diagnosis (this round did not profile
it), is the writer close and the scan floor: these lakes carry no Parquet page index, so
pages are decompressed regardless of how few rows survive. Go holds 847 MB against
DuckDB's 278 MB.

**quality_gate (Go 269 ms against DuckDB 245 and Polars 124, 1.10x and 2.17x).** The
gate streams; the Iceberg side is the zstd write without string dictionaries and the
parallel writer pool (the shape writes two Iceberg tables, clean and rejected, with the
`_dq_` evidence columns the other engines do not write). It is the shape that most
reflects the target kind, since DuckDB and Polars write Parquet.

**postgres_ingest, postgres_join_agg.** Ingest is at parity with DuckDB (Go 1,449 ms,
DuckDB 1,410, Polars 1,469, Spark 1,988; 1.03x). postgres_join_agg: Go 197 ms,
DuckDB 157, Polars 237, Spark 656, so Go is 1.25x DuckDB and ahead of Polars and Spark.
The single-reader case is 333 ms for the join and 2,451 ms for ingest (noisy, see above).

**ebcdic_ingest.** Go two-stage, 12-way decode: 4,069 ms (670 extract + 3,399 engine)
against Spark's 4,092 ms (Cobrix, one stage), a tie within 0.6%. The engine stage is
3,399 ms (12 input files) or 3,163 ms (one file) and is bound by the Iceberg write; a
codec-by-codec run of this stage alone was not made. The extract stage is 670 ms with the
12-way decode and 2,020 ms with the default. The default-decode total is 5,183
ms, 1.27x Spark. mainframeconv's decode on its own is 13.4 s single-threaded and 2.4 s
12-way, and the stand-in second step is 406 ms on DuckDB and 264 ms on Polars.

**scd2_initial, scd2_merge.** Both phases are well ahead of Spark. Initial: Go 333 ms
against Spark 5,442 (16.3x). Merge: Go 2,391 ms against Spark 5,719 (2.4x). The
first load is held in memory and written speculatively through the parallel writer pool,
and merge writes partition output straight to data files with one transaction committing
them. The cost is memory: Go's RSS on the shape is 2,310 MB, against Spark's 10,658 MB.

## 8. Peak memory

Peak RSS is in decimal MB (bytes over 10^6). Go holds less than DuckDB on the wide-output shapes and the join-heavy one: scalar_wide
5.5 GB against 13.9 GB (and Polars 10.5), scalar_extra 4.6 GB against 14.3 GB, and
join_window_agg 687 MB against 854 MB. It holds more on the shapes with small output or a
heavy aggregate: filter_heavy 847 against 278 MB, window_wide 1,815 against 668,
aggregate_wide 1,956 against 870, explode_agg 1,158 against 795, everything 3,073 against
2,391, quality_gate 1,568 against 1,219, and ingest 802 against 537 MB. The scd2 phases
hold 2,310 MB, from the in-memory first load. Against Polars Go is lower on scalar_wide, filter_heavy (847 against 925), postgres_ingest
(802 against 2,199) and postgres_join_agg, and higher on window_wide (1,815 against
1,631), aggregate_wide, explode_agg, join_window_agg (by 30 MB) and quality_gate. Spark's
peak is 2.7 to 10.7 GB throughout. For EBCDIC: extract x12 1,079
MB, engine stage 2,794 MB (3,014 MB for one input file), Spark 5,656 MB. Full per-engine
RSS is in `rss.tsv` of both result directories.

## 9. Spark: startup against operator

Session start is about 2.9 to 3.6 s on every shape (JVM, Iceberg extensions,
catalogs, first action); DuckDB's is 50 to 160 ms; Polars 60 to 130 ms; the Go
test binary has none. The first Spark run also pays class loading and codegen, which is
why the figures here are medians of the three timed runs after a warm-up. The
statement that follows from the tables: on the small-output shapes, 3 s or so of the
one-shot Spark cost is fixed overhead, but the operator gap after it is 4 to 16x
the fastest engine on the function, window, join and Postgres shapes; on the
5M-row-output shapes (scalar_wide, scalar_extra) Spark is 6.0x and 7.1x the fastest, which is Go.

## 10. Engine findings

None silently worked around.

1. **EBCDIC decoding lives in the extract stage, not in the engine (a product
   layout fact, not a bug).** `artio-etl run` on the single-stage
   `ebcdic_ingest.pipeline.json` answers `UNSUPPORTED_FEATURE ... source kind "file"`
   (`supportedSourceKinds` in `internal/runner/capability.go` is `jdbc`, `odbc`,
   `iceberg`, `cdc`) because in Artio `artio-extract` decodes the copybook-described
   file and the engine consumes its Parquet. The round measures that pipeline
   (`ebcdic_ingest_engine.pipeline.json` after `artio-extract unload`). Two
   consequences to know: the engine reads Parquet only through an Iceberg catalog, so
   the extract's output is registered as a table first; and the extract-to-engine
   hand-off is Parquet files today, not the stream Artio is designed around, so the
   two stage times add up in this measurement. The extract is not the bottleneck for
   mainframe files (670 ms on 12 cores, 2.0 s on one); the engine's Iceberg write path
   is (3.2 to 3.4 s for 5M rows by 18 columns).
   *Since this measurement:* the engine runs the single-stage document itself
   (`kind: file`, copybook layout, decoded in process through artio-decode; commits
   `02b66bb`, `82b88ed`), so the two stages no longer add; the harness runs it as
   `go-single` and its figures are recorded in `docs/RIVALS.md`.
2. **`runner.Options.Ctx` nil panics for an Iceberg target.** The field is
   documented "nil means context.Background", but `Run` hands it to iceberg-go
   (`table.newRollingDataWriter`), which panics `cannot create context from nil
   parent`. `artio-etl run` always sets it; a library caller does not. The
   harness sets `context.Background()`. *Fixed since this measurement* (commit
   `b049834`): `Run`, `Serve` and `CDCStatus` default a nil context.
3. **Partitioned Postgres reads (`SourceReaders` > 1) failed on every
   table until the schema-describe query in `internal/sources/jdbc.go` was
   fixed.** It built the query as
   `describe += whereOrAnd(hasWhere) + " false"`, giving `... FROM bench.eventsWHERE
   false` and `... IS NOT NULLAND false`: `READ_FAILED: database operation failed`.
   The fix is one space (`describe += " " + whereOrAnd(hasWhere) + " false"`); no test
   was added.
4. **A dead letter declared `format: iceberg, catalog: out` (what the shared
   schema requires and the PySpark engine needs) is not written as an Iceberg
   table by the Go engine.** It lands as a CSV file named
   `part-<n>-00001.iceberg` under `--warehouse`. For the Go run the harness drops
   the two fields (`R5M_GO_DEADLETTER_AS_FILES`), which makes it land as Parquet;
   this is the only difference between the documents the two engines ran, and
   `scripts/engine_diff.py` does the same. *Fixed since this measurement* (commit
   `1415697`): an iceberg dead letter is appended to the named catalog's table
   through both gate paths, and the harness workaround is gone.
5. **The PySpark engine's Cobrix reader compares declared columns to Cobrix's
   output names exactly, and Cobrix upper-cases the copybook's names.** A column
   declared `txn_id` fails with `COLUMN_NOT_FOUND: Column 'txn_id' is declared
   but was not found in 'df_txn'`; the document declares `TXN_ID` and aliases it.
   `examples/customer_dim_load.pipeline.json` declares lower-case names against
   an EBCDIC source and is probably affected.


## 11. Caveats

- One machine, one data distribution, five million rows; the generated data is
  highly compressible (the lake is 115 MB for 5M rows).
- Run-to-run variance on scalar_wide is large for DuckDB (three timed runs of 5,147 to
  5,884 ms) and Polars (3,470 to 4,276 ms).
- Postgres sits in a 4-vCPU VM behind a port forward; the three reading engines
  hit the same ceiling and the result says little about a real network.
- Spark was not given an executor tuning exercise; shuffle partitions 24 and
  adaptive execution are the only choices.
- The scd2 comparison for Spark requires its target table to exist; it was created
  before the timed run. Go creates its own.
- The Go EBCDIC figure is two stages run back to back, each timed in its own process
  (stage one by `/usr/bin/time -l` around `artio-extract`, stage two by the in-process
  runner), with the table registration between them untimed. Each is one warm-up and
  three timed runs, median reported, all engines in one session. The streamed hand-off
  Artio is designed around is not built, so no streamed wall time was measured. The
  DuckDB and Polars EBCDIC cells use a different decoder (`mainframeconv`) and are
  stand-ins.
- Peak RSS for Spark is the JVM's with a 12g heap ceiling.

## 12. Conclusions

On one box at 5M rows, with the same pipeline documents, the Go engine is faster than
DuckDB on five of the eleven shapes both ran (scalar_wide, scalar_extra, aggregate_wide,
explode_agg, everything), level on postgres_ingest, and within 1.3x on the other five
(filter_heavy 1.30x, postgres_join_agg 1.25x, window_wide 1.15x, join_window_agg 1.14x,
quality_gate 1.10x); there is no shape where it is further than 1.30x behind. Against
Polars, the fastest engine on most of what it ran, Go is ahead on scalar_wide,
window_wide and postgres_join_agg, level on postgres_ingest, and 1.2 to 2.2x behind on
filter_heavy, aggregate_wide, explode_agg, join_window_agg and quality_gate. Go is the
fastest engine on both Iceberg write-heavy function shapes, on everything, and on both
scd2 phases (16x and 2.4x ahead of Spark, the only other engine that plays there); on the
EBCDIC pipeline Go's two stages (4,069 ms) are a tie with Spark's one (4,092 ms). Spark in
local mode is the slowest engine on every query shape and pays about 2.9 to 3.6 s of
session start before it begins; its aggregate_wide is 2.3 s because the PySpark engine
plans count(DISTINCT) beside heavy aggregates as `size(collect_set)`.

What is left. First, filter_heavy: the writer close and the scan floor, with no Parquet
page index in the lakes the writer produces, so pages are decompressed anyway (the working
diagnosis; not profiled in this round). Second, join_window_agg, where Go is 1.14x
DuckDB and 1.92x Polars. Third, memory on the
small-output shapes: Go holds 1.5 to 3.0x DuckDB's footprint on filter_heavy, window_wide,
aggregate_wide, explode_agg and the ingest shapes, and the scd2 phases hold 2.3 GB.
Fourth, the fork upgrade is covered by unit and merge-path tests but not by live checks
against Unity and Hive catalogs, which remain to be run. The streamed extract-to-engine
hand-off for EBCDIC (today's total is the two stages added) and the Go bugs of section 10
also remain open.

## 13. Reproducing


    scripts/rivals5m_run.sh prep     # lake, scd2 inputs, EBCDIC file, jars, Postgres container
    scripts/rivals5m_run.sh run      # rebuilds the Go binaries, then all shapes; SHAPES="..." for some
    scripts/rivals5m_run.sh run --artio-extract /path/to/artio-extract   # adds the EBCDIC extract+engine pipeline (or ARTIO_EXTRACT=...; skipped with a message when absent)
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
[ebcdic_ingest_engine](../bench/rivals5m/docs/ebcdic_ingest_engine.pipeline.json) (the Go engine stage over artio-extract's Parquet),
[postgres_ingest](../bench/rivals5m/docs/postgres_ingest.pipeline.json),
[postgres_join_agg](../bench/rivals5m/docs/postgres_join_agg.pipeline.json),
[scd2_initial](../bench/rivals5m/docs/scd2_initial.pipeline.json),
[scd2_merge](../bench/rivals5m/docs/scd2_merge.pipeline.json).

## 14. Earlier measurements

Earlier measurements of this round (the fifth and sixth) and the narrative of what changed between them are kept for internal reference in `docs/COMPARISON-20261104-history.md`. Their raw rows are in `docs/rivals-5m-20261104.tsv` with `round` = 5 or 6. The measurements made after this one (the eighth, ninth and tenth against DuckDB and the eleventh against Polars and DuckDB, all on 2026-11-05) are recorded in `docs/RIVALS.md` under the fifth round, with their rows at `round` = 8 to 12.
