# Four engines at five million rows, 4 November 2026

*This is the reference copy of the document as it accumulated across the fifth, sixth and seventh measurements, kept for internal reference. The published version is `docs/COMPARISON-20261104.md`.*

## Seventh measurement (2026-11-05): after the third parity wave

**This section supersedes the sixth-round headline and per-engine tables below (the
sixth measurement), which in turn superseded the fifth. The sixth measurement and
sections 1 to 12 are kept as history: they are what the round said before this wave.**
The commentary in section 7, the sixth-round commentary and the sixth-round conclusions
describe earlier standings; the seventh-round commentary and conclusions are in this
section.

**What was run.** The whole round once more, same hardware, shapes, documents,
versions and harness as sections 1 to 3: one process per shape and engine, `REPS=4` (the
first run is the warm-up), the median of the last three timed runs, all four engines in
the same session, on an idle machine, with every Go binary (the engine and
`snook-extract`) built from HEAD. An earlier pass of this round used stale binaries and
was discarded; the run script now rebuilds on every run. The EBCDIC shape was re-run on its
own after the `snook-extract` binary had to be rebuilt, so its figures come from a second
result directory. Raw results: `/tmp/rivals5m/results` (13 shapes: `go.tsv`, `spark.tsv`,
`duckdb.tsv`, `polars.tsv`, `rss.tsv`, `match.tsv`, `compare.log`, per-run logs) and
`/tmp/rivals5m/results-ebcdic7` (the EBCDIC shape); the sixth-round raw results are
preserved in `/tmp/rivals5m/round6/results`. The EBCDIC lines of the first directory
come from the discarded first pass of that shape and are not used; the second directory is
the one that stands. Evidence: `docs/rivals-5m-20261104.tsv`, rows with `round` = 7 (the
EBCDIC rows keep the `decoder` marker `new`). Peak RSS in this document and in the TSV is
in decimal MB (bytes over 10^6), as in the earlier rounds. The Go engine is HEAD after the
four commits listed under "What changed" below.

### Headline, seventh measurement: median ms, ratio to the fastest

Go's postgres cells are 8 readers. Bold is the fastest engine that matched; the
parenthesised ratios in the Spark, DuckDB and Polars columns are against that fastest.
"Go vs DuckDB" is Go's median over DuckDB's (below 1 means Go is faster); "Go vs fastest"
is against the fastest of the four. "Go, sixth" is the Go figure from the sixth
measurement's headline, now superseded.

| shape | Go, sixth | Go, now | Go vs DuckDB | Go vs fastest | Spark | DuckDB | Polars |
|---|---:|---:|---:|---:|---:|---:|---:|
| scalar_wide | 4,645 | **2,843** | 0.54x | 1.00x | 17,005 (6.0x) | 5,231 (1.8x) | 3,890 (1.4x) |
| scalar_extra | 5,508 | **3,595** | 0.44x | 1.00x | 25,574 (7.1x) | 8,207 (2.3x) | n/a |
| filter_heavy | 147 | 118 | 1.30x | 1.40x | 371 (4.4x) | 91 (1.1x) | **84 (1.0x)** |
| window_wide | 203 | 196 | 1.15x | 1.15x | 1,363 (8.0x) | **171 (1.0x)** | 526 (3.1x) |
| aggregate_wide | 285 | 260 | 0.79x | 1.60x | 2,272 (13.9x) | 328 (2.0x) | **163 (1.0x)** |
| explode_agg | 195 | 126 | 0.88x | 1.22x | 1,659 (16.1x) | 143 (1.4x) | **103 (1.0x)** |
| join_window_agg | 103 | 100 | 1.14x | 1.92x | 795 (15.3x) | 88 (1.7x) | **52 (1.0x)** |
| everything | 464 | **430** | 0.79x | 1.00x | 4,567 (10.6x) | 547 (1.3x) | n/a |
| quality_gate | 360 | 269 | 1.10x | 2.17x | 1,382 (11.1x) | 245 (2.0x) | **124 (1.0x)** |
| postgres_ingest | 1,435 | 1,449 | 1.03x | 1.03x | 1,988 (1.4x) | **1,410 (1.0x)** | 1,469 (1.0x) |
| postgres_join_agg | 193 | 197 | 1.25x | 1.25x | 656 (4.2x) | **157 (1.0x)** | 237 (1.5x) |
| scd2_initial | 6,079 | **333** | n/a | 1.00x | 5,442 (16.3x) | n/a | n/a |
| scd2_merge | 7,408 | **2,391** | n/a | 1.00x | 5,719 (2.4x) | n/a | n/a |

For ebcdic_ingest the Go cell is the two-stage pipeline (snook-extract, then the engine;
the hand-off is Parquet files, so the stages add): **extract 670 ms + engine 3,399 ms =
4,069 ms sequential with the 12-way decode (sixth: 690 + 3,864 = 4,554)**, and extract
2,020 ms + engine 3,163 ms = 5,183 ms with the default decode (sixth: 2,020 + 3,526 =
5,546). Spark's one Cobrix stage is 4,092 ms (sixth: 4,618), so Go's 12-way total is
0.6% under it, a tie at this noise level, and the default-decode total is 1.27x Spark.
DuckDB and Polars have no EBCDIC reader. The sixth measurement's table was Go 4,554
against Spark 4,618, so both moved down together; the Go engine stage, which writes the
Iceberg target, fell by 465 ms.

**Reading the table.** Fastest per row: Go 5 (scalar_wide, scalar_extra, everything,
and both scd2 phases; on scalar_extra and everything Polars did not run, so there the
comparison is with DuckDB only), Polars 5 of the 9 it ran (filter_heavy, aggregate_wide,
explode_agg, join_window_agg, quality_gate), DuckDB 3 (window_wide, postgres_ingest,
postgres_join_agg), and a tie on ebcdic_ingest. Against DuckDB, Go is now faster on five
shapes (scalar_wide 0.54x, scalar_extra 0.44x, aggregate_wide 0.79x, explode_agg 0.88x,
everything 0.79x), level on postgres_ingest (1.03x), and within 1.3x on the other five:
filter_heavy 1.30x (the furthest), postgres_join_agg 1.25x, window_wide 1.15x,
join_window_agg 1.14x and quality_gate 1.10x. In the sixth measurement Go was ahead on four,
level on one and 1.15 to 1.65x behind on the rest; in the fifth round it was ahead on none.
Against Polars, Go is now ahead on scalar_wide (2,843 against 3,890, 0.73x; it was 1.23x
behind), window_wide (196 against 526) and postgres_join_agg (197 against 237), level on
postgres_ingest (1,449 against 1,469), and behind on filter_heavy 1.40x, aggregate_wide
1.60x, explode_agg 1.22x, join_window_agg 1.92x and quality_gate 2.17x (was 3.0x). Spark is
the slowest engine on every query shape (1.4x the best on postgres_ingest, 4 to 16x on the
function, window, join and Postgres shapes), and its aggregate_wide outlier is gone: 2.3 s
against 33.5 s, 13.9x the fastest instead of 196x.

### Per-engine tables, seventh measurement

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
| ebcdic_ingest, extract stage, default decode (snook-extract) | 2,020 | 2,010-2,020 | 2,475,248 | 130 | not gated alone |
| ebcdic_ingest, extract stage, 12-way decode (snook-extract) | 670 | 670-680 | 7,462,687 | 1,079 | not gated alone |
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

### Correctness matrix, seventh measurement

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
as before. The `approx_count_distinct` column of aggregate_wide is compared against the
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

### What changed: the four commits of the third parity wave

**sources, predicate, runner: every conjunct in the scan's selection pass; lists and
fixed columns decoded direct.** The seven conjuncts a passthrough join carried (LIKE,
RLIKE, IN, BETWEEN, CASE, IS DISTINCT FROM, arithmetic) used to run in the join node
after the scan had decoded every column for the 54% of rows the pushed filters kept.
Conjuncts that cannot be rendered as source text are now compiled and handed to the fast
Iceberg reader, which evaluates the whole block filter in its selection pass in cost
order on the columns it references, so late materialisation decodes the other columns
for the 2% that survive. Routing is refused for a block with a gate, limit, window,
alias or computed column; other sources are unchanged. A raising conjunct raises the same
typed error; a cheaper conjunct ahead of it may spare rows, as Spark allows. Selection
loops are specialised per operator with pooled masks. `list<string>` decodes straight
into offsets and the shared text buffer, the generator expands as a window over the
element column with no per-element copy, and int64, double and timestamp columns decode
into the frame's storage one goroutine per column, so the Arrow record reader is not
needed when every column decodes direct. The commit's own numbers at 5M: explode_agg 189
to 129 ms (DuckDB 141), filter_heavy 140 to 127 (90), everything 497 to 443 (543).

**targets: merge and scd2 through the parallel writers; zstd without string
dictionaries; six writers.** Merge used to write every data file through iceberg-go's
single rolling writer and spill its partitions to disk first. Merge workers now write
partition output straight to data files through the parallel writer pool and one
transaction commits them: equality delete, row delta, then `AddFiles` for merge-on-read
or `ReplaceDataFiles` for copy-on-write, with the ordering argument and every snapshot and
table property kept. The open-row scan and the copy-on-write rewrite read through the
fast reader with deletes applied, which also avoids iceberg-go's rewrite reading a file
without its delete files (fixed upstream in 1df76d8, after v0.7.0). A first load is held
in memory up to 1 GiB and written speculatively; key splitting is batched; the CDC sink's
appends take the same pool. Under zstd the string dictionary is off, which was faster and
smaller on every shape measured (scalar_wide 1,016 to 700 ms, 107.6 to 89.5 MB in the
commit). The default writer count for Iceberg targets is half the cores capped at eight;
other targets keep one file. An early first row group was measured and not adopted. The
commit's own numbers at 5M: scd2 initial 6,267 to 513 ms, merge 7,648 to 2,580 (Spark
5,928); every version identical to the old path, and the CDC `kill -9` smoke passes.
This is the commit the sixth measurement said was missing: "merge and scd2 writes keep
iceberg-go's writer by design" no longer holds.

**pyspark: count(DISTINCT) beside heavy aggregates as the size of a collected set.**
This one changes the Spark column, not the Go column. Spark's `RewriteDistinctAggregates`
turned one grouped node with `count(DISTINCT cust_id)` and 21 other aggregates into a
first-level aggregate keyed by customer that carried every other aggregate's buffer,
including a 52-long HyperLogLog, through a 91-column shuffle: 33.5 s at 5M. When a
distinct count sits beside aggregates outside the cheap-buffer list it is now computed
as `size(collect_set)`, nullable structs for several columns, so the node stays one
aggregation; beside cheap aggregates Spark's own plan is kept. HAVING is unchanged. 19 of
19 differential documents still match, and a test asserts one Exchange and no Expand or
collect in the plan. The commit's warm 5M figure was about 2.6 s.

**build: iceberg-go fork at v0.7.0; the fallback merge path keeps deleted rows deleted.**
`go.mod` and `go.sum` re-resolved against the vendored fork at v0.7.0 with the
copy-on-write delete fix (arrow-go v18.6.0 to v18.8.0). A merge test drives the iceberg-go
fallback path through a merge-on-read merge and then a copy-on-write merge and asserts
the deleted row stays gone; it failed on the old fork and passes now. The compaction race
test no longer depends on timing: a nil-in-production `beforeCommit` hook holds the
compactor until the sink has committed a delete the rewrite did not read, so the conflict
and the validator's catch are forced; with the validation switched off the test fails as
it should. A correctness and dependency change; it was not benchmarked and no figure in
this round is attributed to it.

### Per-shape commentary, seventh measurement

**scalar_wide / scalar_extra.** The function library, 5M rows out. Go 2.8 s and 3.6 s,
down from 4.6 s and 5.5 s (and from 9.7 s and 11.2 s in the fifth round); DuckDB 5.2 s and
8.2 s, Polars 3.9 s on scalar_wide (it did not run scalar_extra), Spark 17.0 s and 25.6 s.
Go was already ahead of DuckDB; it is now 0.54x and 0.44x, and it has passed Polars on
scalar_wide (0.73x, where the sixth measurement had it 1.23x behind), so on both shapes
it is the fastest engine that ran. The gain follows the Iceberg target: the zstd write
without string dictionaries and the wider writer pool (the commit measured scalar_wide's
write alone at 1,016 to 700 ms at 1M), since the scalar kernels did not change in this
wave; a snappy-or-dictionary run of the shape alone was not made. Go holds 5.5 and 4.6 GB
against DuckDB's 13.9 and 14.3 GB and Polars' 10.5 GB.

**aggregate_wide.** Go 260 ms (285), DuckDB 328, Polars 163, Spark 2,272. Go is 0.79x
DuckDB and 1.60x Polars, with RSS down from 2,362 to 1,956 MB (DuckDB 870, Polars 1,782).
Spark's outlier is gone: 33,501 ms in the sixth measurement, 2,272 now, 14.7x faster. It
was never Spark's engine; it was the PySpark engine's own plan for this document.
Spark's `RewriteDistinctAggregates` split `count(DISTINCT cust_id)` plus 21 other
aggregates into a customer-keyed first-level aggregate that carried every buffer,
including a HyperLogLog, through a 91-column shuffle. The new rewrite computes the
distinct count as `size(collect_set)` beside the heavy aggregates and keeps one
aggregation node, one Exchange. Spark is still the slowest engine on the shape (13.9x
the fastest), and the Go and Spark outputs still MATCH.

**explode_agg.** Go 126 ms (195), DuckDB 143, Polars 103, Spark 1,659. Go moved from 1.37x
behind DuckDB to 0.88x, ahead, and is 1.22x Polars (was 1.9x). The list column now decodes
directly into the frame and the generator expands as a window over it with no per-element
copy, which is the floor the sixth measurement named ("the generator has to materialise
the exploded rows"); the commit measured 189 to 129 ms. RSS 1,158 MB against DuckDB's 795.

**everything.** Go 430 ms (464), DuckDB 547, Spark 4,567. Go is 0.79x DuckDB; Polars did
not run it. The shape chains the block, window, filters, join and 22-aggregate roll-up,
so it collects the selection-pass and list-decode gains (the commit: 497 to 443 ms). Go's
3.1 GB against DuckDB's 2.4 GB is the remaining memory gap, down from 3.6 GB.

**window_wide, join_window_agg.** Window: Go 196 ms (203), DuckDB 171, Polars 526, so
Go is 1.15x DuckDB and 2.7x ahead of Polars. join_window_agg: Go 100 ms (103), DuckDB 88,
Polars 52, Go 1.14x DuckDB and 1.92x Polars. Neither moved beyond noise in this wave;
join_window_agg's 1.92x to the fastest (Polars, 52 ms) is the second-largest ratio to the
fastest on any shape after quality_gate (2.17x), and the window partition cost named in the
fifth round was not touched.

**filter_heavy (Go 118 ms against DuckDB 91 and Polars 84, 1.30x and 1.40x).** From
147 ms and 1.65x to the furthest remaining shape against DuckDB. Routing every conjunct
into the scan's selection pass means the other columns now decode only for the 2% of rows
that survive, instead of for the 54% the pushed filters kept. What is left, by the working
diagnosis (this round did not profile it), is the writer close and the scan floor: these
lakes carry no Parquet page index, so pages are decompressed regardless of how few rows
survive. Go holds 847 MB against DuckDB's 278 MB.

**quality_gate (Go 269 ms against DuckDB 245 and Polars 124, 1.10x and 2.17x).** From 360
ms and 1.42x. The gate streams (sixth measurement); what the wave changed under it is the
Iceberg side, the zstd write without string dictionaries and the wider writer count (the
shape writes two Iceberg tables, clean and rejected, with the `_dq_` evidence columns the
other engines do not write). Which of those moved it was not isolated. It remains the shape
that most reflects the target kind, since DuckDB and Polars write Parquet.

**postgres_ingest, postgres_join_agg.** Ingest is at parity with DuckDB (Go 1,449 ms,
DuckDB 1,410, Polars 1,469, Spark 1,988; 1.03x). postgres_join_agg: Go 197 ms (193),
DuckDB 157, Polars 237, Spark 656, so Go is 1.25x DuckDB and ahead of Polars and Spark.
Neither changed beyond noise; nothing in the wave touches the Postgres path. The
single-reader case is 333 ms for the join and 2,451 ms for ingest (noisy, see above).

**ebcdic_ingest.** Go two-stage, 12-way decode: 4,069 ms (670 extract + 3,399 engine)
against Spark's 4,092 ms (Cobrix, one stage), a tie within 0.6%. The extract stage is
unchanged (670 and 2,020 ms against 690 and 2,020); the engine stage fell from 3,864 to
3,399 ms (12 input files) and from 3,526 to 3,163 ms (one file), which reverses the
sixth measurement's finding that zstd made this stage slower: the sixth reading was that
the stage is bound by the Iceberg write and paid zstd's encode time, and dropping the
string dictionary under zstd plus the wider writer pool lines up with the recovery (a
codec-by-codec run of this stage alone was not made). The default-decode total is 5,183
ms, 1.27x Spark. mainframeconv's decode on its own is 13.4 s single-threaded and 2.4 s
12-way, and the stand-in second step is 406 ms on DuckDB and 264 ms on Polars.

**scd2_initial, scd2_merge.** The two phases that were behind Spark are now well ahead.
Initial: Go 333 ms against Spark 5,442 (16.3x; sixth: 6,079 against 5,148, Go 1.18x
behind). Merge: Go 2,391 ms against Spark 5,719 (2.4x; sixth: 7,408 against 5,928, 1.25x
behind). This is the parallel-writer commit: the first load is held in memory and written
speculatively through the pool, and merge writes partition output straight to data files
with one transaction committing them. The cost is memory: Go's RSS on the shape rose from
863 to 2,310 MB, against Spark's 10,658 MB.

### Peak memory, seventh measurement

Go holds less than DuckDB on the wide-output shapes and the join-heavy one: scalar_wide
5.5 GB against 13.9 GB (and Polars 10.5), scalar_extra 4.6 GB against 14.3 GB, and
join_window_agg 687 MB against 854 MB. It holds more on the shapes with small output or a
heavy aggregate: filter_heavy 847 against 278 MB, window_wide 1,815 against 668,
aggregate_wide 1,956 against 870, explode_agg 1,158 against 795, everything 3,073 against
2,391, quality_gate 1,568 against 1,219, and ingest 802 against 537 MB. Against the
sixth measurement Go's footprint fell on scalar_extra (5,843 to 4,557), filter_heavy
(1,006 to 847), aggregate_wide (2,362 to 1,956), explode_agg (1,406 to 1,158), everything
(3,608 to 3,073) and was flat elsewhere, except scd2 (863 to 2,310 MB, from the in-memory
first load). Against Polars Go is lower on scalar_wide, filter_heavy (847 against 925), postgres_ingest
(802 against 2,199) and postgres_join_agg, and higher on window_wide (1,815 against
1,631), aggregate_wide, explode_agg, join_window_agg (by 30 MB) and quality_gate. Spark's
peak is 2.7 to 10.7 GB throughout. For EBCDIC: extract x12 1,079
MB, engine stage 2,794 MB (3,014 MB for one input file), Spark 5,656 MB. Full per-engine
RSS is in `rss.tsv` of both result directories.

### Conclusions, seventh measurement

On one box at 5M rows, with the same pipeline documents, the Go engine is now faster than
DuckDB on five of the eleven shapes both ran (scalar_wide, scalar_extra, aggregate_wide,
explode_agg, everything), level on postgres_ingest, and within 1.3x on the other five
(filter_heavy 1.30x, postgres_join_agg 1.25x, window_wide 1.15x, join_window_agg 1.14x,
quality_gate 1.10x); there is no shape where it is further than 1.30x behind. In the sixth
measurement the worst was 1.65x, in the fifth 4.0x. Against Polars, the fastest engine on
most of what it ran, Go is now ahead on scalar_wide, window_wide and postgres_join_agg, level
on postgres_ingest, and 1.2 to 2.2x behind on filter_heavy, aggregate_wide, explode_agg,
join_window_agg and quality_gate. Go is the fastest engine on both Iceberg write-heavy
function shapes, on everything, and on both scd2 phases (16x and 2.4x ahead of Spark, the
only other engine that plays there); on the EBCDIC pipeline Go's two stages (4,069 ms) are a
tie with Spark's one (4,092 ms). Spark in local mode is the slowest engine on every query
shape and pays about 2.9 to 3.6 s of session start before it begins; its aggregate_wide
outlier is gone (33.5 s to 2.3 s) because the PySpark engine's plan for count(DISTINCT)
beside heavy aggregates was rewritten, not because Spark got faster.

What is left. First, filter_heavy: the writer close and the scan floor, with no Parquet
page index in the lakes the writer produces, so pages are decompressed anyway (the working
diagnosis; not re-profiled in this round). Second, join_window_agg, where Go is 1.14x
DuckDB and 1.92x Polars and it moved little in the last two waves (109, 103, 100 ms). Third, memory on the
small-output shapes: Go holds 1.5 to 3.0x DuckDB's footprint on filter_heavy, window_wide,
aggregate_wide, explode_agg and the ingest shapes, and the scd2 phases now hold 2.3 GB.
Fourth, the fork upgrade is covered by unit and merge-path tests but not by live checks
against Unity and Hive catalogs, which remain to be run. The streamed extract-to-engine
hand-off for EBCDIC (today's total is the two stages added) and the Go bugs of section 9
are as before.

## Sixth measurement (2026-11-04, night): after the parity phase (superseded by the seventh measurement above)

**Superseded: the seventh measurement above carries the current headline, tables and conclusions; this section is kept as history.**
When written it superseded the fifth-round headline (section 4) and the fifth-round
per-engine tables (section 5). Sections 1 to 12 below are kept as history: they are
what the round said before the parity phase. The commentary in section 7 and the
conclusions in section 11 describe the fifth-round standing; the sixth-round
commentary and conclusions are in this section.

**What was run.** The whole round again, sequentially, on a quiet machine, same
hardware, shapes, documents, versions and harness as sections 1 to 3: one process per
shape and engine, `REPS=4` (the first run is the warm-up), the median of the last three
timed runs, all four engines in the same session, and the new `snook-extract` binary for
the EBCDIC extract stage. Raw results: `/tmp/rivals5m/results` (`go.tsv`, `spark.tsv`,
`duckdb.tsv`, `polars.tsv`, `rss.tsv`, `match.tsv`, `compare.log`, per-run logs); the
fifth-round raw results are preserved in `/tmp/rivals5m/round5/results`. Evidence:
`docs/rivals-5m-20261104.tsv`, whose rows now carry a `round` column (5 or 6; the
`decoder` column is unchanged, and the EBCDIC rows of the sixth round are marked `new`).
The Go engine is the working tree after the five parity commits listed under "What
changed" below.

### Headline, sixth measurement: median ms, ratio to the fastest

Go's postgres cells are 8 readers. Bold is the fastest engine that matched; the
parenthesised ratios in the Spark, DuckDB and Polars columns are against that fastest.
"Go vs DuckDB" is Go's median over DuckDB's (below 1 means Go is faster); "Go vs
fastest" is against the fastest of the four. The "fifth round" column is the Go
figure from the headline in section 4 (postgres_join_agg: 478; the fifth round's
pgpath re-measure of it was 216).

| shape | Go, fifth round | Go, now | Go vs DuckDB | Go vs fastest | Spark | DuckDB | Polars |
|---|---:|---:|---:|---:|---:|---:|---:|
| scalar_wide | 9,731 | 4,645 | 0.75x | 1.23x | 16,910 (4.5x) | 6,167 (1.6x) | **3,773 (1.0x)** |
| scalar_extra | 11,234 | **5,508** | 0.58x | 1.00x | 24,794 (4.5x) | 9,419 (1.7x) | n/a |
| filter_heavy | 176 | 147 | 1.65x | 1.81x | 374 (4.6x) | 89 (1.1x) | **81 (1.0x)** |
| window_wide | 383 | 203 | 1.15x | 1.15x | 1,276 (7.2x) | **176 (1.0x)** | 531 (3.0x) |
| aggregate_wide | 370 | 285 | 0.85x | 1.67x | 33,501 (195.9x) | 334 (2.0x) | **171 (1.0x)** |
| explode_agg | 286 | 195 | 1.37x | 1.93x | 1,657 (16.4x) | 142 (1.4x) | **101 (1.0x)** |
| join_window_agg | 109 | 103 | 1.16x | 1.91x | 769 (14.2x) | 89 (1.6x) | **54 (1.0x)** |
| everything | 709 | **464** | 0.86x | 1.00x | 4,611 (9.9x) | 539 (1.2x) | n/a |
| quality_gate | 976 | 360 | 1.42x | 3.00x | 1,353 (11.3x) | 254 (2.1x) | **120 (1.0x)** |
| postgres_ingest | 1,427 | 1,435 | 1.01x | 1.01x | 1,932 (1.4x) | **1,418 (1.0x)** | 1,504 (1.1x) |
| postgres_join_agg | 478 | 193 | 1.25x | 1.25x | 654 (4.2x) | **154 (1.0x)** | 232 (1.5x) |
| scd2_initial | 6,242 | 6,079 | n/a | 1.18x | **5,148 (1.0x)** | n/a | n/a |
| scd2_merge | 7,617 | 7,408 | n/a | 1.25x | **5,928 (1.0x)** | n/a | n/a |

For ebcdic_ingest the Go cell is the two-stage pipeline (snook-extract, then the
engine; the hand-off is Parquet files, so the stages add): **extract 690 ms + engine
3,864 ms = 4,554 ms sequential with the 12-way decode (fifth round: 670 + 3,661 = 4,331)**,
and extract 2,020 ms + engine 3,526 ms = 5,546 ms with the default decode (fifth round:
2,040 + 3,208 = 5,248). Spark's one Cobrix stage is 4,618 ms (4,370 ms in the fifth-round
session), so Go's 12-way total is 1.4% under it, a tie at this noise level, and the
default-decode total is 1.2x Spark. DuckDB and Polars have no EBCDIC reader. The quality_gate
Go cell has one slow timed run (833 ms against 357 and 360; the median is the middle
value) and is reported as measured.

**Reading the table.** Fastest per row: Polars 6 of the 9 it ran (scalar_wide, filter_heavy,
aggregate_wide, explode_agg, join_window_agg, quality_gate), DuckDB 2 (window_wide,
postgres_join_agg) plus a tie on postgres_ingest (1,418 against Go's 1,435, 1.2%), Go 2
(scalar_extra and everything, where Polars did not run, so on those two Go is faster than
DuckDB, the only other engine), Spark 2 (both scd2 phases) and a tie on ebcdic_ingest.
Against DuckDB, Go is now faster on four shapes (scalar_wide 0.75x, scalar_extra 0.58x,
aggregate_wide 0.85x, everything 0.86x), within 1.25x on four more (window_wide 1.15x,
join_window_agg 1.16x, postgres_join_agg 1.25x, and postgres_ingest at parity, 1.01x),
and behind on three: filter_heavy 1.65x, explode_agg 1.37x and quality_gate 1.42x. In
the fifth round the same eleven ratios ran from 1.0x to 4.0x, with Go ahead on none.
Against Polars, Go is now 1.23x on scalar_wide (was 2.7x), 1.7x on aggregate_wide, 1.9x on
explode_agg and join_window_agg, 1.8x on filter_heavy, 3.0x on quality_gate (was 8.0x) and
ahead on window_wide (203 against 531). Spark is unchanged within noise and is the slowest
engine on all eleven query shapes (1.4x the best on postgres_ingest, 4 to 16x on the
function, window, join and Postgres shapes, 196x on aggregate_wide).

### Per-engine tables, sixth measurement

"rows/s" is input rows (5M; 500k for the scd2 merge phase) over the median. Peak RSS is
the whole process (from `rss.tsv`; for Spark the JVM's, sampled from outside). The
`min-max` cells are the three timed runs.

**Go engine**

| shape | median ms | min-max ms | rows/s (of input) | peak RSS MB | matches Go |
|---|---:|---:|---:|---:|---|
| scalar_wide | 4,645 | 4,554-4,651 | 1,076,426 | 5,325 | reference |
| scalar_extra | 5,508 | 5,429-5,543 | 907,771 | 5,843 | reference |
| filter_heavy | 147 | 139-152 | 34,013,605 | 1,006 | reference |
| window_wide | 203 | 203-204 | 24,630,542 | 1,926 | reference |
| aggregate_wide | 285 | 283-291 | 17,543,860 | 2,362 | reference |
| explode_agg | 195 | 184-197 | 25,641,026 | 1,406 | reference |
| join_window_agg | 103 | 102-104 | 48,543,689 | 686 | reference |
| everything | 464 | 448-484 | 10,775,862 | 3,608 | reference |
| quality_gate | 360 | 357-833 | 13,888,889 | 1,606 | reference |
| postgres_ingest (r8 readers) | 1,435 | 1,430-1,482 | 3,484,321 | 795 | reference |
| postgres_join_agg (r8 readers) | 193 | 181-195 | 25,906,736 | 284 | reference |
| scd2_initial | 6,079 | 6,021-6,286 | 822,504 | 863 | reference |
| scd2_merge | 7,408 | 7,367-7,432 | 67,495 | 863 | reference |
| ebcdic_ingest, extract stage, default decode (snook-extract) | 2,020 | 2,010-2,020 | 2,475,248 | 126 | not gated alone |
| ebcdic_ingest, extract stage, 12-way decode (snook-extract) | 690 | 680-690 | 7,246,377 | 934 | not gated alone |
| ebcdic_ingest, engine stage, 1 input file | 3,526 | 3,516-3,588 | 1,418,037 | 2,074 | MATCH |
| ebcdic_ingest, engine stage, 12 input files | 3,864 | 3,817-3,867 | 1,293,996 | 3,015 | MATCH |
| ebcdic_ingest, extract + engine, default decode (sequential today) | 5,546 | extract 2020 + engine 3526 | 901,551 | 2,074 | MATCH |
| ebcdic_ingest, extract + engine, 12-way decode (sequential today) | 4,554 | extract 690 + engine 3864 | 1,097,936 | 3,015 | MATCH |

**Spark 4.2 (local[12])**

| shape | median ms | min-max ms | rows/s (of input) | peak RSS MB | matches Go |
|---|---:|---:|---:|---:|---|
| scalar_wide | 16,910 | 16,862-18,513 | 295,683 | 8,742 | MATCH |
| scalar_extra | 24,794 | 24,577-26,725 | 201,662 | 7,649 | MATCH |
| filter_heavy | 374 | 358-509 | 13,368,984 | 2,456 | MATCH |
| window_wide | 1,276 | 1,267-1,399 | 3,918,495 | 5,161 | MATCH |
| aggregate_wide | 33,501 | 32,942-34,768 | 149,249 | 10,390 | MATCH |
| explode_agg | 1,657 | 1,559-1,760 | 3,017,502 | 5,833 | MATCH |
| join_window_agg | 769 | 739-895 | 6,501,951 | 5,705 | MATCH |
| everything | 4,611 | 4,206-6,872 | 1,084,363 | 5,844 | MATCH |
| quality_gate | 1,353 | 1,329-1,537 | 3,695,492 | 5,580 | MATCH |
| postgres_ingest | 1,932 | 1,926-2,092 | 2,587,992 | 6,400 | MATCH |
| postgres_join_agg | 654 | 653-774 | 7,645,260 | 4,608 | MATCH |
| scd2_initial | 5,148 | 4,883-5,189 | 971,251 | 10,041 | MATCH |
| scd2_merge | 5,928 | 5,622-6,893 | 84,345 | 10,041 | MATCH |
| ebcdic_ingest (Cobrix, one stage) | 4,618 | 4,596-4,847 | 1,082,719 | 5,325 | MATCH |

**DuckDB 2.0.0**

| shape | median ms | min-max ms | rows/s (of input) | peak RSS MB | matches Go |
|---|---:|---:|---:|---:|---|
| scalar_wide | 6,167 | 5,769-7,041 | 810,767 | 10,604 | MATCH |
| scalar_extra | 9,419 | 8,678-10,068 | 530,842 | 11,121 | MATCH |
| filter_heavy | 89 | 89-91 | 56,179,775 | 274 | MATCH |
| window_wide | 176 | 172-188 | 28,409,091 | 637 | MATCH |
| aggregate_wide | 334 | 327-341 | 14,970,060 | 908 | MATCH |
| explode_agg | 142 | 141-145 | 35,211,268 | 762 | MATCH |
| join_window_agg | 89 | 88-90 | 56,179,775 | 886 | MATCH |
| everything | 539 | 523-542 | 9,276,438 | 2,398 | MATCH |
| quality_gate | 254 | 241-256 | 19,685,039 | 1,167 | MATCH |
| postgres_ingest | 1,418 | 1,417-1,418 | 3,526,093 | 526 | MATCH |
| postgres_join_agg | 154 | 147-155 | 32,467,532 | 255 | MATCH |
| ebcdic stand-in (step 2 over mainframeconv's Parquet) | 397 | 395-413 | 12,594,458 | 1,746 | reference |

**Polars 2.1.0**

| shape | median ms | min-max ms | rows/s (of input) | peak RSS MB | matches Go |
|---|---:|---:|---:|---:|---|
| scalar_wide | 3,773 | 3,087-3,791 | 1,325,205 | 10,021 | MATCH |
| filter_heavy | 81 | 80-83 | 61,728,395 | 922 | MATCH |
| window_wide | 531 | 526-535 | 9,416,196 | 1,591 | MATCH |
| aggregate_wide | 171 | 168-174 | 29,239,766 | 1,738 | MATCH |
| explode_agg | 101 | 99-103 | 49,504,950 | 778 | MATCH |
| join_window_agg | 54 | 52-54 | 92,592,593 | 633 | MATCH |
| quality_gate | 120 | 117-122 | 41,666,667 | 1,412 | MATCH |
| postgres_ingest | 1,504 | 1,476-1,519 | 3,324,468 | 2,097 | MATCH |
| postgres_join_agg | 232 | 225-243 | 21,551,724 | 382 | MATCH |
| ebcdic stand-in (step 2) | 272 | 267-282 | 18,382,353 | 3,685 | MATCH |

### Correctness matrix, sixth measurement

All 36 output comparisons in `match.tsv` (engine by shape by output table, including the
Go EBCDIC engine stage) are MATCH; there is no divergence. Per shape: scalar_wide (51
columns; Polars 49, `s_md5` and `s_sha2` excluded), scalar_extra (84), filter_heavy
(106,210 rows), window_wide (803,141), aggregate_wide (1,391 groups), explode_agg (16),
join_window_agg (8), everything (56), quality_gate (4.75M clean and 250k rejected, both
tables), ebcdic_ingest (5,000,000 by 18), postgres_ingest, postgres_join_agg (276 groups)
and scd2_merge (5,350,000 versions, Spark only) all MATCH for every engine that ran them.
Two things are as before. The `approx_count_distinct` column of aggregate_wide is compared
against the exact count, because the Go engine's is exact and the others' estimators are
not: Spark mean error 3.0% (max 14.5%, 810 groups over 2%), DuckDB mean 2.05% (max 8.7%,
606 groups over 2%), Polars mean 0.46% (max 1.9%, no group over 2%). And the quarantine's
evidence columns (`_dq_dataframe`, `_dq_failures`, `_dq_rejected_at`, `_dq_run_id`) are not in
DuckDB's and Polars' output, so for those two the `events_rejected` comparison excludes
them and compares the rejected rows' data columns only. The new kernels, the direct
Parquet decode and the streaming aggregate and quality gate are therefore checked at
5M rows against three other engines, on top of their own property and EXCEPT tests.

### What changed: the five commits of the parity phase

**targets: Iceberg append and overwrite through the parallel writers; zstd default
(icefast).** iceberg-go's `Transaction.Overwrite` wrote every data file through one rolling
writer on one goroutine, in one row group, after converting the frame to Arrow a second
time; that single core was the whole extra cost of an Iceberg target over Parquet (the
"roughly 4 s Iceberg write" of section 7). For an unpartitioned table whose columns match
the frame, `icefast.go` now deals batches to N parallel writers that share the Parquet
target's async sink (encoder goroutine per row group, zero-copy wrap) and commits once with
`AddFiles` or `ReplaceDataFiles`, statistics coming from the file footers. Partitioned,
filtered, merge and scd2 writes keep iceberg-go's path (`SNOOK_ICEBERG_FASTWRITE=0` forces
it everywhere). Iceberg targets now default to zstd on every path, compaction included;
Parquet targets stay snappy with dictionary strings; `write.parquet.compression-codec`
overrides. At 1M the commit measured Iceberg scalar_wide 2,219 to 1,036 ms (Parquet 950,
DuckDB 2,760), tables EXCEPT-equal before and after.

**sources: Parquet strings and fixed columns straight into the frame; late
materialisation; GC policy.** The scan allocated 1.9 GB for nine columns of 5M rows, most of
it arrow-go's `BinaryBuilder` growing under PLAIN byte-array decode. String chunks are now
read with the typed chunk reader into one buffer per batch that the frame adopts; int64,
float64 and timestamp columns keep Arrow's value slice without a copy; null bitmaps are
inverted a word at a time. With pushed-down filters the filter columns decode first, the
engine's predicates select the survivors, and the other columns decode only the selected
rows (runs read, gaps skipped, scattered selections decoded whole and compacted); pages are
still decompressed, since these lakes carry no page index. `SNOOK_PQ_DIRECT_STRINGS=0` and
`SNOOK_PQ_LATE=0` switch the paths off. The binary also sets a GC policy once the memory
budget resolves: GOGC 100 and a soft limit at 80% of RAM or budget plus a quarter (GOGC 200
and 400 bought 0 to 15% for 1.7 to 2.5x the RSS and were not taken). The nine-column scan at
1M went from 38 to 27 ms (DuckDB `read_parquet` with an aggregate: 67); a scattered 2%
selection at 5M from 123 to 66 ms and 427 to 140 MB.

**sources: push timestamp and date conjuncts to Postgres.** The JDBC pushdown never sent a
temporal comparison, so a date-range filter stayed in the engine and Postgres shipped 2.7x
the rows: postgres_join_agg returned 1.26M rows to filter down to 473k. Postgres now takes
timestamp, timestamptz and date conjuncts when `pg_attribute` agrees with the declared type,
the literal is an ISO date or zone-less date-time, and a date column meets only a date;
sessions are pinned to UTC so both sides mean the same instant. Other dialects are
unchanged. Binary protocol and COPY were measured against plain rows at 5M over eight
connections and gained nothing, so neither was built. postgres_join_agg went from 460 to
216 ms in the commit's own measurement (DuckDB 162, Polars 244).

**transforms: column kernels for regex, datetime, strings, hashes, math and
conditionals.** `rowCall`, the per-row fallback for functions without a column form, was a
third of scalar_wide's CPU (section 7). Patterns of literals and ASCII classes with greedy
repeats now run on a byte matcher and plain literals on `strings.Index/Count/Replace`
(Go's `regexp` is kept for the rest, with its compile hoisted); date functions are
integer civil-date arithmetic on days since epoch with a token-driven formatter and a
table-driven parser for fixed-width patterns; string and hash results build into one shared
buffer; math, conditional and cast kernels work on typed arrays. Cells a kernel cannot take
(non-ASCII text, decimals, out-of-range dates) go to the per-cell function, so error text is
unchanged, and every kernel is property-tested against it. `unix_micros`, `unix_millis` and
`unix_seconds` now honour a literal NULL argument as the per-cell path did. Serial column
cost at 1M: scalar_wide 4.77 to 1.04 s, scalar_extra 6.00 to 0.84 s; `rowCall` is 1.5% of
CPU. End to end at 1M with a Parquet target: Go 0.96 s, Polars 1.27 s, DuckDB 2.78 s.

**runner, quality, aggregate: the quality gate and grouped nodes stream.** A quarantine
gate whose rules are one-cell rules (notNull, inSet, between, matches, maxLength) is now a
stage of the stream: each morsel is split on the projection pool, passing rows continue in
order and rejected rows with the `_dq_` columns go to a dead-letter writer running beside
the stream. Whole-frame rules and the warn and fail policies keep the old path. A grouped
node fed by a stream (block, generator or streaming join into an aggregate) feeds a
streaming aggregator instead of collecting its input: rows route by key hash to shards owned
by one worker, so a group sees its rows in order and every accumulator, including float
sums, the statistics family, DISTINCT, collectors and sketches, matches the row path to the
bit without a merge. A refusal mid-stream (mixed cell kinds, a non-midnight date key) falls
back to collecting and the frame path, up to 512 MB retained. `count(DISTINCT)` and
`approx_count_distinct` over long runs bucket by hash in parallel. The commit's own
numbers: quality_gate at 5M 560 to 342 ms (DuckDB 248), cores 3.1 to 5.0; explode_agg
270 to 180 ms (DuckDB 142), RSS 2.4 to 0.9 GB; aggregate_wide 348 to 265 (DuckDB 329).

### Per-shape commentary, sixth measurement

**scalar_wide / scalar_extra.** The function library, 5M rows out. Go 4.6 s and 5.5 s,
down from 9.7 s and 11.2 s; DuckDB 6.2 s and 9.4 s, Polars 3.8 s on scalar_wide (it did not
run scalar_extra), Spark 16.9 s and 24.8 s. Two of the fifth round's three findings are
closed: the column kernels took `rowCall` from a third of the CPU to 1.5%, and the Iceberg
write now runs on the parallel writers, so the fifth round's "roughly 4 s is the Iceberg
write" is gone. Go is now faster than DuckDB on both (0.75x and 0.58x) and 1.23x Polars
on scalar_wide; on scalar_extra it is the fastest engine that ran. Go holds 5.3 and 5.8 GB
against DuckDB's 10.6 and 11.1 GB and Polars' 10.0 GB.

**aggregate_wide.** Go 285 ms (370), DuckDB 334, Polars 171, Spark 33,501. Faster than
DuckDB (0.85x) from the streaming aggregator, 1.67x Polars, and the RSS fell from 3,714 to
2,362 MB (DuckDB 908, Polars 1,738). Spark's 33.5 s is unchanged within noise (29.7 s in the
fifth round, 33.5 s now, between sessions; the PySpark engine's own implementation of this
shape, not something the parity phase touched), 196x the fastest.

**everything.** Go 464 ms (709), DuckDB 539, Spark 4,611. Go is now faster than DuckDB
(0.86x); Polars did not run it. It is the shape that chains the block, window, filters, join
and 22-aggregate roll-up, so it collects the gains of the kernels, the scan and the
streaming aggregate. Go's 3.6 GB against DuckDB's 2.4 GB is the remaining memory gap.

**window_wide, join_window_agg.** Window: Go 203 ms (383), DuckDB 176, Polars 531, so
Go is 1.15x DuckDB and 2.6x ahead of Polars. join_window_agg: Go 103 ms (109), DuckDB 89,
Polars 54, Go 1.16x DuckDB and 1.9x Polars. The window shape nearly halved (383 to 203)
and join_window_agg moved little (109 to 103); the commits do not isolate which of the scan,
kernel and GC changes did it for the window, and the window partition cost named in the
fifth round (`winPlan.partition`) was not changed by this phase.

**filter_heavy (Go 147 ms against DuckDB 89 and Polars 81, 1.65x and 1.8x).** Behind, and
the agents' diagnosis is specific: the filters that the Iceberg scan cannot take run in the
engine, and the gather after the scan is the cost, because the 54%-selective scan leaves
the engine most of the rows to filter and these lakes carry no Parquet page index, so
pages are decompressed anyway and late materialisation saves little. Go holds 1,006 MB
against DuckDB's 274 MB. A page index in the lake writer, and filters evaluated inside the
decode, are the open items.

**explode_agg (Go 195 ms against DuckDB 142 and Polars 101, 1.37x and 1.9x).** Behind by
the explode-plus-filter floor: the generator has to materialise the exploded rows and filter
them before the aggregate sees them. The streaming aggregate removed the collect and the
copy (286 to 195 ms, 3,110 to 1,406 MB), what is left is the floor of the shape.

**quality_gate (Go 360 ms against DuckDB 254 and Polars 120, 1.42x and 3.0x).** From 976 ms
and 8.0x Polars to 360 ms, by streaming the gate and the Iceberg parallel writers. What is
left is the Iceberg read and write under the gate: the engine still reads the 5M-row Iceberg
table and writes two Iceberg tables (clean and rejected, with the `_dq_` evidence columns the
other engines do not write) while DuckDB and Polars write Parquet. It is the shape that most
reflects the target kind.

**postgres_ingest, postgres_join_agg.** Ingest is at parity with DuckDB (Go 1,435 ms, DuckDB
1,418, Polars 1,504, Spark 1,932). postgres_join_agg went from 478 ms to 193 (216 in the
fifth round's pgpath re-measure) with the temporal pushdown; DuckDB is 154, so Go is 1.25x
DuckDB and ahead of Polars (232) and Spark (654). The single-reader case is 328 ms (1,038
in the fifth round).

**ebcdic_ingest.** The engine stage moved from 3,661 to 3,864 ms (12 input files) and from
3,208 to 3,526 ms (one file). This is the zstd default of the first commit: the engine stage
writes an Iceberg target, which now compresses with zstd where it used snappy, and the stage
is bound by that write, so it pays zstd's extra encode time for a smaller file. It is
the one place the parity phase made a figure slower, and the cost is a deliberate default
(the codec can be set per table with `write.parquet.compression-codec`). That reading follows
from the commit and the size of the move; a snappy-versus-zstd run of this stage alone was
not made. The extract stage is unchanged (690 and 2,020 ms against 670 and 2,040), and Spark's
Cobrix stage moved from 4,370 to 4,618 ms between sessions, so the total (4,554, 1.4% under
Spark) is still a tie.

**scd2_initial, scd2_merge.** Unchanged within noise (6,079 and 7,408 ms against 6,242 and
7,617), and still behind Spark (5,148 and 5,928). Merge and scd2 writes keep iceberg-go's
writer by design in `icefast` (partitioned, filtered, merge and scd2 stay on its path), so
none of the parity phase's write work applies to them.

### Conclusions, sixth measurement

On one box at 5M rows, with the same pipeline documents, the Go engine is now faster than
DuckDB on four of the eleven shapes both ran (scalar_wide, scalar_extra, aggregate_wide,
everything), at parity on postgres_ingest, within 1.25x on window_wide, join_window_agg and
postgres_join_agg, and behind by 1.37 to 1.65x on filter_heavy, explode_agg and quality_gate.
In the fifth round it was ahead on none and 1.0 to 4.0x behind. Against Polars, the fastest
engine on most of what it ran, Go is 1.2 to 3.0x behind on every shape but window_wide, where
it is ahead, down from 2.0 to 8.0x; scalar_wide at 1.23x is the closest. Go still uses much
less memory than DuckDB and Polars on the wide-output shapes (5.3 GB against 10.6 and 10.0 on
scalar_wide) and more on the aggregates, windows and small-output shapes (for example 1.9
GB against 637 MB on window_wide, 3.6 against 2.4 GB on everything). Spark in local mode is
the slowest engine on every query shape and pays about 3.0 to 3.7 s of session start before
it begins; it still wins the Iceberg merge, where DuckDB and Polars cannot play and where the
Go engine, on iceberg-go's writer, is 1.2x behind.

What is left: the three shapes behind DuckDB (a page index and in-decode filters for
filter_heavy; the explode-plus-filter floor; the Iceberg read and write under the quality
gate); the merge and scd2 writes, which still use iceberg-go's writer; the streamed
extract-to-engine hand-off for mainframe files (the two stages still exchange Parquet, so
their times add, and the engine stage's zstd Iceberg write is now the larger half); the Go
bugs of section 9; and Spark's own aggregate_wide, which is the PySpark engine's
implementation and not Go's.

---

*Everything below is the fifth round as it stood before the parity phase (with the evening EBCDIC revision). It is kept as history.*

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

## 4. Headline: median ms, ratio to the fastest (fifth round; superseded by the sixth measurement at the top of this document)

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

## 5. Per-engine tables (fifth round; superseded, see the sixth measurement)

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
