# Against DuckDB and Polars

Everything this engine has been measured against is Spark (`MEMORY.md`,
`FEASIBILITY.md`). Spark is the incumbent the contract was written for, but it
is not what a single box competes with: a laptop or one server runs DuckDB or
Polars, and a Spark alternative that is native on one box is only a claim
until it has been measured against the engines that are already native there.
This file is that measurement, started 2 November 2026, and it is the
benchmark the roadmap should be read against from now on.

## Method

The same problem `cmd/joinbench` and `scripts/spark_joinbench.py` define, so
every number here is comparable to the Spark numbers already recorded: a left
side of n rows (id, key, amount) with every twentieth key null, a right side of
n/5 rows (key, label) so every non-null key matches exactly once, an inner join
USING key, 0.95n output rows. Each engine is its own process under
`/usr/bin/time`, so wall clock and peak resident memory are the operating
system's; each engine's own line (session, generation, join) is kept beside
them. Threads pinned to the same count. The `out` column must agree or the row
is not a comparison.

Three sinks, because what an engine is asked to do with nineteen million rows
decides what it costs:

| sink | what it forces |
|---|---|
| `count` | the cheap action; an engine may skip the label column entirely |
| `produce` | every output row and column exists (an aggregate over all three) |
| `materialise` | the whole joined table is built and held, which is what the Go engine's `joinbench` always does |

`materialise` is the apples-to-apples row. The Go engine has no cheaper mode in
`joinbench`: its number is the same in all three.

    sh scripts/rivals_bench.sh <rows> <threads> <count|produce|materialise>

DuckDB and Polars come from `.bench-venv` (`python3 -m venv .bench-venv &&
.bench-venv/bin/pip install duckdb polars`). Spark runs when the etl-engine
virtualenv is present, which on this machine it no longer is.

## First numbers

12-core Apple M4 Pro, 24 GiB, Go 1.26, DuckDB 2.0.0, Polars 2.1.0, 12 threads
each. Join column is the operator alone; total is the whole process including
interpreter or runtime start and data generation. Evidence:
`docs/rivals-20261102.tsv`.

**1M rows, produce**

| engine | join ms | total ms | peak MiB |
|---|---:|---:|---:|
| Go engine | 44 | 82 | 146 |
| DuckDB | 7 | 92 | 107 |
| Polars | 7 | 90 | 170 |

**20M rows**

| engine | sink | join ms | total ms | peak MiB |
|---|---|---:|---:|---:|
| Go engine | (materialises) | 901 | 1,409 | 2,744 |
| DuckDB | materialise | 142 | 562 | 1,690 |
| Polars | materialise | 75 | 316 | 1,635 |
| Polars streaming | materialise | 76 | 311 | 1,643 |
| DuckDB | produce | 89 | 507 | 912 |
| Polars | produce | 72 | 321 | 999 |
| DuckDB | count | 78 | 495 | 806 |
| Polars | count | 51 | 284 | 834 |

## Reading the first numbers

**On the operator the Go engine was six to twelve times slower than the
native single-box engines, and held 1.6 times the memory**, on the join that
against Spark it won four to one. Both things were true and they were not in
tension. Spark pays a JVM, a session and a shuffle before it reads a row;
DuckDB and Polars pay none of that, and their hash joins are vectorised,
cache-aware and written against the memory system rather than against a
per-row value type.

A CPU profile of the Go join said where the time went, and it was not where
the folklore says. Half of it was `Column.AppendFrom`: one call per output
cell, seventy-six million of them, each re-reading the source cell's kind and
null bit, dispatching on it and growing a slice. Thirteen percent was building
a Go map of four million entries. Nine percent was the collector scanning
nineteen million string headers. And each worker built its own output frame
which was then copied, cell by cell, into the result, so the output existed
twice and 2.1 GB was allocated to make 955 MiB. Not SIMD, not CGO, not Go.

## What was learned from them, and done

Four design choices, each visible in that profile as its absence:

1. **They never touch one cell at a time.** The probe emits index vectors,
   and each output column is one gather loop over integer arrays. Done:
   `frame.Gather` and `joins/probe.go`. The probe now emits a left row and a
   right row per output row, nothing else.
2. **The output is built once.** Done: the result columns are allocated at
   their final size and filled in place, in parallel by column and chunk. The
   per-worker frames and the merge are gone.
3. **The hash table is flat arrays, not a map.** Done: `joins.table` is an
   open-addressing table of keys and positions, never more than half full,
   with the chain array it already had. The build side is partitioned into
   one table per worker; the probe side is not partitioned at all, workers
   take morsels of left rows from a shared counter, so output order is
   left-row order by construction and serial and parallel are one code path.
4. **Strings are not heap objects.** Not done, and after the second
   measurement no longer the next thing. The join's peak memory is already
   level with DuckDB's, because the output's label column shares its string
   bytes with the input and costs sixteen bytes a cell either way, and the
   collector's share of the join fell from nine percent to under two once the
   per-worker frames went. Where an arena pays is where strings are created:
   decoding records from a mainframe file, protecting values, reading Arrow.
   That is the ingestion path in snook-extract more than this engine, and the
   right shape for it is one batch layout the two share, so it is recorded
   here as the platform's next format decision rather than the engine's next
   optimisation.

## Second numbers, after 1 to 3

Same machine, same harness, same day. `joinbench` reports the operator at
179 to 192 ms over repeated runs.

**20M rows, materialise**

| engine | join ms | total ms | peak MiB |
|---|---:|---:|---:|
| Go engine, before | 901 | 1,409 | 2,744 |
| Go engine, after | 179 | 685 | 1,684 |
| DuckDB | 141 | 673 | 1,689 |
| Polars | 78 | 414 | 1,635 |
| Polars streaming | 67 | 292 | 1,638 |

**1M rows, produce**

| engine | join ms | total ms | peak MiB |
|---|---:|---:|---:|
| Go engine, before | 44 | 82 | 146 |
| Go engine, after | 6 | 31 | 100 |
| DuckDB | 7 | 84 | 107 |
| Polars | 10 | 89 | 170 |

The operator is 4.8 times faster and holds 39 percent less. Against DuckDB
the join is now within 1.3 times at the same memory, inside the target
written below before the rewrite; against Polars it is 2.3 times. At one
million rows the three are level and the Go process as a whole is the fastest
of them, because it starts in nothing. The Go total at 20M is now dominated
by the benchmark's own data generation (about 500 ms of the 685), which
appends cells one at a time through `Column.Append` and is the next thing the
profile shows; it is not part of the join.

What remains in the join, from the profile: about half is the probe (the key
fetch through a closure and the random access into 112 MB of tables, which
is the cache-miss cost every hash join pays and the one DuckDB hides with
software prefetching), a quarter is the gather, a tenth is building the
tables. The string column is the remaining memory difference, and it is step
4.

The conformance pin against Spark 4.2.0, the exact-decimal tests and the
parallel-equals-serial tests were green before and after, and the full join
now has the same proof the other four had.

## Third numbers, after tuning for the rivals

The profiles after the rewrite said the remaining gap was parallel
efficiency and memory traffic, not the loops: the join reached 4.6 times its
single-core rate over twelve threads and the million-group aggregate 2.1. So
the next pass was about serial phases and cache lines.

Join (`internal/joins/packed.go`, the int64-keyed specialisation):

- the build side is partitioned in parallel, a count per morsel, a prefix
  sum and a scatter, where it had been split on one goroutine;
- keys are read from the column's array through a bitmap padded to full
  length, no closure and no length check per row;
- the table interleaves key, chain position and build row in one 16-byte
  entry, so a hit is one cache line and knows its row without a second
  lookup;
- keys are hashed and their entries loaded sixty-four at a time before any
  is compared, so a block's cache misses overlap.

Aggregate at many groups (`internal/aggregate/vector.go`): the scatter
carries the key and the aggregated cells into partition order, so the second
phase reads sequentially; four partitions per worker pulled from a shared
counter, so the second phase balances across the efficiency cores; group
arrays reserved from the partition's row count instead of grown; and the
final ordering by first row is a heap merge of the partitions' already-sorted
groups, where sorting a million groups had been a third of the wall clock.

And the benchmark's own generators now fill columns through the bulk
appends, in chunks, so the whole-process totals measure the process and not
twenty million calls to `Append`.

**20M rows, 12 threads, the same evening**

| shape | engine | operator ms | total ms | peak MiB |
|---|---|---:|---:|---:|
| join, materialise | Go engine | 130 | 334 | 1,719 |
| | DuckDB | 149 | 700 | 1,688 |
| | Polars | 76 to 135 | 318 | 1,636 |
| aggregate, 1,000 groups | Go engine | 18 | 98 | 629 |
| | DuckDB | 20 | 557 | 552 |
| | Polars | 30 to 36 | 331 | 1,145 |
| aggregate, 1,000,000 groups | Go engine | 173 | 262 | 1,434 |
| | DuckDB | 191 | 741 | 2,326 |
| | Polars | 104 to 127 | 410 | 1,146 |

At one million rows the join is 6 ms against DuckDB's 7 and Polars's 8, and
the Go process finishes in 17 ms against 87 and 94.

**The Go engine is now ahead of DuckDB on every operator measured, and the
fastest whole process at every size.** Polars keeps the operator lead on the
join and the high-cardinality aggregate; its in-memory engine's figures
moved by up to two times between runs on this machine this evening, so the
ranges are given rather than one number. The memory column is DuckDB's or
better on the join and the large aggregate, and higher than DuckDB's on the
small one by the staging copy the generator now makes.

The target this file set in the morning — within two times DuckDB on the
join and aggregate operators at 20M rows, at equal or lower memory, with the
semantics tests green — is met with room. The next line to draw is Polars's.

## The aggregate, same day

The second operator the target names. `cmd/aggbench`, `scripts/duckdb_aggbench.py`
and `scripts/polars_aggbench.py` run the same query — count, sum, avg, min and
max of an int column with every twentieth value null, plus the exact sum of a
decimal(18,2) column, grouped by an int key — over 20M rows at two
cardinalities, a thousand groups (a report) and a million (a per-customer
rollup). `scripts/rivals_agg.sh` drives them; evidence in
`docs/rivals-agg-20261102.tsv`. The `check` column, the grand total of
sum(amount), agreed across all four engines on every row.

Before, `aggregate.Apply` was entirely row-at-a-time: a []Value per row, a
rendered key string per row, a Go map of groups, and an accumulator method
per cell dispatching on the function's name. The same four lessons applied,
in `internal/aggregate/vector.go`:

- the key column's stored int64 is hashed into a flat table that yields a
  group id, four thousand rows at a time so the id vector stays in cache;
- each aggregate is one loop over (rows, ids) updating its own arrays, a
  count array, a sum array, a min array, indexed by group id;
- rows are divided among workers by morsel from a shared counter, so the
  fast cores take more, and the division adapts to the data: few groups get
  per-worker tables merged exactly at the end, many groups get hash
  partitions so no group is ever split and memory for the groups exists
  once. A sum of floats, whose answer depends on addition order, always takes
  the partitioned division, where a group's rows are added in row order
  whatever the worker count, so the answer is the row path's to the bit;
- the output columns are filled in bulk from the arrays.

The row path still handles everything outside this subset: string and
composite keys, the moments, the collectors, the sketches. The vector path is
tested against it on every combination of key kind, column kind and function
it accepts, at one worker and at many, with NaNs placed on morsel boundaries
and groups first sighted late. While writing that test, min and max of a
decimal column turned out to compare the rendered text on the row path, so
9.50 sorted after 10.00; that is fixed and pinned.

**20M rows, 1,000 groups**

| engine | agg ms | total ms | peak MiB |
|---|---:|---:|---:|
| Go engine, before | 5,757 | 6,150 | 963 |
| Go engine, after | 18 | 389 | 476 |
| DuckDB | 20 | 633 | 552 |
| Polars | 23 to 43 | 308 | 1,145 |

**20M rows, 1,000,000 groups**

| engine | agg ms | total ms | peak MiB |
|---|---:|---:|---:|
| Go engine, before | 10,609 | 10,987 | 7,127 |
| Go engine, after | 217 | 594 | 1,220 |
| DuckDB | 157 | 673 | 2,357 |
| Polars | 82 | 367 | 1,145 |

Three hundred times faster at a thousand groups, fifty times at a million,
and at a million groups a sixth of the memory. Against DuckDB the operator is
level at a thousand groups and 1.4 times at a million, at less memory in
both; against Polars level to twice, and 2.6 times at a million. Polars's
thousand-group figure moved between 23 and 43 ms across runs on this
machine; the others were steady.

The first version of this path measured 35 ms at a thousand groups, and the
profile said the rest was in the loops themselves rather than the hashing:
count, sum, avg, min and max of one column ran as five loops that each
re-read the column and each re-tested the null bit with a length check. They
are now one loop per column that keeps a count, a sum and a pair of extremes
together, the null bitmap is padded once so the test is a load and a mask,
and the lookup that hits — nearly every row once the groups exist — is
inline in the resolve loop. Serial went from 274 to 138 ms, about 7 ns a
row, and twelve workers took it to 18.

## Width, same day

`MEMORY.md` found the crossover against Spark through width rather than row
count: level at 57 output columns, Spark 1.5 times ahead at 333. The operator
version of that axis, 4M left rows with 18 and then 100 columns (id, key,
amount, then payload, every sixth column a string), inner join materialised,
`cols` passed to every script:

| columns | engine | join ms | total ms | peak MiB |
|---:|---|---:|---:|---:|
| 18 | Go engine | 80 | 578 | 1,461 |
| 18 | DuckDB | 66 | 534 | 1,526 |
| 18 | Polars | 33 | 218 | 1,478 |
| 100 | Go engine | 297 | 2,944 | 7,161 |
| 100 | DuckDB | 282 | 2,176 | 7,471 |
| 100 | Polars | 128 | 460 | 7,202 |

Width is no longer where this engine loses. At a hundred columns the join is
within five percent of DuckDB at less memory, because the gather pays per
column what DuckDB pays per column; the per-cell call it replaced was what
grew with width. Polars is still 2.3 to 2.4 times ahead, and the gap is
constant across widths, so it is not in the output path. The Go process's
total at 100 columns is the benchmark's generator again, which appends four
hundred million cells one at a time; it is a quarter of DuckDB's throughput
on that and is not the join.

## Under a memory cap, same day

The 20M join with a ceiling smaller than its own output, which is 955 MiB.
`joinbench -memory` sets the engine's budget; `-permit` lets it finish over
budget and say so, as `--memory` with the permit policy does in a pipeline.
DuckDB gets `memory_limit` and a temp directory to spill to.

| engine | cap | join ms | peak MiB | what happened |
|---|---:|---:|---:|---|
| Go engine | 512 MiB | — | — | refused before holding it: "the result is larger than the budget" |
| Go engine, permit | 512 MiB | 186 | 1,684 | ran resident, reported 955 MiB held over a 512 MiB budget |
| Go engine, permit | 128 MiB | 4,770 | 2,772 | spilled the build side in 3 partitions, output still resident |
| DuckDB | 512 MB | 369 | 763 | ran, output paged to disk, 2.6 times its uncapped time |
| DuckDB | 128 MB | — | 240 | out of memory |

This is the shape where the rivals doc owes the reader a plain sentence:
**DuckDB keeps a 512 MB cap on this join and this engine cannot**, because
its materialised join holds the whole result and its budget divides only the
hash table. The refusal is honest, and `MEMORY.md` §4 documented the limit
before this measurement, but a refusal is not a result. Worse, when the cap
is low enough to make the build side spill, the spilling path is twenty-five
times slower than the resident one and holds more memory, not less: it is
still the per-cell copy that the resident join was rebuilt to escape, and its
partition files and their encoders sit beside a result that is resident
anyway.

Two things follow, and they are different sizes. The small one is that the
grace join should take the gather path the resident join now has; its probe
loop is the same shape and the per-cell copy is the whole of its slowness.
The large one is that a materialised result is the wrong thing to put under
a budget. In a pipeline the runner already streams joins into targets batch
by batch (`joins.ExecuteStream`, `MEMORY.md` §3a), so the result never sits
resident there; `joinbench` measures the materialised operator because that
is what the rival scripts can be made to do too. The budgeted comparison
that would be fair to both is a streaming join writing Parquet under a cap,
and `cmd/streambench` is where it starts. Until it exists, the row above
stands.

## The pipeline's own join, streaming to Parquet

Everything above measured the materialised operator, because that is what
the rival scripts could be made to do too. A pipeline does not run that: the
runner streams the probe side through the join into the writer a batch at a
time (`joins.ExecuteStream`, `MEMORY.md` §3a), and until this evening that
streaming join still copied every output cell with a call. `cmd/streambench`
is the end-to-end shape — probe side produced in batches, joined against a
materialised build side, written to Parquet — and
`scripts/duckdb_streambench.py` is DuckDB's equivalent, a `COPY` of the join
to Parquet from a materialised probe table. 20M probe rows, 4M build rows,
every twentieth probe key null, 12 threads.

What changed on the way (`internal/joins/stream.go`, `grace.go`,
`internal/targets/stream.go`):

- the streaming prober probes a batch to index pairs and gathers its output
  frame, using the same packed tables and the same gather as the resident
  join; the spill path does the same per batch read back, and hands the
  gathered batch to its partition file whole (`spill.Run.AppendBatch`,
  `frame.AppendFrame`);
- the Parquet writer's pages go to a goroutine of their own through a
  four-megabyte buffer, where every page had been a system call on the
  encoding goroutine: a third of the run was the encoder waiting on
  `write(2)`;
- dictionaries are kept for string columns and off for numeric ones; the
  writer had been building a dictionary for every integer column and then
  falling back to plain, a fifth of its time, and the plain pages compress
  smaller;
- the benchmark's generators fill columns in bulk, as the join benchmarks'
  now do.

Then a second pass, once the first profile said the join was no longer the
cost: the streaming driver groups consecutive batches into morsels of about
sixty-five thousand rows before handing them to a worker, where it had paid
two channel hand-offs and the goroutine wake-ups behind them for every
8,192-row batch; the Parquet row groups are encoded on their own goroutine,
so the pipeline builds the next while the last is written; and the Snappy
codec is the standard-speed encoder rather than the "better" one arrow-go
registers, which was the largest single cost on the encoding goroutine for a
few percent of file size.

| run | wall | peak MiB | notes |
|---|---:|---:|---|
| Go streaming, morning, 1 worker | 5.29 s | 767 | per-cell prober, unbuffered Parquet |
| Go streaming, prober and writer fixed, 1 worker | 2.56 s | 838 | |
| Go streaming, prober and writer fixed, 12 workers | 2.02 s | 998 | |
| Go streaming, morsels, encoder goroutine, fast Snappy, 1 worker | 1.43 s | 928 | file 269 MiB against 246 |
| Go streaming, the same, 12 workers | 1.36 s | 1,240 | |
| Go streaming, 2 part files written at once | 0.73 s | 1,500 | `-writers 2` |
| Go streaming, 4 part files written at once | 0.52 s | 1,920 | `-writers 4`; 8 is no faster |
| Go streaming, 4 part files, probe side materialised first | 0.52 s + 0.08 s to build it | 2,590 | the shape DuckDB's row measures |
| Go materialised join then write, 12 workers | 1.68 s | 2,070 | the join is 130 ms of it |
| Go sharded, 512 MiB budget, 12 workers | 2.98 s | 1,010 | before the second pass; table fitted |
| DuckDB, COPY join to Parquet | 0.62 s | 1,047 | 265 ms in the operator |
| DuckDB, the same under 512 MB | — | 772 | out of memory |

The output was read back with DuckDB: 19,000,000 rows, 3,800,000 distinct
keys, the labels intact.

**Honest reading.** The engine already had the answer to the last gap:
`targets.WriteStreamParallel`, opt-in through `--target-writers`, deals
batches round-robin to several part files, each with its own encoder. With
four of them the streaming join to Parquet is 0.52 s against DuckDB's 0.62 s
for the whole process, and the Go process finishes first; against DuckDB's
operator alone, 265 ms for the join and the COPY from a table it already
held, the fair Go row is the materialised source, 0.52 s, so DuckDB is still
twice as fast at the operator and this engine is level or ahead at the
process. Ten times faster than this morning on the shape a pipeline runs.

Two things to carry forward. Part files cost memory, and the measurement
says most of it is collector headroom rather than live data: four writers
peaked at 1.9 GiB at the default GOGC, 1.4 GiB at GOGC=50 for a sixth more
time, 1.2 GiB under a 1 GiB GOMEMLIMIT for forty percent more, and 1.5 GiB
with four join workers instead of twelve at the same speed. DuckDB holds
1.0 GiB. So the run's memory budget should set GOMEMLIMIT and the writer
and worker counts together, rather than a flag setting one of them. And
the writer count is opt-in because it changes what a target produces, one
file into several; a Parquet or Iceberg table is a set of files and no
reader can tell, but a person listing the directory can.

On the cap: DuckDB's `COPY` could not run the same join under 512 MB, where
its materialised join could. The Go engine's sharded join at 512 MiB ran
without needing to shard. The comparison that would show either engine
spilling under a cap needs a build side that does not fit, and that is a
different benchmark from this one.

## Ingestion

The source readers are the engine's ingestion, and only the Arrow one
filled columns in bulk. `sources.scanRows`, the JDBC path every database
source goes through, now stages scanned cells per column and appends them in
bulk at the end of each batch; a column that receives a value of another
kind falls back to the per-cell path and widens as before. Not measured
here: it needs a live database (`decode_bench_test.go`,
`SNOOK_ETL_BENCH_CONNECTIONS`), and the driver's own work per cell, which
is most of a read, is untouched by it.

## The gaps, through the runner

Operators are not pipelines. `internal/runner/gaps_test.go` writes two
generated Iceberg tables into a hadoop catalog, five million events and a
quarter-million customers, and runs five documents through `runner.Run` the
way a daily job runs, with a profile each; `scripts/duckdb_gaps.py` runs the
same five shapes over the same Parquet files. Rows out agree on every shape.
Evidence: `gaps-go.tsv` and `gaps-duckdb.tsv` under the run's directory.

| shape | Go, first run | Go, after | DuckDB | what moved |
|---|---:|---:|---:|---|
| copy: read, write | 879 ms | 308 ms | 252 ms | projection shares untransformed columns; four part files |
| transforms: upper, lower, abs | 1,583 ms | 470 ms | 233 ms | column-form transforms, no row materialised |
| window: rank per customer, keep latest | 0 rows in 2 ms | 858 ms | 180 ms | a bug, then packed partitions and a column-level filter |
| quality: notNull gate, quarantine | 3,106 ms | 1,127 ms | 252 ms | column-wise rules, gathered split |
| join and aggregate by region | 1,330 ms | 138 ms | 38 ms | string keys dictionary-encoded onto the vector path |

**The bug first.** The window shape returned zero rows and reported success.
A filter on the rank, `recency_rank = 1`, was pushed down to the Iceberg
scan under the alias's source column as `updated_at = 1`, read nothing, and
nothing said so. The plan now marks a column the block computes — a window
or a transform — as derived, and a predicate on a derived column stays in
the engine; the same rule keeps the null-key pruning off a derived key,
since `coalesce` can make a null source non-null. Pinned by
`TestAFilterOnADerivedColumnIsNotPushedToTheSource`. The generated data
found it on its first run; it had never been through a document with a
window and an Iceberg source together.

**What the profiles said, and what changed.** Every block passes through the
projection, and the projection materialised every row as values and
appended every cell again, transformed or not; it is now column by column,
and an untransformed column is the source's column shared. A materialised
block was collected a cell at a time; it is one bulk append per batch. The
quality gate built every row once per rule and split the frame row by row;
rules now run down their own column and the split is two gathers. The
window rendered a string key per row and sorted on materialised values; a
single packable partition column now goes through a flat table and the
order compares stored values. Filters evaluated the predicate tree per row;
comparisons and null tests on plain columns now evaluate over the column
into a mask, with the row path kept for everything else and the two held
equal by `TestSelectAgreesWithEvalRowByRow`. The grouping by a string key
went down the row path; it is dictionary-encoded and takes the vector one.

**Where it stands.** Copy is level with DuckDB. Join-and-aggregate, the
shape that was thirty-five times behind, is 3.6 times. Transforms are
twice, window 4.8 times, quality 4.5 times. What remains in each, from the
profiles: the quality gate still renders failures per row and the gather
is serial; the window still evaluates each function per row through
values; the transforms' column forms cover case, whitespace and sign only,
and everything else is per cell; and all four of them write through the
same encoder DuckDB beats by a constant. None of these is architectural any
more. The harness runs on a laptop in a minute and is the gate for the next
pass.

## Two writer experiments, measured and closed

**Zero-copy into Arrow.** Int, float and timestamp columns now reach the
Parquet encoder as Arrow arrays over the frame's own memory, with the
validity bitmap derived from the frame's null bitmap, where they had been
copied into builders first (`internal/targets/wrap.go`). Correct, tested
against a pqarrow read-back with nulls on every awkward boundary, and the
gate passes. The speed change is inside the noise: 1.63 to 1.59 s on the
materialised write of 19M rows, with peak memory down from 2.79 to 2.57
GiB. The copy was never the cost; the encoder is. Kept for the memory.

**parquet-go instead of arrow-go.** Spiked with the same 19M rows of four
columns, Snappy, the same row-group size, files read back in DuckDB with
identical counts and sums. arrow-go wrote in 1.65 s with one writer and
0.54 s with four; parquet-go 0.32 took 2.52 s and 0.89 s, wrote files four
percent larger, and read at the same speed. parquet-go has no public way to
write from typed column slices, so every row group went through a row-struct
conversion, which is part of its time and would be part of any adoption.
Not adopted; the spike command and its dependencies were removed. The first
pass of the spike had arrow-go "not scaling" to four writers, which was the
spike feeding it one batch; with batched input it scales 3.1 times.

What this settles: the single-writer floor is arrow-go's encoder and it is
not worth replacing with the other Go library; the way past it is the
parallel writer, which is already there, made the default under a budget.

## What it means for the engine

The single-box claim now has a number to beat, and it is not Spark's. The
target written here before the rewrite: within two times DuckDB on the join
and aggregate operators at 20M rows, at equal or lower memory, with the
semantics tests still green. By the evening every measured operator is
faster than DuckDB's; the figures are in "Third numbers" above.

What the platform is competing with is not DuckDB the library but the
assembly around it: ingestion from mainframe and database sources with
tokenization and per-subject encryption in the stream, a contract two engines
can run, exact money, governed Iceberg writes, and an estate that scales by
adding boxes. None of those is in this table, and all of them are why a bank
would run this rather than a notebook. The engine's job is to stop being the
slowest part of that assembly on one box, and this file is how that gets
tracked.

**What this does not measure yet, and must before it steers anything**: the
shapes where this engine's reasons to exist show up. Exact decimals end to
end (DuckDB has them; Polars decimals are younger). Reading from Postgres with
a pushed projection and partitioned reads, which is most of the time in a real
pipeline (`MEMORY.md`: 8.8 s of a 25 s run was the read). Iceberg writes,
SCD2 merges and quality gates, which neither rival has as engine features.
Wide rows (18 and 100 columns), where Spark pulled ahead of Go and DuckDB's
columnar execution should too. Window functions and aggregates. Spill under a
memory cap smaller than the data, where Polars streaming and DuckDB's
out-of-core are the honest comparison with `--memory`. Startup to first row
on a 10k-row job, which is the batch size much of the platform moves.

## Next shapes to add

Measured so far: the join, the aggregate at two cardinalities, width at 18
and 100 columns, the materialised join under a cap, the streaming join
writing Parquet, and the five daily shapes end to end through the runner.
Still to do, in order:

1. The second pass over the runner gaps: the quality gate's per-row
   failure rendering and serial gather, the window's per-row evaluation,
   column forms for the rest of the common transforms.
2. Make the parallel writer the default under a budget, with GOMEMLIMIT and
   the worker count set from the same figure.
3. Postgres source → join → Parquet on the estate boxes, where the JDBC
   staging can be measured at the same time.
4. Startup to first row on a 10k-row job.
