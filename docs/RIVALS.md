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
   That is the ingestion path in artio-extract more than this engine, and the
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
`ARTIO_ETL_BENCH_CONNECTIONS`), and the driver's own work per cell, which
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

## Fourth round: function-heavy shapes

The gaps round ran five simple shapes. This round runs eight that spend their
time in the function library, through `runner.Run` against DuckDB and Polars
over the same Parquet files, 3 November 2026. `internal/runner/gaps_functions_test.go`
builds the tables (`bench.events` keeps its first six columns value for value
and adds a JSON string, an `array<string>`, more numerics and timestamps, a
date string, a free-text note, a boolean, a numeric-looking code and a constant
separator; 5,000,000 events, 250,000 customers) and runs the shapes;
`scripts/duckdb_fnbench.py` and `scripts/polars_fnbench.py` are the other two
halves, `scripts/fnbench_compare.py` is the correctness gate and
`scripts/fnbench_run.sh` the measurement. Evidence is
`docs/rivals-functions-20261103.tsv`. Method: 12 threads for DuckDB and
Polars, Go with `TargetWriters` 4 and 1, four runs of each shape in a process
of its own, the first discarded as warm-up, the median of the other three,
peak RSS from `/usr/bin/time -l` over the whole process.

The shapes:

1. **scalar_wide**: 46 transformed columns in one block: strings (upper, lower,
   trim, substring, concat_ws, lpad, replace, split_part, regexp_replace,
   regexp_extract, initcap, length, md5, sha2), datetime (date_format,
   date_trunc, datediff, add_months, unix_timestamp, year, month, dayofweek,
   to_date of a string, timestampadd, last_day), math (round, bround, abs,
   pmod, greatest, least, ln, sqrt), conditional (coalesce, nullif, nvl2, if),
   JSON (get_json_object twice), nested (array_contains, array_size,
   try_element_at, array_join, array_sort), casts (try_cast, cast).
2. **scalar_extra**: 76 more single-function columns over the families the first
   leaves out (reverse, repeat, translate, left, right, rpad, ltrim, rtrim,
   startswith, endswith, contains, instr, ascii, substring_index, hex,
   levenshtein, concat, base64, regexp_count, regexp_like, sha1, date_add,
   date_sub, quarter, weekofyear, dayofyear, hour, minute, second, weekday,
   to_timestamp, ceil, floor, exp, log10, log2, cbrt, power, signum, negative,
   atan2, degrees, cos, tanh, factorial, shiftleft, shiftright, bit_count, bin,
   div, mod, try_divide, ifnull, isnull, isnotnull, nullifzero, zeroifnull,
   array_distinct, array_max, array_min, array_position, array_remove,
   array_append, size, cardinality, try_element_at, slice, array_compact,
   casts to double, bigint, string, date).
3. **filter_heavy**: ten filters the Iceberg scan takes (ranges, `<>`, IN,
   BETWEEN on key, timestamp bounds) and seven it cannot (LIKE, RLIKE, IN,
   BETWEEN on a double, CASE, IS DISTINCT FROM, arithmetic), then three
   transforms.
4. **window_wide**: row_number, rank, dense_rank, percent_rank, cume_dist,
   ntile, lag, lead, first_value, last_value, nth_value over `cust_id` by
   `updated_at`, then `w_row_number = 1 OR (w_ntile = 4 AND amount_cents -
   w_lag > 49000)`.
5. **aggregate_wide**: 22 aggregates by region and day (count, count DISTINCT,
   sum, avg, min, max, stddev_samp, var_pop, median, percentile_approx,
   collect_set, any_value, max_by, min_by, count_if, listagg, corr, bool_and,
   bool_or, approx_count_distinct, covar_pop) with a HAVING that keeps about
   half the 2,920 groups.
6. **explode_agg**: explode the tag array, count, count DISTINCT and sum per tag.
7. **join_window_agg**: row_number per customer, keep three, join to customers,
   eight aggregates by home region.
8. **everything**: a block of 22 columns with a row_number, four pushed filters,
   three engine filters, a join to a customers block with its own transform,
   and a 22-aggregate roll-up by region and month into Parquet. Every computed
   column is consumed by an aggregate, so no engine can skip computing one.

**The gate.** Every Go output was compared to DuckDB's: same columns, same row
count, and after a full outer join on the shape's key every column equal (floats
to 1e-9 relative; listagg and collect_set sorted; approx_count_distinct below).
Go 4w, Go 1w and Polars match DuckDB on every shape they ran:

| shape | rows | columns compared | Go 4w | Go 1w | Polars |
|---|---:|---:|---|---|---|
| scalar_wide | 5,000,000 | 51 | match | match | match (49; md5, sha2 excluded) |
| scalar_extra | 5,000,000 | 84 | match | match | not run |
| filter_heavy | 106,210 | 10 | match | match | match |
| window_wide | 803,141 | 14 | match | match | match |
| aggregate_wide | 1,391 | 22 | match | match | match |
| explode_agg | 16 | 3 | match | match | match |
| join_window_agg | 8 | 8 | match | match | match |
| everything | 56 | 20 | match | match | not run |

`approx_count_distinct` is exact in the Go engine (the registry says so). It is
gated against DuckDB's exact `count(DISTINCT)` within 2%, and it equals it. The
estimators are the other way round: DuckDB's HyperLogLog is off the exact count
by 2.1% on average and 8.7% at worst, 606 of 1,391 groups over 2%, so a 2%
tolerance against DuckDB's own estimate would have failed DuckDB; Polars'
`approx_n_unique` is over 2% on a handful of groups. Neither estimator's
timing is penalised for it. `percentile_approx(price, 0.5)` equals DuckDB's
exact `quantile_disc` on every group.

**Go, 4 writers**

| shape | rows out | ms | rows/s | peak RSS |
|---|---:|---:|---:|---:|
| scalar_wide | 5,000,000 | 72,550 | 68,918 | 1,812 MB |
| scalar_extra | 5,000,000 | 74,378 | 67,224 | 1,484 MB |
| filter_heavy | 106,210 | 2,033 | 2,459,420 | 367 MB |
| window_wide | 803,141 | 6,332 | 789,640 | 2,551 MB |
| aggregate_wide | 1,391 | 12,367 | 404,302 | 3,768 MB |
| explode_agg | 16 | 5,338 | 936,680 | 2,636 MB |
| join_window_agg | 8 | 875 | 5,714,286 | 1,790 MB |
| everything | 56 | 23,101 | 216,441 | 7,471 MB |

**Go, 1 writer**

| shape | rows out | ms | rows/s | peak RSS |
|---|---:|---:|---:|---:|
| scalar_wide | 5,000,000 | 75,358 | 66,350 | 1,728 MB |
| scalar_extra | 5,000,000 | 73,046 | 68,450 | 1,346 MB |
| filter_heavy | 106,210 | 1,945 | 2,570,694 | 354 MB |
| window_wide | 803,141 | 6,280 | 796,178 | 2,533 MB |
| aggregate_wide | 1,391 | 12,376 | 404,008 | 3,395 MB |
| explode_agg | 16 | 5,513 | 906,947 | 2,660 MB |
| join_window_agg | 8 | 874 | 5,720,824 | 1,738 MB |
| everything | 56 | 23,170 | 215,796 | 7,429 MB |

**DuckDB**

| shape | rows out | ms | rows/s | peak RSS |
|---|---:|---:|---:|---:|
| scalar_wide | 5,000,000 | 6,479 | 771,724 | 9,745 MB |
| scalar_extra | 5,000,000 | 11,510 | 434,405 | 10,544 MB |
| filter_heavy | 106,210 | 92 | 54,347,826 | 261 MB |
| window_wide | 803,141 | 182 | 27,472,527 | 670 MB |
| aggregate_wide | 1,391 | 331 | 15,105,740 | 1,008 MB |
| explode_agg | 16 | 140 | 35,714,286 | 661 MB |
| join_window_agg | 8 | 88 | 56,818,182 | 846 MB |
| everything | 56 | 524 | 9,541,985 | 2,002 MB |

**Polars** (`collect(engine="streaming")` then `write_parquet`)

| shape | rows out | ms | rows/s | peak RSS |
|---|---:|---:|---:|---:|
| scalar_wide | 5,000,000 | 3,322 | 1,505,117 | 6,655 MB |
| filter_heavy | 106,210 | 87 | 57,471,264 | 880 MB |
| window_wide | 803,141 | 270 | 18,518,519 | 1,733 MB |
| aggregate_wide | 1,391 | 176 | 28,409,091 | 1,548 MB |
| explode_agg | 16 | 104 | 48,076,923 | 784 MB |
| join_window_agg | 8 | 54 | 92,592,593 | 638 MB |

Rows in are 5,000,000 on every line. Against DuckDB, Go at four writers is
11.2 times behind on scalar_wide, 6.5 on scalar_extra, 22 on filter_heavy, 35
on window_wide, 37 on aggregate_wide, 38 on explode_agg, 9.9 on
join_window_agg and 44 on everything. One writer is within 4% of four on every
shape: none of these shapes is write-bound, so the writer count does nothing
here, which is itself the finding. Go's peak memory is lower than DuckDB's and
Polars' on the two scalar shapes (they buffer the output) and higher than
DuckDB's on every other one, and than Polars' on all but filter_heavy.

**Excluded, and why.**

- `xxhash64`, `hash`, `crc32`: Spark's seeded variants have no DuckDB or Polars
  counterpart. Go's values are `xxhash64(null) = 42` and `hash(null) = 42`, as
  Spark's, but nothing here proves the other values. Not in any shape.
- `md5`, `sha2` in Polars: it has no function for either; the Polars
  scalar_wide leaves the two columns out, so it does 49 columns of work to the
  others' 51, and its figure is a floor on a like-for-like one.
- `from_json`, `json_tuple`: a struct or several columns, with no single-column
  DuckDB equivalent to compare. `json_tuple` with one field also fails to write
  (below).
- `element_at` on the tag array: Spark's ANSI `element_at` raises on an empty
  array, and a fifth of the arrays are empty. `try_element_at` stands in; both
  engines answer null past the end.
- `date_format` patterns are written as strftime for DuckDB and Polars; the
  three patterns used (`yyyy-MM-dd HH:mm`, and `yyyy-MM-dd` for to_date and
  to_timestamp) are the common ones and the gate compares the strings.
- `initcap`: DuckDB has no `initcap`, so it is the equivalent (lower-case, then
  upper-case the first letter of each space-delimited word); Polars' own
  `to_titlecase` capitalises after punctuation and is not Spark's, so Polars
  uses the same expression.
- `percentile_approx` and `approx_count_distinct` are gated as above, not for
  equality with an estimator.
- Above 31,536,000 rows the generator's `(i*7919) mod a year` repeated, so
  `updated_at` was not unique and `cust_at_first` (min_by) tied in the
  groups whose first second is held by two rows (1,709 of 2,920 at 50,000,000
  rows; DuckDB and Polars each pick their own row of the pair). The generators
  now add the lap number in microseconds, which leaves every row at or under
  31,536,000 unchanged. `p50_price` is Spark's Greenwald-Khanna
  `percentile_approx` (accuracy 10,000), which is exact only below about 5,000
  rows a group; the engine matches Spark 4.2 local[1] on every size tried
  (1,700 to 120,000 rows), and the gate accepts a few rank steps of
  DuckDB's exact `quantile_disc` once a group passes that size.
- `max_by` and `min_by` order by `event_id` and `updated_at`, which are unique,
  because the engines break ties differently (Go: the later row). Likewise
  every window orders by `updated_at`, which is unique per row, so no tie is
  left to a tie-break; `first` and `last` and `mode` were left out for the same
  reason.
- `last_value` and `nth_value` run over the whole partition in the Go engine
  (`docs/PARITY.md` section 9: the contract has no frame), where Spark's and
  DuckDB's default frame stops at the current row. DuckDB's query declares
  `ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING` for those two so
  the answers are the same question; with its default frame 9,750 of 10,000
  rows differ at 200,000 events. Polars expresses the whole-partition form
  directly.
- Aggregate over a window (`sum(x) OVER (...)`, `avg`, `count`): absent. The
  engine refuses it by name ("cannot honour transform sum"); the window shape
  has the eleven window functions the engine has and DuckDB's query has the same
  eleven.
- `date_trunc` takes the timestamp as the owning column and the unit as its
  argument, the reverse of Spark's argument order; the document and DuckDB's
  query say the same thing.
- Rounding: `round` is HALF_UP and DuckDB's is half away from zero, which are
  the same; `bround` is `round_even`. The prices are multiples of an eighth, so
  every hundredth-place tie occurs, and 5,000,000 rows agree.
- Ordering of `listagg`, `collect_set`, `array_distinct`: compared sorted.

**Fairness.** DuckDB and Polars read the Parquet data files directly. The Go
runner resolves the table through the hadoop catalog and the manifest first,
reads the same single data file through the Iceberg reader, and writes through
its own Parquet path; that is a fixed cost this round did not isolate, which
could matter only to the shortest lines (filter_heavy, join_window_agg). Go's
tables are Iceberg, DuckDB's and Polars' are the files under them. DuckDB and
Polars were run with 12 threads; Go has no thread setting and used the machine.
Polars ran its streaming engine and collected before writing. Peak RSS is the
whole process, which for the two Python engines includes the interpreter and for
every engine includes all four runs. The tables are not tuned for any engine,
and every figure is the median of three runs.

**Profiles of every shape Go loses by more than 1.5 times** (all eight; CPU
profile of one 4-writer run, `ARTIO_GAPS_CPUPROFILE`; nothing was optimised):

| shape | top 3 frames by flat time | reading |
|---|---|---|
| scalar_wide | `runtime.madvise` 9.1%, `runtime.pthread_cond_signal` 8.1%, `runtime.usleep` 6.4% | One goroutine runs the projection (119% CPU over a 73 s run) and evaluates a cell at a time: `transforms.Apply` is 57% cumulative, allocation 17%, and the rest of the top is the runtime waking and parking threads around it. Inside it, `date_format`, `to_date` and `to_timestamp` tokenise their pattern per cell, and `validateCount` builds a map literal per token: 11.5% of the run is `tokenizePattern`. |
| scalar_extra | `runtime.pthread_cond_signal` 9.8%, `runtime.madvise` 9.5%, `runtime.usleep` 6.0% | The same: `projection.apply` 61%, `transforms.Apply` 51%, regexp-backed functions (`regexp_like`, `regexp_count`) 6%. |
| filter_heavy | `regexp.(*Regexp).tryBacktrack` 17.2%, `runtime.pthread_cond_signal` 17.2%, `regexp.(*inputString).step` 9.8% | The residual filter runs LIKE and RLIKE per row through Go's backtracking regexp: 34% of the run, and the 22x is mostly the 1.4 s `predicate.KeepRows`. |
| window_wide | `transforms.orderLess.func2` 12.9%, `transforms.evalPartition` 9.1%, `transforms.packedPartitions` 8.7% | The window sorts each partition with a comparator over stored values and then evaluates eleven functions per row; `ComputeWindow` is 61%, of which `partitionRows` 39%. |
| aggregate_wide | `runtime.madvise` 17.7%, `frame.(*Column).fixedAt` 15.5%, `aggregate.(*accumulator).addRow` 8.0% | DISTINCT, arguments and the other new aggregates are on the row path (`PARITY.md` section 8): `applyRows` is 63%, reading each cell through `RowInto` and `Column.At`. |
| explode_agg | `runtime.mapaccess2_faststr` 16.9%, `runtime.scanObject` 9.6%, `runtime.madvise` 7.1% | `count(DISTINCT)` keeps a string-keyed map per group on the row path; the explode makes about 10 million rows through it. |
| join_window_agg | `transforms.evalPartition` 9.5%, `runtime.pthread_cond_signal` 7.8%, `runtime.scanObject` 7.8% | Short (1.1 s): window 28%, aggregate 25%, the 5,000,000-row read and projection the rest. |
| everything | `runtime.memmove` 9.2%, `runtime.memclrNoHeapPointers` 5.9%, `runtime.scanObject` 5.2% | The scalar block again (`projection.apply` 44%, `transforms.Apply` 38%, of which the date parsers 11%, JSON decode 7% and `round` 6%), then GC scanning the cell values it allocates. |

**What the round says.** The earlier rounds said the operators were level or
ahead and the pipeline was a small multiple behind; for plain columns that
still holds. For functions it does not: the engine evaluates the function
library cell by cell, on one goroutine, allocating as it goes, and that costs
between 6 and 44 times DuckDB, with Polars ahead of DuckDB on five of the six
shapes it ran (1.06 to 1.95 times) and behind it on window_wide (270 ms to 182). The correctness is the other half of
the news: 51 + 84 columns of functions and 22 aggregates agree with DuckDB on
5,000,000 rows, so the library is right where it runs, and what is left is
speed. The first things the profiles name are the per-cell pattern
tokenisation in the date functions (11% of scalar_wide for a one-line fix), a
column form for the common string and math functions, the row path for
DISTINCT and the new aggregates, and running the projection on more than one
goroutine.

**Engine findings.** Expressions that errored, panicked or answered wrongly.
None was worked around in the shapes except by leaving the expression out;
`TestGapsFunctionFindings` reruns them.

- `cast(price, 'decimal(12,2)')`, `try_cast(price, 'decimal(12,2)')` and
  `decimal(price, 12, 2)` on a double column panic the planner:
  `frame: decimal(0,0) is not a type`. `projectedFields` builds the output
  field from the input column's precision and scale, which a double has none
  of (`internal/runner/stream.go`, the `KindDecimal` branch).
- `json_object_keys(payload)` panics: `frame: a list column needs Field.Elem`.
- `json_tuple(payload, 'k')` with one field fails the write: `WRITE_FAILED:
  cannot write struct type ... with no children field to parquet`.
- `split(email, '@')` runs and returns an empty string in a string column; the
  array is lost. (`array_sort`, `array_distinct` and the other array functions
  that take an array keep their element type and are right.)
- `coalesce(amount_cents, 0)`, `nvl`, `ifnull` and `nullif` over a bigint column
  answer a string column (text such as `'-15433'`), and `coalesce(price, 0.5)`
  over a double answers `'5'` for 5.0. The values are right and the type is
  wrong, which a downstream numeric aggregate refuses: `sum` of such a column
  fails `DATATYPE_MISMATCH: sum needs a numeric column, "amount_c" is a
  string`. The comparison here casts DuckDB's side to text.
- `if(1, 2)` with a numeric owning column fails with a typed
  `DATATYPE_MISMATCH`, as Spark's would; not a bug, listed because the family
  needs a boolean column.
- `last_value` and `nth_value` answer over the whole partition (documented in
  `PARITY.md`), not Spark's default frame.
- Aggregate-over-window is a typed refusal, not a wrong answer.

### Fourth round, second measurement

The same eight shapes, the same data, the same harness, rerun sequentially on
3 November 2026 after four fixes landed (below). Evidence:
`docs/rivals-functions-20261103-r2.tsv`; the first measurement stays in
`docs/rivals-functions-20261103.tsv`. Method as above: 12 threads for DuckDB
and Polars, Go at `TargetWriters` 4 and 1, four runs per shape in a process of
its own, the first discarded, the median of the other three, peak RSS from
`/usr/bin/time -l`. Where this section and the first measurement disagree
(window frame, null order, the type of `coalesce`, decimal casts, the
refusal of aggregate over a window), this section is current.

| shape | Go 4w before ms | Go 4w after ms | DuckDB ms | Polars ms | before / DuckDB | after / DuckDB | speed-up |
|---|---:|---:|---:|---:|---:|---:|---:|
| scalar_wide | 72,550 | 5,850 | 6,313 | 3,957 | 11.2 | 0.93 | 12.4 |
| scalar_extra | 74,378 | 7,396 | 9,167 | not run | 6.5 | 0.81 | 10.1 |
| filter_heavy | 2,033 | 615 | 91 | 86 | 22 | 6.8 | 3.3 |
| window_wide | 6,332 | 264 | 180 | 543 | 35 | 1.5 | 24.0 |
| aggregate_wide | 12,367 | 460 | 335 | 181 | 37 | 1.4 | 26.9 |
| explode_agg | 5,338 | 788 | 142 | 109 | 38 | 5.5 | 6.8 |
| join_window_agg | 875 | 145 | 89 | 57 | 9.9 | 1.6 | 6.0 |
| everything | 23,101 | 5,920 | 532 | not run | 44 | 11.1 | 3.9 |

"Before / DuckDB" uses DuckDB's time from the first measurement, "after /
DuckDB" the second. DuckDB's own time moved by 3% or less except scalar_extra
(11,510 ms then, 9,167 now), so the comparison is not the rival's noise.
Polars' window_wide went from 270 ms to 543 because its expression now
computes the peer-frame `last_value` and `nth_value` (two more window
evaluations over `cust_id, updated_at`) instead of the cheaper whole-partition
form.

**Correctness.** Every Go output was compared to DuckDB's by
`scripts/fnbench_compare.py`, same tolerances as the first measurement. Go 4w,
Go 1w and Polars match on every shape they ran:

| shape | rows | columns compared | Go 4w | Go 1w | Polars |
|---|---:|---:|---|---|---|
| scalar_wide | 5,000,000 | 51 | match | match | match (49; md5, sha2 excluded) |
| scalar_extra | 5,000,000 | 84 | match | match | not run |
| filter_heavy | 106,210 | 10 | match | match | match |
| window_wide | 803,141 | 14 | match | match | match |
| aggregate_wide | 1,391 | 22 | match | match | match |
| explode_agg | 16 | 3 | match | match | match |
| join_window_agg | 8 | 8 | match | match | match |
| everything | 56 | 20 | match | match | not run |

Polars matched window_wide only after its expression was changed with the
other two: `last_value` is the last row of the current `(cust_id, updated_at)`
peer group and `nth_value(2)` is null until the frame, which ends at the last
peer, holds two rows (`scripts/polars_fnbench.py`).

**Go, 4 writers**

| shape | rows out | ms | rows/s | peak RSS |
|---|---:|---:|---:|---:|
| scalar_wide | 5,000,000 | 5,850 | 854,701 | 3,617 MB |
| scalar_extra | 5,000,000 | 7,396 | 676,041 | 3,704 MB |
| filter_heavy | 106,210 | 615 | 8,130,081 | 329 MB |
| window_wide | 803,141 | 264 | 18,939,394 | 1,627 MB |
| aggregate_wide | 1,391 | 460 | 10,869,565 | 3,778 MB |
| explode_agg | 16 | 788 | 6,345,178 | 2,631 MB |
| join_window_agg | 8 | 145 | 34,482,759 | 661 MB |
| everything | 56 | 5,920 | 844,595 | 5,234 MB |

**Go, 1 writer**

| shape | rows out | ms | rows/s | peak RSS |
|---|---:|---:|---:|---:|
| scalar_wide | 5,000,000 | 11,491 | 435,123 | 2,235 MB |
| scalar_extra | 5,000,000 | 14,039 | 356,151 | 2,195 MB |
| filter_heavy | 106,210 | 604 | 8,278,146 | 298 MB |
| window_wide | 803,141 | 248 | 20,161,290 | 1,620 MB |
| aggregate_wide | 1,391 | 450 | 11,111,111 | 3,791 MB |
| explode_agg | 16 | 822 | 6,082,725 | 3,005 MB |
| join_window_agg | 8 | 145 | 34,482,759 | 614 MB |
| everything | 56 | 5,922 | 844,309 | 5,120 MB |

**DuckDB**

| shape | rows out | ms | rows/s | peak RSS |
|---|---:|---:|---:|---:|
| scalar_wide | 5,000,000 | 6,313 | 792,016 | 12,056 MB |
| scalar_extra | 5,000,000 | 9,167 | 545,435 | 12,270 MB |
| filter_heavy | 106,210 | 91 | 54,945,055 | 291 MB |
| window_wide | 803,141 | 180 | 27,777,778 | 608 MB |
| aggregate_wide | 1,391 | 335 | 14,925,373 | 878 MB |
| explode_agg | 16 | 142 | 35,211,268 | 722 MB |
| join_window_agg | 8 | 89 | 56,179,775 | 874 MB |
| everything | 56 | 532 | 9,398,496 | 1,682 MB |

**Polars** (`collect(engine="streaming")` then `write_parquet`)

| shape | rows out | ms | rows/s | peak RSS |
|---|---:|---:|---:|---:|
| scalar_wide | 5,000,000 | 3,957 | 1,263,584 | 6,510 MB |
| filter_heavy | 106,210 | 86 | 58,139,535 | 893 MB |
| window_wide | 803,141 | 543 | 9,208,103 | 1,683 MB |
| aggregate_wide | 1,391 | 181 | 27,624,309 | 1,561 MB |
| explode_agg | 16 | 109 | 45,871,560 | 817 MB |
| join_window_agg | 8 | 57 | 87,719,298 | 664 MB |

Rows in are 5,000,000 on every line. Go at four writers is now ahead of DuckDB
on scalar_wide (0.93) and scalar_extra (0.81), within 1.7 times on window_wide,
aggregate_wide and join_window_agg, and ahead of Polars on window_wide (264 ms
to 543); it is behind Polars by 1.5 times on scalar_wide, 2.5 on aggregate_wide
and join_window_agg and 7.2 on explode_agg. Peak memory on the two scalar
shapes rose (from 1.5 to 1.8 GB to 3.6 to 3.7 GB) and is still a third of
DuckDB's; elsewhere it is as before, above DuckDB's. The writer count now
matters on the two scalar shapes (one writer takes twice as long, 11.5 s
against 5.9 s and 14.0 s against 7.4 s) because the projection is fast enough
for the write to set the pace; on the other six it still does nothing.

**What changed, by area.**

- *Projection* (`internal/transforms/colapply.go`, `internal/runner/parallel.go`).
  The column, not the cell, is the unit of evaluation. `EvalColumn` does once
  per call everything that does not depend on the row: the registry lookup,
  the resolution of column arguments, the conversion of literal arguments (a
  pattern, a width, a date format, which is where the per-cell tokenising
  went), whether nulls can poison the result, and the output storage (one
  `[]int64` or `[]string` and a null bitmap). Functions with a hand-written
  column kernel run on it; the rest go through a generic path that still calls
  the per-cell implementation without allocating an argument list, a row or an
  output value per cell. `Apply` stays the definition and the conformance suite
  pins both to it. The projection stage then runs on a pool of workers across
  all cores: batches are grouped into morsels, a batch bigger than a morsel is
  cut into pieces by the worker that takes it, the feeder holds a bounded token
  per morsel in flight, and results come out in arrival order (an error
  delivers the batches before it and nothing after, the prefix a serial run
  gives).
- *Predicate* (`internal/predicate/like.go`). LIKE and ILIKE are compiled once
  per pattern and classified into no-wildcard, prefix, suffix and infix (plain
  string operations) and a glob matcher that backtracks only on `%`; no regular
  expression engine is involved, and the answers are those of the `(?s)^...$`
  regexp it replaced (`_` is one character, not one byte; the escape may
  precede only `%`, `_` or itself, anything else is an error, as Spark's).
  RLIKE and the other predicates run column-wise.
- *Window* (`internal/transforms/window_plan.go`, `window_sort.go`). One plan
  per OVER clause: a permutation of the frame's rows grouped by partition and
  ordered inside each, the partition boundaries and the peer-group starts, so
  the sort is paid once however many functions the block declares, and runs of
  whole partitions are evaluated in parallel. The order is a typed sort: the
  order column is lowered to an unsigned 64-bit key whose numeric order is the
  column's and `(key, row)` pairs are sorted, small groups by comparison and
  large ones by an LSD radix sort that skips the byte positions on which all
  keys agree; ties keep input order in both directions. Aggregates over a
  window run on the same plan as running values over the default frame.
- *Aggregate* (`internal/aggregate/vector_ext.go`). The aggregates beyond the
  fused five (variance and the statistics, `corr`, `any_value`, `max_by`,
  median, the sketch, the collectors, and DISTINCT) move from the row path to
  the vector path. They cannot merge per-worker partials (a streaming variance
  is a function of arrival order), so a plan holding any of them takes the
  hash-partitioned division, in which a group's rows reach one worker in row
  order; each is computed once in the row path's order, so the answer does not
  depend on the worker count. State is one slice per aggregate indexed by group
  id, grown by append, not an object per group.

**Semantic changes that came with it** (`docs/PARITY.md` sections 8 and 9):

- Window null order is Spark's default: nulls are the smallest values, first
  under ASC and last under DESC. The engine had sorted them as larger.
- `last_value` and `nth_value` answer over Spark's default frame (RANGE
  UNBOUNDED PRECEDING to CURRENT ROW, peers included): `last_value` is the last
  peer's value and `nth_value(k)` is null until the frame holds k rows. They
  answered over the whole partition before, so the first measurement's
  `ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING` in the DuckDB
  query and its "whole partition" note no longer apply.
- Aggregates over a window (`sum`, `avg`, `count`, `min`, `max`) are supported
  over the same frame; the first measurement listed them as a typed refusal.
- The `coalesce` family returns the common type of its arguments, not a string
  (the finding above); `sum` over its result works.
- Decimal casts honour the target precision and scale (the planner panic on
  `cast(price, 'decimal(12,2)')` above).

**Explicit null order in the DuckDB queries.** DuckDB defaults to NULLS LAST in
both directions; Spark and the Go engine put nulls first under ASC and last
under DESC. The DuckDB window query now says `ORDER BY updated_at ASC NULLS
FIRST` and its `last_value` and `nth_value` use that default frame, so both
engines compute the same thing. `updated_at` is unique and has no nulls in
this data, so the clause does not change the answers here; it makes the query
state what the engine does.

**What is left.** Superseded by the third measurement below, which lists what remains after the scan and pipeline change.

**Fairness.** As in the first measurement: DuckDB and Polars read the Parquet
data files directly, while the Go runner resolves the Iceberg table through the
hadoop catalog and the manifest first, reads the same data file through the
Iceberg reader and writes through its own Parquet path. That fixed cost matters
most to the shortest lines (filter_heavy, window_wide, join_window_agg). The
tables are not tuned for any engine and every figure is the median of three
runs.

### Fourth round, third measurement

The same eight shapes, the same data and harness, rerun in full and
sequentially on a quiet machine on 3 November 2026 after a scan and pipeline
change landed (below). Evidence: `docs/rivals-functions-20261103-r3.tsv`, which
now carries a `matches_duckdb` column; the earlier two stay in
`docs/rivals-functions-20261103.tsv` and `docs/rivals-functions-20261103-r2.tsv`.
Method as before: 12 threads for DuckDB and Polars, Go at `TargetWriters` 4
and 1, four runs per shape in a process of its own, the first discarded, the
median of the other three, peak RSS from `/usr/bin/time -l`. Polars was not run
on scalar_extra and everything.

| shape | Go 4w first ms | Go 4w second ms | Go 4w third ms | DuckDB ms | Polars ms | third / DuckDB | output vs DuckDB |
|---|---:|---:|---:|---:|---:|---:|---|
| scalar_wide | 72,550 | 5,850 | 5,778 | 5,063 | 3,548 | 1.14 | MATCH |
| scalar_extra | 74,378 | 7,396 | 7,446 | 7,677 | not run | 0.97 | MATCH |
| filter_heavy | 2,033 | 615 | 200 | 90 | 81 | 2.2 | MATCH |
| window_wide | 6,332 | 264 | 267 | 178 | 539 | 1.5 | MATCH |
| aggregate_wide | 12,367 | 460 | 365 | 335 | 174 | 1.1 | MATCH |
| explode_agg | 5,338 | 788 | 291 | 143 | 107 | 2.0 | MATCH |
| join_window_agg | 875 | 145 | 107 | 89 | 54 | 1.2 | MATCH |
| everything | 23,101 | 5,920 | 733 | 548 | not run | 1.3 | MATCH |

All 16 Go comparisons (4 writers and 1 writer, eight shapes) match DuckDB's
output; Polars matches on the six shapes it ran.

**Read scalar_wide plainly.** Go's time did not move (5,850 ms, now 5,778).
DuckDB's did: 5,063 ms in this run against 6,313 in the second. So the
Go/DuckDB ratio on that shape went from 0.93 to 1.14 with Go unchanged; the
earlier "ahead of DuckDB" on scalar_wide was in part a slow DuckDB run, and
this run says Go is 14% behind. scalar_extra (0.97) is level within noise.

**Go, 4 writers vs DuckDB, peak RSS (MB)**

| shape | Go 4w | DuckDB |
|---|---:|---:|
| scalar_wide | 4,148 | 12,748 |
| filter_heavy | 1,086 | 268 |
| aggregate_wide | 3,896 | 864 |
| explode_agg | 3,404 | 670 |
| everything | 4,031 | 1,692 |

**What changed, by area.** The scan agent diagnosed the three slow shapes
before changing anything; its per-stage figures at the second measurement:
filter_heavy 615 ms was 552 ms of scan; explode_agg 788 ms was 445 ms scan, about
190 ms of serial explode and 111 ms of aggregate; everything 5,920 ms was
2,440 ms of scan collecting raw columns, 1,400 ms of whole-frame projection and
1,900 ms of aggregate, which had fallen off the vector path because `max` over a
string was not vectorised.

- *Parallel row-group Parquet reader for Iceberg*
  (`internal/sources/iceberg_fast.go`). iceberg-go still plans the files, but the
  data is read by row group, with row groups of all files decoded concurrently
  a bounded number at a time and delivered in file order. Only the projected
  columns are decoded, and row groups whose int and long column statistics
  prove no row can satisfy a declared filter are skipped unread. Each task whose
  Parquet schema does not match the table's (schema evolution, delete files, no
  field ids, a non-Parquet format, struct projections) falls back to iceberg-go
  for that file alone, in its place in the order. Kill switch:
  `ARTIO_ICEBERG_FASTSCAN=0`.
- *Window blocks computed once, the rest streamed*
  (`internal/runner/window_twopass.go`). The window is computed once over the
  columns it needs, and everything else in the block runs per morsel instead of
  over a whole held frame. When a downstream filter names only window columns
  and the source can replay, a first pass reads just the window's columns,
  computes the windows and the filter and keeps which rows survive; a second
  pass reads everything and runs the other columns over the survivors only.
  Kill switch: `ARTIO_NO_TWOPASS=1`.
- *Generator on the worker pool.* The explode no longer runs serially; it uses
  the same pool as the projection.
- *`frame.Collect` fills once at final size* instead of growing and copying
  while it collects.
- *Vectorised min/max over string, date and timestamp* in the aggregate, so a
  plan with `max` over a string stays on the vector path.

**Behaviour notes.**

- Filters the scan can be given are now evaluated by the engine's own
  predicates on the worker that decoded the batch, so what survives is what the
  engine means (the same predicates that already ran on what Iceberg could not
  state).
- When a downstream filter names only window columns, scalar columns are no
  longer evaluated for the rows it drops. An error that a dropped row would
  have raised (a cast of a bad value, say) is therefore no longer raised. Spark
  behaves the same way under predicate pushdown.
- Two kill switches restore the earlier paths: `ARTIO_ICEBERG_FASTSCAN=0` and
  `ARTIO_NO_TWOPASS=1`.

**Memory.** The parallel row-group read-ahead raised peak RSS on several
shapes. On the scalar shapes Go is still about a third of DuckDB's (4,148 MB to
12,748 on scalar_wide); on the small-output shapes it is 1.5 to 5 times
DuckDB's (filter_heavy 4.1x, aggregate_wide 4.5x, explode_agg 5.1x, everything
2.4x).

**Daily shapes, rechecked** (median ms, second to third): copy 293 to 299,
transforms 409 to 429, window 332 to 253, quality 1,015 to 940, join_agg 139 to
119. copy and transforms are writer-bound and the differences are within noise,
but they are not strictly "no slower"; the other three are faster.

**What is left.**

- filter_heavy (2.2x) and explode_agg (2.0x) are bound by arrow-go's byte-array
  decode, which is outside this repository, and, for explode_agg, by the
  exploded frame being collected and then copied again by the aggregate's hash
  partitioning. A streaming aggregate with partial states would remove that
  copy.
- Peak RSS: reduce the read-ahead's and the collected frames' footprint.

## Fifth round: four engines at five million rows

4 November 2026. The Go engine, the PySpark engine on Spark 4.2, DuckDB and Polars
over thirteen shapes at 5M rows, including Spark as a measured engine and the
first Postgres, EBCDIC, Iceberg-merge and quality-gate shapes. Full write-up:
`docs/COMPARISON-20261104-history.md`; raw numbers `docs/rivals-5m-20261104.tsv`;
harness `scripts/rivals5m_run.sh`, documents `bench/rivals5m/docs/`.

(Superseded for the Go engine's standing by the sixth measurement below; the paragraph is the round as first measured.)

In one paragraph: every output matched the Go engine's row for row (39 output
comparisons, scd2 across 5,350,000 versions); Polars and DuckDB are fastest on
every query shape except Postgres ingestion (a tie with Go), the Go engine is
1.0 to 3.0x DuckDB on ten of eleven shapes and 4.0x on the quality gate, Spark
in local mode is the slowest on all eleven and pays about 3.5 s of session start,
and Spark is fastest on the Iceberg merge, which DuckDB and Polars cannot do.
For ebcdic_ingest the Go column is the Artio two-stage pipeline: `artio-extract`
decodes the copybook file to Parquet (2.04 s default, 0.67 s with 12 decode workers,
7.5M records/s), the engine reads that Parquet and writes the Spark run's target (3.2 to
3.7 s); the two stage times are reported side by side and sum to 4,331 ms ("sequential
today", within 1% of Spark's 4,370 ms Cobrix stage) with the 12-way decode, because the
hand-off is Parquet files today. The designed hand-off is a stream, whose wall time
would be bounded by the slower stage, which is now the engine's Iceberg write (3.2 to
3.7 s for 5M rows by 18 columns); that is not measured. The earlier figures in this
section (extract 15.6 s and 3.13 s, sum 6,618 ms, Spark 4,222 ms) were the old
decoder; the converter in `artio-decode` was rewritten on the evening of 4 November
(column-at-a-time lookup-table decode, zero-copy Arrow, coalescing Parquet writer;
kill switch `ARTIO_DECODE_FAST=off`) and the shape re-measured, Spark moving from 4,222
to 4,370 ms between sessions (machine load). The extract is no longer the bottleneck for
mainframe files; the engine's Iceberg write path is, as in scalar_wide. The round found three Go bugs, listed in section 9
of the comparison.

### Twelfth measurement (2026-11-06, morning): the remaining engine items, and memory

The list from the day before, worked through in parallel worktrees and merged: `to_date`
and `to_timestamp` over an integer owner take the parse kernel, and the pattern `yyyyMMdd`
compiles at all (the kernel refused a four-digit year next to a numeric field, so even the
string case ran per row; `7facb68`); the aggregate finish sorts each group once for median
and percentile_approx of the same column and reuses the sketch's buffers, the GK port
untouched (`61e69ac`); a large column chunk with an offset index decodes in page ranges in
parallel (`036c154`); the ranking and navigation window columns of one plan are evaluated
in one interleaved pass (`c8c42f7`); each column goroutine compresses its own last page
instead of arrow-go doing all of them serially at row-group close, and the sink keeps
large buffers instead of copying them (`b760122`). Also: the harness now applies the
engine's collector policy (`edd6507`), because `ARTIO_GOGC` and `ARTIO_MEMORY_LIMIT` were
applied only by the CLI and the GC experiments reported with the eleventh measurement had
measured nothing. Not done, with reasons: group-range tasks inside a partition's finish
(twelve balanced partitions already end within 3 ms; nothing to overlap), a radix sort
for the median (12 to 18% on a 1,400-value group, not worth its code), writing owned
buffers past the bufio (no gain).

Go, Polars and DuckDB, REPS=4, medians of the last three, every comparison MATCH (14 of
14, Postgres included). Load 6 to 9 throughout (the indexing daemon again). Rows in
`docs/rivals-5m-20261104.tsv` (`round` = 12).

| shape | Go, eleventh | Go, now | Polars | DuckDB | Go RSS MB | Polars RSS MB | DuckDB RSS MB |
|---|---:|---:|---:|---:|---:|---:|---:|
| scalar_wide | 2,513 | **2,290** | 4,097 | 6,278 | 8,245 | 8,822 | 9,310 |
| filter_heavy | 86 | 90 | **87** | 91 | 886 | 875 | 269 |
| window_wide | 159 | **139** | 534 | 172 | 2,520 | 1,531 | 634 |
| aggregate_wide | 183 | **169** | 193 | 334 | 1,255 | 1,555 | 866 |
| explode_agg | 103 | **106** | 110 | 143 | 741 | 760 | 866 |
| join_window_agg | 70 | 73 | **55** | 89 | 669 | 619 | 913 |
| quality_gate | 183 | 185 | **129** | 244 | 2,180 | 1,342 | 1,131 |
| everything | 404 | **384** | n/a | 537 | 3,188 | n/a | 2,198 |
| ebcdic_ingest, single stage | 1,077 | **557** | no reader | step two alone 402 | 1,731 | n/a | 1,422 |
| postgres_ingest, 8 readers | 1,449 (7th) | **1,408** | 1,545 | 1,431 | 923 | 2,018 | 558 |
| postgres_join_agg, 8 readers | 197 (7th) | 189 | 243 | **154** | 224 | 353 | 252 |

Ahead of or level with Polars on seven of nine shared shapes now (aggregate_wide crossed:
169 against 193), still behind on the two decided ones (quality_gate, the zstd encoder;
join_window_agg, pipeline fusion). The EBCDIC single stage is 7.3x Spark's Cobrix stage
(557 against 4,092). postgres_join_agg stays 1.23x DuckDB, the one shape DuckDB still leads
by more than noise; its read is 8 partitioned JDBC readers and the rest is the same stage
hand-offs as join_window_agg.

**Memory, measured properly.** Peak RSS on every shape is the collector's heap goal, which at
the default GOGC is twice the live set: from `GODEBUG=gctrace=1`, quality_gate 1,056 MB live
after collection against 2.1 GB RSS, window_wide 1,052 against 1.58 GB, aggregate_wide 656
against 1.29 GB, filter_heavy 437 against 874 MB. The knobs, on four shapes, interleaved
with the default:

- GOGC=50: RSS 13 to 28% lower, time 15 to 20% higher on three of four shapes. Not taken.
- GOGC=75: RSS 4 to 10% lower, time 5 to 8% higher. Not taken.
- Read-ahead 2 and 2 (`ARTIO_FAST_AHEAD`, `ARTIO_FAST_CHAN`): neutral but on aggregate_wide
  (RSS 14% lower, time the same). Not changed; the gain is one shape.
- Reader batches of 64K rows: filter_heavy RSS 10% lower, elsewhere neutral. Not changed.
- Pages of 256 KiB (`ARTIO_PQ_PAGE_SIZE`): quality_gate 171 to 152 ms and RSS 9% lower,
  window_wide RSS 16% lower, at 28 to 30% more output bytes on the narrow tables (the page
  index grows with the page count and zstd sees less at a time); scalar_wide and the EBCDIC
  stage unchanged in time. The default stays 1 MiB: output bytes are paid on every read for
  the life of the table, 20 ms once. The knob and this table are the record.

So the memory column is the live set, and the live set is the reader's read-ahead, the
writer's pages and compressors, and for the window the whole frame plus its plan and
outputs. Against Polars the engine holds about the same on filter_heavy, explode_agg and
aggregate_wide, 1.4x on window_wide and 1.6x on quality_gate; against DuckDB 1.3 to 4x on
the small-output shapes. Reference-counted column storage (the pooling the ownership rule
rules out today, see `internal/frame/ownership.go`) would cut the reader's share and is
parked: several days for a fraction of a column that is already close to Polars.

### Eleventh measurement (2026-11-05, evening): against Polars

With DuckDB met on every shared shape, the same afternoon continued against Polars,
re-measured on this machine rather than taken from the seventh round (its figures had
moved by 3 to 15% either way). Landed: the named casts (`date`, `timestamp`, `string`,
`boolean`, `double`, `float`) take the cast kernel instead of the per-row path, which was
350 ms of CPU in aggregate_wide (`36374b1`); Iceberg writers open one at a time as rows
and bytes arrive, so a small output is one file and a short, wide one still spreads
(`f46cd73`, `26f5efb`); the zstd codec is re-registered without klauspost's all-literal
entropy pass, 11% faster at the same bytes (`3fd4287`); a string column laid out end to
end goes into Arrow without a copy (`3fd4287`); and the streaming aggregate hands its
groups to the target a partition at a time instead of as one merged frame (`3a0c2f3`).

That last one changes the order of an aggregate's output rows: by partition, then by
first appearance within the partition, rather than by first appearance overall, so the
order depends on the worker count. Checked before it was done: the engine writes Iceberg
tables (through the hadoop, REST, Polaris, Unity, Glue, BigLake, SQL and Hive catalogs,
which is how Databricks, Snowflake, BigQuery, Trino and the rest read them) and CSV,
JSONL or Parquet files; none of them carries a row order, no run manifest or snapshot
property hashes output rows, the CDC sinks never carry an aggregate, and the comparison
gate matched every output against DuckDB and Polars after the change. The one visible
effect is the row order inside an aggregate's output files. The rows, and the order
within a partition, are deterministic.

Go, Polars and DuckDB, REPS=4, medians of the last three, 12 of 12 comparisons MATCH.
Machine under the same indexing load as the tenth (load 6 to 10). Rows in
`docs/rivals-5m-20261104.tsv` (`round` = 11).

| shape | Go | Polars | DuckDB | Go / Polars | Go RSS MB | Polars RSS MB |
|---|---:|---:|---:|---:|---:|---:|
| scalar_wide | **2,513** | 3,460 | 6,385 | 0.73x | 7,563 | 8,937 |
| filter_heavy | **86** | 88 | 89 | 0.98x | 889 | 859 |
| window_wide | **159** | 518 | 177 | 0.31x | 2,614 | 1,631 |
| aggregate_wide | 183 | **177** | 334 | 1.03x | 1,310 | 1,665 |
| explode_agg | **103** | 108 | 141 | 0.95x | 742 | 735 |
| join_window_agg | 70 | **55** | 89 | 1.27x | 671 | 590 |
| quality_gate | 183 | **129** | 246 | 1.42x | 2,257 | 1,309 |

Ahead of or level with Polars on five of its seven shapes; behind on two, each for a
reason that was measured and decided rather than left:

- **quality_gate is the zstd encoder.** Encoding is 60% of the shape's CPU. klauspost's Go
  zstd runs at about 315 MB/s on these pages (350 without the entropy option) where the C
  library Polars links runs at about 700 at the same level, and the files are the same size
  (42 MB ours, 45 MB Polars', 4 files against 1). A cgo codec behind a build tag would close
  most of the gap and arrow-go accepts one (`compress.RegisterCodec`), and it was declined:
  the engine's claim is one static binary that runs anywhere, and a faster build that needs a
  C toolchain is not that binary. Level 1 was measured too: 20% more bytes for 9% of time,
  not taken. snappy per table stays available through `write.parquet.compression-codec`
  (5 to 8 ms here, 2.8x the bytes). The GC runs reported with it at the time were void
  (ARTIO_GOGC was applied only by the CLI, not by the harness; corrected in the twelfth
  measurement below).
- **join_window_agg's 15 ms is spread thin**: read 21 ms, the collect for the window 6, the
  window plan 15, then a filter, a join and an aggregate whose hand-offs between stages cost
  more than their work on a 750K-row tail. Closing it means fusing those stages into one
  morsel pass, a change to the runner's pipeline model rather than a tuning; recorded here
  as the known gap, not started.
- **aggregate_wide** is a tie, and what remains in it is real work: Spark's
  percentile_approx sketch replicated for bit-identity, an exact median sort, and listagg
  building 9 MB of strings. Its twelve shards finish within 3 ms of one another, so the
  streamed output overlaps nothing here; the byte-aware ramp, which lets its 9 MB listagg
  column encode on several writers instead of one, is what took the 18 ms tail.

### Tenth measurement (2026-11-05, afternoon): parity or better against DuckDB on every shared shape

The fourth wave of the day went after the four shapes still behind DuckDB (filter_heavy,
window_wide, join_window_agg, quality_gate), from traces rather than profiles: on this Mac a
multi-threaded pprof charges a third of its samples to runtime wake-ups that `/usr/bin/time`
shows are not there (0.38 s of system time against a claimed 1.7 s), so each shape was
profiled on one thread (`GOMAXPROCS=1`, exact attribution) and traced for its critical path
(`R5M_TRACE`, the harness's new runtime/trace hook; `go tool trace -d=parsed` and forty
lines of Python give the phase timeline per goroutine family). What the traces said, and
what was done:

- **The Parquet writer encoded a row group one column at a time on one goroutine.** Four
  writers used four cores of twelve, and quality_gate's wall time was the writer count (254
  ms at four, 184 at eight). A file of scalars and lists of scalars now goes through
  arrow-go's buffered row group with a goroutine per column, fed batch by batch as the
  batches arrive, and the file is byte for byte the serial file (`578c4cc`, `5c30644`; a
  test compares the bytes across row groups of every flat kind and of list columns with
  null, empty and null-element lists; `ARTIO_PQ_PARALLEL_COLS=0` restores the old path).
  quality_gate 254 to 180 ms at four writers; one writer 737 to 270.
- **Window partitioning was memory-bound.** The per-bucket grouping read the key, the
  order column and the hash at random positions of a five-million-row frame, and its CPU
  doubled when parallel. One flat fixed key with a fast order now carries 24-byte records
  through the scatter and derives the peer flags from the sorted pairs (`a36fbe1`):
  buildPlan 43 to 18 ms in the package benchmark, identical `perm`, `starts` and `peer` to
  the generic path by test. A block's window columns are computed concurrently over the
  shared plan instead of one after another (`a4318d5`).
- **Predicates.** The ten block filters of filter_heavy cost 53 ms of CPU per run in mask
  plumbing, not comparisons: a column-vs-literal conjunct is now ANDed straight into the
  live set, branch-free (`341791c`; 22 ms). Integer arithmetic and searched-CASE
  comparisons have column kernels that decline the batch on an overflow or a zero divisor
  so the row path raises the identical error (`3096a85`; window_wide's
  `amount_cents - w_lag > 49000` from about 90 ns to 1.5 ns per row). Kernel-shaped
  arithmetic ranks ahead of LIKE and RLIKE in a conjunction, so the regexes see fewer rows
  (`dee7995`), and a passthrough no longer re-evaluates the filters its block's read took
  whole (`4253f9a`).
- **The fast reader admits two row groups at first and grows every second starvation**
  (`184443e`): on one file of five 1M-row groups the fifth group had started at 54 ms of a
  94 ms run.
- **Measured and not taken.** A copy-free string decode (the memmove and malloc went away
  and the time moved to first-touch page faults and GC marking of the cells; the lake has
  no dictionary pages; left on branch `perf/string-decode`); GOGC 200, 400 and off (no
  wall change on filter_heavy); reader batches of 64K rows (neutral); admitting all row
  groups at once (no faster than two, 150 MB more).

Go and DuckDB, REPS=4, medians of the last three, every comparison MATCH (ten of ten,
the quarantine table and the EBCDIC decode included). The machine carried `fseventsd` at
1.6 cores throughout (load average 8 to 10); DuckDB's figures today are within 3% of the
seventh measurement's on an idle machine, so the Go figures are, if anything, pessimistic.
Rows in `docs/rivals-5m-20261104.tsv` (`round` = 10).

| shape | Go, before the wave | Go, now | DuckDB, now | Go / DuckDB | Go RSS MB | DuckDB RSS MB |
|---|---:|---:|---:|---:|---:|---:|
| scalar_wide | 2,991 | **2,551** | 5,908 | 0.43x | 7,291 | 12,000 |
| filter_heavy | 115 | 89 | 90 | 0.99x | 859 | 274 |
| window_wide | 208 | **145** | 174 | 0.83x | 1,712 | 558 |
| aggregate_wide | 224 | **233** | 332 | 0.70x | 1,287 | 840 |
| explode_agg | 111 | **104** | 142 | 0.73x | 716 | 687 |
| join_window_agg | 98 | **71** | 89 | 0.80x | 774 | 802 |
| everything | 398 | **404** | 539 | 0.75x | 3,478 | 2,287 |
| quality_gate | 254 | **204** | 247 | 0.83x | 2,095 | 1,663 |
| ebcdic_ingest, single stage | 971 | 1,077 | n/a (DuckDB's step two alone 390) | n/a | 1,658 | 1,521 |

filter_heavy is a tie: 84 to 97 ms across the afternoon's runs against DuckDB's 89 to 91.
What remains there is decode CPU per row group (five 1M-row groups, one goroutine per
column, email's 25 MB the long pole of every group) and the first-touch cost of fresh heap,
which GC settings do not move; a page-parallel decode of one column chunk would help here
and on Spark-written lakes (one or two 128 MB row groups per file) but needs the offset
index, which this lake does not have. The EBCDIC single stage is 5 to 10% slower than the
ninth measurement: 2 to 3% from the streaming encoder in an interleaved A/B, the rest the
machine. In isolation on the same afternoon, between rounds, quality_gate measured 175 to
190, window_wide 140 to 165, filter_heavy 84 to 97 and join_window_agg 68 to 76.

### Ninth measurement (2026-11-05, late morning): decimal kernel, recorder bound, skipped records, row groups

Internal measurement after the second wave of the day: an int64 column kernel for
decimal-to-decimal `cast`/`try_cast` up to precision 18 (`9f433ed`; the big-rational path
with a `big.Int.Exp` per cell was 26% of all CPU on the single-stage EBCDIC document); the
streamed aggregate's fallback recorder bounded to four batches or 64 MB instead of 512 MB
(`b1c417c`); skipped-record counting on the run result with `run --skip-bad-records N` /
`--skip-bad-fraction F` (`2b3b80e`, `8fcfef7`; not a document option, because the PySpark
engine's audited Cobrix options have none); row groups cut at a byte target taken from the
first batch's real bytes per row, default 32 MiB unchanged (`d78ffda`); the untyped-keep
list column panic fixed in the reader (`ae6eb04`); and the frame ownership rule written
down (`c21e2be`: batches alias their buffers and nothing clones text cells, so reader-side
buffer pooling needs reference-counted storage, estimated at several days, not started).
Go and DuckDB only, REPS=4, medians of the last three, machine under macOS indexing load
(load 7 to 9), all 7 comparisons MATCH. Rows in `docs/rivals-5m-20261104.tsv` (`round` = 9).

| shape | Go, eighth | Go, now | DuckDB, now | Go / DuckDB | Go RSS MB, eighth | Go RSS MB, now |
|---|---:|---:|---:|---:|---:|---:|
| ebcdic_ingest, single stage | 2,835 | **971** | n/a (Spark 4,092) | n/a | 1,108 | 1,677 |
| aggregate_wide | 218 | 224 | 330 | 0.68x | 1,648 | 1,225 |
| explode_agg | 110 | 111 | 143 | 0.78x | 1,174 | 650 |
| join_window_agg | 98 | 98 | 88 | 1.11x | 670 | 623 |
| everything | 394 | 398 | 527 | 0.76x | 3,237 | 2,841 |
| quality_gate | 227 | 254 | 246 | 1.03x | 1,181 | 1,499 |

The EBCDIC document is now 4.2x faster than Spark's single Cobrix stage and 4.2x faster than
the two-stage Artio path of the seventh measurement; what remains in its profile is
`to_date` and the other row-path transforms (`EvalColumn` 22% of a much smaller total).
The aggregate shapes' RSS fell 25 to 45% from the recorder bound, with time unchanged.

Two RSS numbers rose, and an interleaved A/B (old binary from before `d78ffda`, new default,
new at 16 MiB; quality_gate and ebcdic_ingest, twice each) separates the causes:

- **Page size, not row groups, is most of it.** The eighth measurement's Go runs wrote 64 KiB
  pages (the default at the time); 1 MiB pages, the default since `17737c2`, hold more
  uncompressed data per column writer before a page closes. quality_gate: about 1,180 MB at
  64 KiB against 1,560 to 1,650 at 1 MiB with either binary; scalar_wide 3.6 to 4.2 GB against
  4.7 to 5.1. So 1 MiB pages buy about 10% write time and 14% fewer bytes on the wide shape at
  the cost of a quarter to a third more resident memory on writes. The knob is
  `write.parquet.page-size-bytes` / `ARTIO_PQ_PAGE_SIZE`; the default stays 1 MiB because time
  against DuckDB is the first goal, and this is recorded so the trade can be reversed.
- **Row groups add about 200 MB on ebcdic_ingest only.** The new estimate cuts 125K-row groups
  there (10 per file) where the nominal-width estimate cut 78K (16 per file); quality_gate is
  at the 262,144-row cap under both. Time did not move (old 1,012, new 985 to 1,020, 16 MiB
  1,007 to 1,050 ms). Left as is; `ARTIO_PQ_ROW_GROUP_BYTES=16777216` returns the memory.

### Eighth measurement (2026-11-05, morning): page index, in-process EBCDIC, Iceberg dead letters, aggregator memory

Internal measurement after four changes landed together: the Parquet writers write the
page index (column and offset indexes) and the fast Iceberg reader prunes pages and seeks
by byte range through the offset index (`ec5d9f0`, `0628e72`); the engine runs an EBCDIC
`file` source with a copybook layout in process through artio-decode, so the mainframe
document is one stage with no intermediate Parquet (`02b66bb`, `82b88ed`); a quality gate's
dead letter declared `format: iceberg` is appended to a real Iceberg table through both
gate paths and the harness no longer drops those fields for Go (`1415697`), and a nil
`Options.Ctx` means Background (`b049834`); the streaming aggregator keeps its gather
buffers in chunks and pools its per-morsel scratch (`3ed3893`). Go and DuckDB only, REPS=4,
medians of the last three, binaries from HEAD; the machine was NOT idle (macOS indexing
daemons at load 5 to 7 throughout), so both engines read 10 to 18% slower than the seventh
measurement on the long shapes and the ratios are what to compare. All 10 comparisons
MATCH, including the quarantine table, now an Iceberg table of 250,000 rows, and the
single-stage EBCDIC output against the reference decode (5,000,000 rows, 18 columns).
Rows in `docs/rivals-5m-20261104.tsv` (`round` = 8).

| shape | Go, seventh | Go, now | DuckDB, seventh | DuckDB, now | Go / DuckDB | Go RSS MB, seventh | Go RSS MB, now |
|---|---:|---:|---:|---:|---:|---:|---:|
| scalar_wide | 2,843 | 2,991 | 5,231 | 6,182 | 0.48x | 5,508 | 4,658 |
| filter_heavy | 118 | 115 | 91 | 89 | 1.29x | 847 | 864 |
| window_wide | 196 | 208 | 171 | 167 | 1.25x | 1,815 | 1,766 |
| aggregate_wide | 260 | 218 | 328 | 326 | 0.67x | 1,956 | 1,648 |
| explode_agg | 126 | 110 | 143 | 141 | 0.78x | 1,158 | 1,174 |
| join_window_agg | 100 | 98 | 88 | 88 | 1.11x | 687 | 670 |
| everything | 430 | 394 | 547 | 517 | 0.76x | 3,073 | 3,237 |
| quality_gate | 269 | 227 | 245 | 243 | 0.93x | 1,568 | 1,181 |

ebcdic_ingest, single stage (`go-single`, the same document Spark runs): **2,835 ms, peak RSS
1,108 MB**, against the two-stage 4,069 ms (extract 670 + engine 3,399) and Spark's 4,092.
Four decode workers by default; 2, 6 and 12 were no faster. About 30% of its CPU is the
transform row path, 80% of that the decimal(11,2) to decimal(18,2) cast through big-int
math, the next target there.

What the measurement says per change:

- **Page index.** The writers' files carry it; the reader prunes and seeks. filter_heavy
  does not move because the benchmark lake is written by iceberg-go without an index and
  its filters are nearly unselective (`event_id` between 1,000 and 4,999,000 prunes two
  pages). On a page-indexed copy of the lake (`/tmp/rivals5m/lake-pageidx`, kept) a
  selective filter (`event_id` in a 10,000-row range) reads 550 KB instead of 10.2 MB and
  runs in 11 ms instead of 35, most of it from the copy's smaller row groups and about 3 ms
  and half the bytes from the page index itself. Page size: interleaved A/B on scalar_wide
  (the write-heavy shape) put 64 KiB pages at +14% bytes (541 against 475 MB) and about
  +10% time, 256 KiB at +4 to 8% time for no fewer pages on the fixed columns, and 1 MiB
  with the index on within noise of no index and the same size. The reason is that this
  writer cuts one row group per incoming batch, about 32K rows on a projected stream, so a
  column chunk is already a page-sized byte range and the row-group statistics prune at
  that grain. The default is therefore 1 MiB with the index on (free); a table sets
  `write.parquet.page-size-bytes` for finer pages. Open: coalescing batches into larger row
  groups would cut per-row-group overhead for every downstream reader and is where a finer
  page would then earn its keep; columns that still go through the Arrow record reader
  (int32, bool, nested other than list<string>) get no page pruning; only integer
  comparisons are judged per page.
- **In-process EBCDIC.** 2,835 ms single stage against 4,069 two-stage, one write instead of
  two, 1.44x faster than Spark's one stage. Fixed-width flat layouts take artio-decode's
  exported `FlatPlan.DecodeBlock` straight into typed columns; RDW/BDW framing and a block
  the fast kernel declines go through the record writer with a capturing `Transform` hook
  (correct, slower, not on the benchmark path). `to_date(int, pattern)` now reads the
  integer as its digits, as Spark does by casting to string first. A bad record fails the
  run with READ_FAILED naming the record; `on_record_error=skip` is refused until the run
  result can carry a skipped count. Local directory connections only.
- **Aggregator memory.** The hypothesis that per-worker shard slots were the cost did not
  hold (16 shards of 1,024-slot tables are about 5 MB). The footprint was allocation churn
  becoming GC headroom under GOGC 100: gather buffers for median, percentile, collect_set
  and the by-functions grew by repeated copy (1.1 GB allocated a rep to hold 242 MB), the
  bucketed DISTINCT and `resolve`'s 16 KiB id vector escaped per morsel, and `Prepare`
  allocated hashes, partition map and permutation per batch. Chunked gather buffers freed
  as they are consumed, pooled morsel scratch and a per-partition id vector took
  aggregate_wide from 1,956 to 1,648 MB and 260 to 218 ms; 1,000-group bytes per op fell
  from 21 MB to 1.8 MB, million-group benches unchanged or slightly faster. What remains is
  read-path batch churn in `streamFixed` and `readStringBatch` (about 460 MB a rep) and the
  GC headroom itself.
- **quality_gate** is now ahead of DuckDB (227 against 243) with the dead letter written as
  an Iceberg table, and its RSS fell from 1,568 to 1,181 MB with the aggregator and gate
  changes.

### Seventh measurement (2026-11-05): after the third parity wave

The sixth measurement's standing below is superseded. Four commits followed: every
conjunct of a passthrough block in the Iceberg scan's selection pass with lists and fixed
columns decoded direct; merge and scd2 through the parallel writers, zstd without string
dictionaries and a six-writer default; PySpark `count(DISTINCT)` beside heavy aggregates
as `size(collect_set)`; and the iceberg-go fork at v0.7.0 with the copy-on-write delete
fix. The whole round was re-run on an idle machine with every binary built from HEAD
(REPS=4, medians of the last three; an earlier pass with stale binaries was discarded and
the run script now rebuilds on every run). All 42 comparisons in the two `match.tsv`
files are MATCH (three of them EBCDIC lines from the discarded first pass of that shape;
the approx_count_distinct and evidence-column exclusions are as before). Full write-up,
tables with RSS and the per-commit mechanisms: the published write-up is
`docs/COMPARISON-20261104.md`; rows in `docs/rivals-5m-20261104.tsv` (`round` = 7).

Median ms, Go in the sixth measurement and now, with Go's ratio to DuckDB:

| shape | Go, sixth | Go, now | DuckDB | Polars | Spark | Go / DuckDB |
|---|---:|---:|---:|---:|---:|---:|
| scalar_wide | 4,645 | 2,843 | 5,231 | 3,890 | 17,005 | 0.54x |
| scalar_extra | 5,508 | 3,595 | 8,207 | n/a | 25,574 | 0.44x |
| filter_heavy | 147 | 118 | 91 | 84 | 371 | 1.30x |
| window_wide | 203 | 196 | 171 | 526 | 1,363 | 1.15x |
| aggregate_wide | 285 | 260 | 328 | 163 | 2,272 | 0.79x |
| explode_agg | 195 | 126 | 143 | 103 | 1,659 | 0.88x |
| join_window_agg | 103 | 100 | 88 | 52 | 795 | 1.14x |
| everything | 464 | 430 | 547 | n/a | 4,567 | 0.79x |
| quality_gate | 360 | 269 | 245 | 124 | 1,382 | 1.10x |
| postgres_ingest | 1,435 | 1,449 | 1,410 | 1,469 | 1,988 | 1.03x |
| postgres_join_agg | 193 | 197 | 157 | 237 | 656 | 1.25x |
| scd2_initial | 6,079 | 333 | n/a | n/a | 5,442 | n/a |
| scd2_merge | 7,408 | 2,391 | n/a | n/a | 5,719 | n/a |

ebcdic_ingest: Go extract 670 + engine 3,399 = 4,069 ms sequential with the 12-way decode
(default decode 2,020 + 3,163 = 5,183), Spark's Cobrix stage 4,092 ms (sixth: 690 + 3,864 =
4,554 against 4,618). Postgres cells are Go with 8 readers. Peak RSS MB, Go / DuckDB
(decimal MB): scalar_wide 5,508 / 13,910; scalar_extra 4,557 / 14,264; filter_heavy 847 /
278; window_wide 1,815 / 668; aggregate_wide 1,956 / 870; explode_agg 1,158 / 795;
join_window_agg 687 / 854; everything 3,073 / 2,391; quality_gate 1,568 / 1,219.

Where it stands: Go is faster than DuckDB on scalar_wide, scalar_extra, aggregate_wide,
explode_agg and everything; level on postgres_ingest; within 1.3x on the other five, with
filter_heavy the furthest at 1.30x (was 1.65x). Against Polars it is now ahead on
scalar_wide, window_wide and postgres_join_agg, level on postgres_ingest, and 1.2 to 2.2x
behind on filter_heavy, aggregate_wide, explode_agg, join_window_agg and quality_gate. The
EBCDIC two-stage path (4,069 ms) ties Spark's one stage (4,092 ms). scd2 is 16.3x (initial,
333 against 5,442 ms) and 2.4x (merge, 2,391 against 5,719 ms) faster than Spark, because
merge and scd2 now write through the parallel writers; Go's scd2 RSS rose from 863 to 2,310
MB. Spark's aggregate_wide outlier is gone, 33.5 s to 2.3 s, because the PySpark plan for
`count(DISTINCT)` beside 21 other aggregates no longer goes through
`RewriteDistinctAggregates`' 91-column first-level shuffle. Go holds less memory than
DuckDB on scalar_wide, scalar_extra and join_window_agg and more on the small-output
shapes. What is left: filter_heavy's writer close and the scan floor (no page index in the
lakes; the working diagnosis, not re-profiled), join_window_agg (1.14x DuckDB, 1.92x
Polars), small-shape RSS, and live Unity and Hive checks for the fork upgrade.

### Sixth measurement (2026-11-04, night): after the parity phase (superseded by the seventh)

The fifth round's standing above is what the round found before the parity phase;
five commits followed (Iceberg targets through the parallel writers with a zstd
default; Parquet direct string decode, no-copy fixed columns, late materialisation and
a GC policy; Postgres timestamp and date pushdown; column kernels for regex,
datetime, strings, hashes, math and conditionals; a streaming quality gate and
streaming grouped aggregate), and the whole round was re-run sequentially on a quiet
machine (REPS=4, medians of the last three, all four engines in the same session, the
new `artio-extract` binary). Every one of the 36 output comparisons is MATCH (the
approx_count_distinct errors and the DuckDB/Polars evidence-column exclusions are as in
the fifth round). Full write-up, tables with RSS and the per-commit mechanisms: the
"Sixth measurement" section of `docs/COMPARISON-20261104-history.md`; rows in
`docs/rivals-5m-20261104.tsv` (new `round` column, 5 or 6).

Median ms, Go before (fifth round) and now, with Go's ratio to DuckDB:

| shape | Go, fifth round | Go, now | DuckDB | Polars | Spark | Go / DuckDB |
|---|---:|---:|---:|---:|---:|---:|
| scalar_wide | 9,731 | 4,645 | 6,167 | 3,773 | 16,910 | 0.75x |
| scalar_extra | 11,234 | 5,508 | 9,419 | n/a | 24,794 | 0.58x |
| filter_heavy | 176 | 147 | 89 | 81 | 374 | 1.65x |
| window_wide | 383 | 203 | 176 | 531 | 1,276 | 1.15x |
| aggregate_wide | 370 | 285 | 334 | 171 | 33,501 | 0.85x |
| explode_agg | 286 | 195 | 142 | 101 | 1,657 | 1.37x |
| join_window_agg | 109 | 103 | 89 | 54 | 769 | 1.16x |
| everything | 709 | 464 | 539 | n/a | 4,611 | 0.86x |
| quality_gate | 976 | 360 | 254 | 120 | 1,353 | 1.42x |
| postgres_ingest (8 readers) | 1,427 | 1,435 | 1,418 | 1,504 | 1,932 | 1.01x |
| postgres_join_agg (8 readers) | 478 | 193 | 154 | 232 | 654 | 1.25x |
| scd2_initial | 6,242 | 6,079 | n/a | n/a | 5,148 | n/a |
| scd2_merge | 7,617 | 7,408 | n/a | n/a | 5,928 | n/a |

ebcdic_ingest: Go extract 690 + engine 3,864 = 4,554 ms sequential with the 12-way
decode (default decode 2,020 + 3,526 = 5,546), Spark's Cobrix stage 4,618 ms; the fifth
round's 670 + 3,661 = 4,331 became 4,554 because the Iceberg target now defaults to
zstd and the engine stage is bound by that write (not isolated by a snappy run).

Where it stands: Go is faster than DuckDB on scalar_wide, scalar_extra, aggregate_wide
and everything; level on postgres_ingest; within 1.25x on window_wide,
join_window_agg and postgres_join_agg; behind on filter_heavy (1.65x: filters the scan
cannot take run in the engine, with a gather after a 54%-selective scan and no page
index in the lakes), explode_agg (1.37x: the explode-plus-filter floor) and
quality_gate (1.42x: the Iceberg read and write under the gate). Against Polars it is
1.2 to 3.0x behind except on window_wide, where it is ahead (was 2.0 to 8.0x). The scd2
phases are unchanged because merge and scd2 writes keep iceberg-go's writer. Spark's
figures are unchanged within noise; its aggregate_wide 33.5 s is the PySpark engine's own
implementation. What is left: the three shapes behind DuckDB, the merge writer, the
streamed extract-to-engine hand-off and the Go bugs of the comparison's section 9.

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
writing Parquet, the five daily shapes end to end through the runner, and eight
function-heavy shapes (fourth round).
Still to do, in order:

0. From the fourth round's third measurement: filter_heavy (2.2x) and
   explode_agg (2.0x) are the only shapes over 2 times DuckDB, bound by
   arrow-go's byte-array decode and by the exploded frame being collected then
   copied by the aggregate (a streaming aggregate with partial states would
   remove that); then reduce peak RSS, and add Polars versions of scalar_extra
   and everything.
1. The second pass over the runner gaps: the quality gate's per-row
   failure rendering and serial gather, the window's per-row evaluation,
   column forms for the rest of the common transforms.
2. Make the parallel writer the default under a budget, with GOMEMLIMIT and
   the worker count set from the same figure.
3. Postgres source → join → Parquet on the estate boxes, where the JDBC
   staging can be measured at the same time.
4. Startup to first row on a 10k-row job.

## Writer defaults by target

Plain Parquet targets are written with Snappy and a dictionary for string
columns only. Iceberg targets are written with zstd at level -1 (iceberg-go's
default, klauspost's default speed) and, under zstd, no dictionary for any
column; a table whose codec property is snappy keeps the string dictionary.
Merge, scd2 and the CDC sink write their data files through the same engine
writers when the frame fits the table as it stands (internal/targets/mergewrite.go),
and through iceberg-go (zstd -1 too) when it does not. The table properties
`write.parquet.compression-codec` and `write.parquet.compression-level`
override the default for every writer. Iceberg zstd files are about 2.3x
smaller than the Snappy ones (see internal/targets/icefast.go).

Row groups are cut at 32 MiB of in-memory batch data, by every Parquet writer
(plain and Iceberg): the writer coalesces incoming batches into the group and
derives the row count from its first batch's bytes per row (bounded to 1,024
to 262,144 rows), where it used to take a nominal row from the schema alone.
`write.parquet.row-group-size-bytes`, when the table sets it, replaces the
32 MiB, `write.parquet.row-group-size-limit` stays a row ceiling, and
`ARTIO_PQ_ROW_GROUP_BYTES` overrides both for an A/B run. A projected stream
of 32K-row batches is therefore one row group per batch on a 52-column row
(about 1 KB in memory, 3 MB encoded); that is the target working, not batch
following. See "Row groups" below for why the default stays.

Measured at one million rows on this twelve-core box (Iceberg zstd targets,
four writers, median of five runs after a warm-up):

| shape | string dictionary | none | output, dictionary | output, none |
|---|---:|---:|---:|---:|
| scalar_wide | 1005-1027 ms | 696-704 ms | 107.6 MB | 89.5 MB |
| quality_gate | 84 ms | 69 ms | 9.4 MB | 9.1 MB |
| ebcdic_ingest (engine document) | 816-837 ms | 742-761 ms | 18.5 MB | 14.4 MB |

zstd already finds the repeats a dictionary would, so the dictionary is more
work for a larger file; `ARTIO_ICEBERG_STRDICT=1` forces it back.

`--target-writers 0` (the default) writes an Iceberg table with half the cores,
at most eight (six here), and any other target with one file; `1` keeps one
file everywhere. Wall and peak RSS at one million rows (median of five):

| shape | 1 writer | 4 | 6 | 8 | 12 |
|---|---:|---:|---:|---:|---:|
| scalar_wide ms / MB | 1960 / 1840 | 695 / 2640 | 585 / 2970 | 558 / 2950 | 546 / 3180 |
| quality_gate ms / MB | 165 / 355 | 70 / 587 | 56 / 770 | 54 / 835 | 55 / 1000 |
| filter_heavy ms / MB | 46 / 280 | 44 / 325 | 43 / 295 | 43 / 300 | 44 / 315 |
| window_wide ms / MB | 75 / 450 | 49 / 630 | 49 / 635 | 46 / 750 | 47 / 800 |

Six takes nearly all of the gain of eight; eight and twelve cost 12-70% more
resident memory on the shapes that write the most.

Cutting a file's first row group early (a sixteenth of a full group, doubling)
so a small output is encoded while its input is still arriving was measured
and not adopted: filter_heavy and join_window_agg at 1M and 5M, with one, two,
four and six writers, differed by under 2 ms, and a single-writer file grew
17%.

## Row groups

scalar_wide at 5M rows, four writers, 52 columns, written to an Iceberg table
and read back (this box, interleaved runs, medians; the byte target is
`ARTIO_PQ_ROW_GROUP_BYTES`, in-memory bytes of the batches coalesced):

| target | rows / group | groups / file | file bytes (4 files) | write ms | peak RSS | Go filter scan, 3 cols | Go selective scan | DuckDB full agg |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 32 MiB (default, = before) | 32,768 | 38-39 | 430.7 MB | 3.5 s | 4.3-5.4 GB | 230 ms | 28 ms | 23.1 ms |
| 64 MiB | 65,536 | 19-20 | 411.6 MB (-4.4%) | 3.5 s | 5.2-5.9 GB | 265 ms | 47 ms | 22.2 ms |
| 128 MiB | 131,072 | 10 | 395.3 MB (-8.2%) | 3.5 s | 6.0-6.7 GB | 352 ms | 86 ms | 21.1 ms |

Write time does not move (the encode is the same work in bigger pieces).
DuckDB reads the bigger groups 4-27% faster, in tens of milliseconds on a
table this size. The Go reader is slower with them (+15% and +50% on a
scattered three-column filter, 1.7x and 3x on a range that one 32K group
answers), because it prunes and decodes at row-group grain; the engine reads
its own tables, so the default stays at 32 MiB. The resident set grows by about
the row-group size times three (building, queued, encoding) times the writers:
+0.6 GB at 64 MiB and +1.5 GB at 128 MiB on four writers. Eight and 16 MiB
targets only multiply the group count. The 32 MiB figures here are the same
files the engine wrote before the byte target was derived from the first batch.

## Thirteenth round: 50M rows on 48 threads

The 50M-row inputs on the 48-thread, 755 GB box (AMD EPYC 9255, Postgres 16 in a local
container), measured with the Linux copy of the fifth-round script, profiled with `perf` and
`pprof` on the box (never on the Mac, whose pprof misattributes). Best of timed reps 1 to 3 (rep 0
is the warm-up), 8 writers unless stated. The "before" column is the state at the start of the
round (GOGC 100). The final table was taken on a lake regenerated with the generator of
`d60d1ec` (unique `updated_at` past 31.5M rows) and every shape was gated against DuckDB and
Polars: all comparisons MATCH.

| shape | Go before | Go now | DuckDB | Polars |
|---|---:|---:|---:|---:|
| join_window_agg | 744 | **451** | 609 | 437 |
| filter_heavy | 109 | **52** | 64 | 98 |
| quality_gate | 1,250 | **893** (778 with 12 writers) | 1,967 | 832 |
| postgres_ingest, 8 readers | 3,710 | 3,087 | 2,485 | 4,924 |
| postgres_ingest, 24 readers | n/a (capped at 8) | **1,596** | 2,485 | 4,924 |
| postgres_join_agg, 8 readers | 777 | 764 | 610 | 1,132 |
| postgres_join_agg, 24 readers | n/a (capped at 8) | **442** | 610 | 1,132 |
| explode_agg | 829 | 874 (648 to 740 interleaved) | 837 | 1,017 |
| everything | 2,863 | **1,686** | 3,904 | n/a |
| window_wide | 1,186 | **705** | 1,158 | 4,925 |

Peak RSS is higher: everything 82 GB, window_wide 43 GB, quality_gate 25 GB, join_window_agg
14.7 GB (DuckDB 14, 3, 8, 8 GB). It is a larger heap goal and a faster, wider scan; the soft
limit (80% of memory) is what bounds it.

**What was found, in the order it paid.**

1. *One zstd decoder, four at a time.* The first profile said join_window_agg spent 460 ms of
   750 reading and collecting its three columns, and `/proc/stat` sampled every 20 ms showed
   that phase running on 6.5 of 48 cores whatever the read-ahead was (`ARTIO_FAST_INIT`,
   `ARTIO_FAST_CHAN` and `ARTIO_FAST_AHEAD` were each tried and none moved it). arrow-go
   decodes every page through one process-wide `zstd.Decoder` built with klauspost's default
   decoder concurrency, `min(4, GOMAXPROCS)`; `DecodeAll` waits for one of four internal
   decoders. The registered codec now draws a single-use decoder from a pool per call (the
   encoder is untouched, so quality_gate's output bytes do not change). The scan of the events
   lake went from 250 ms to 60 ms; filter_heavy 103 to 45 ms in the same run. Everything that
   reads a zstd lake moved: window_wide 1,088 to 694, everything 2,208 to 1,486, quality_gate
   1,080 to 864 (`dfd55ad`).
2. *Row-group admission.* The scan admitted two row groups and one more per two consumer
   stalls, so reaching 48 took about 90 stalls. The initial admission is a quarter of the
   threads from 24 up (two below). filter_heavy 65 to 48 ms once the decoder was fixed;
   join_window_agg did not move (`dfd55ad`).
3. *Collect.* The collected columns were filled by one goroutine per column; batches land at
   known offsets, so flat int and string columns are now copied by every core, nulls marked
   after. The fill went from 113 to 56 ms, join_window_agg 735 to 663 before the decoder fix
   (`184f038`). The window itself is 125 to 140 ms of the 451: the plan (hash, scatter, per
   bucket group and sort) is 85 to 95 ms on 48 workers and the interleaved ranking pass 35 ms.
   Both already run across all workers, so no new sort was written; the row-number scatter is
   the random-write cost of 50M rows and the radix and parallel-sort candidates in the plan
   buy nothing against a phase that is 20% of the run.
4. *GC policy.* `memory.ApplyGCPolicy` took GOGC 100 on every machine. The default percentage
   now follows the memory the process may use (host, or the cgroup limit when lower): 100 below
   32 GiB, 200 from 32 GiB, 400 from 128 GiB; `ARTIO_GOGC` and `GOGC` still win, and the 80%
   soft limit is unchanged. Before the decoder fix, best of six, GOGC 100 to 400: everything
   2,689 to 2,208, quality_gate 1,211 to 1,080, window_wide 1,183 to 1,088, postgres_ingest
   3,607 to 3,329, join_window_agg 738 to 701, filter_heavy 108 to 103, explode_agg 665 to 710
   (the one shape that did not gain; it varies from run to run by more than that, 570 to 870
   ms across sessions, and at 100, 200, 400 and 800 measured 814, 767, 597 and 665 in one
   sitting) (`33844a2`).
5. *Postgres.* One server backend produces about 2.5M rows a second, so 8 readers is a
   server-side ceiling on this box, not a client one: ingest was 3.4 s at 8 readers and flat at
   16, 24 and 32 only because `maxReaders` was 8. The cap is now the thread count (8 to 64),
   and a partitioned read decodes binary results straight into the staging columns for the
   declared-kind and type pairs `convert` handles, instead of boxing every cell through
   database/sql (54% of the client CPU before). A differential test against a live Postgres
   (`ARTIO_TEST_PG_DSN`) checks nulls, NaN, infinities and pre-2000 dates cell for cell. With
   the native read, 8, 16 and 24 readers took ingest 2,911, 1,916 and 1,588 ms and join_agg 748,
   513 and 449 ms (`345710b`). `--source-readers` stays opt-in (batches arrive unordered); the
   24-reader rows are what the flag gives on this box. At 8 readers the engine remains 1.2x
   DuckDB on ingest and 1.25x on join_agg: DuckDB's reader is not held to 8.
6. *Writers.* With the scan fast, quality_gate is writer-bound again: 4, 8, 12, 16 and 24
   writers took 1,210, 879, 779, 800 and 790 ms; the other shapes did not move with the writer
   count and RSS did not grow. The default is a quarter of the threads, at most twelve, from
   48 threads up (half the cores, at most eight, below). The comparison table above keeps 8 for
   like-for-like with the earlier rounds; at 12 quality_gate is 778 ms against Polars' 832.

Not done: a radix or parallel sort for the window (the sort is 6% of CPU in a phase that is
20% of the wall), page-parallel decode changes (`splitterFor`) and statistics short-circuiting
(filter_heavy is ahead of DuckDB without them), COPY BINARY for the Postgres read (the
server's backend, not the client, is the limit at 8 readers). After the window,
join_window_agg spends about 200 ms in the join, aggregate and write tail, with a stretch of
60 to 100 ms per run on 6 of 48 cores that was sampled but not yet attributed.

## Fourteenth round: peak memory at 50M rows

The thirteenth round's tables carried one figure that was red against DuckDB: everything at
50M rows held 82 GB resident (DuckDB 12.9 GB), window_wide 43 GB (2.9 GB). This round is
about where that memory was and what it costs to hold less. Measured on a leased 48-thread
EPYC 9255 with 377 GB (Ubuntu 26.04, Go 1.26.8, DuckDB 2.0.0, Polars 2.1.0), 50M rows, the
same documents, `/usr/bin/time` for the peak RSS, best of three timed reps after the warm-up.
On this box the state at the start of the round measured everything 74.2 GB, window_wide
31.8 GB, quality_gate 24.2 GB, join_window_agg 15.0 GB, scalar_wide 83.7 GB, scalar_extra
92.0 GB.

**Where it was.** Two new switches made the question answerable: `ARTIO_MEMPROFILE` writes
the heap profile nearest the run's peak (with `ARTIO_MEMPROFILE_GC=live` the profile is of the
live heap's highs, after a forced collection each sample), and `ARTIO_MEMTRACE` logs the
heap's course. The live heap at everything's peak on this box was about 10 GB; the resident
set was five to seven times that, which is the collector's percentage (400 on a host this
size, from the thirteenth round) over a heap that is mostly in-flight batches. The in-flight
batches were the scan's read-ahead: each row-group unit may hold four decoded batches, three
converted ones and one converting, and the order channel keeps up to 49 units alive on 48
threads, so the scan could hold about 390 batches of 131,072 rows, which at 50M rows is most
of the table decoded at once. The late string columns made it worse: a batch read for a
scattered selection decoded whole into a fresh buffer and pointed its surviving cells into it,
so a batch that kept a fifth of its rows held every byte of every late string column for as
long as the rows lived.

**What changed** (`fd54072`).

1. *An in-flight gate over the whole scan.* A unit takes a place before it decodes a batch;
   the consumer gives it back when it has the batch. Two places per thread
   (`ARTIO_FAST_INFLIGHT`), with the unit at the head of the delivery order and the two behind
   it exempt: without the exemption the units ahead could hold every place while the consumer
   waited on the one unit that could not get one, a deadlock the seven-row-batch decode test
   found at once; without the lookahead the consumer stalled at every unit boundary.
2. *The late reader's scratch.* The whole-batch decode goes into a buffer the reader reuses
   from batch to batch, and `compact` copies the survivors' bytes out, so what a column keeps
   is the bytes of its rows.
3. *GC percentage 200 on every host of 32 GiB and up; the 400 tier is gone.* Measured with
   the gate in place, GOGC 200 against 400: everything 1,844 against 1,978 ms for 34 against
   54 GB, quality_gate 849 against 883 ms for 14 against 21 GB, join_window_agg 566 against
   635 ms for 9 against 13 GB, window_wide and filter_heavy level.
4. *A soft limit that follows the live heap* (`ARTIO_LIVE_FACTOR`, `internal/memory/livelimit.go`)
   was built and measured and is off: at three times the live heap the collector runs all the
   time (everything 3,076 ms for the same 34 GB that GOGC 200 gives at 1,844); at five it saved
   5 GB of 54 and cost nothing, which the percentage does better. It stays as a knob for a host
   where a hard ceiling matters more than the time.

**Measured, this box, before and after** (peak RSS / best of three timed reps; the DuckDB gate
MATCH on every row):

| shape | before | after | after, one place per thread |
|---|---:|---:|---:|
| everything | 74.2 GB / 1,805 ms | **37.6 GB** / 2,066 ms | 29.3 GB / 1,967 ms |
| quality_gate | 24.2 GB / 806 ms | **14.0 GB** / 831 ms | 14.4 GB / 827 ms |
| join_window_agg | 15.0 GB / 471 ms | **10.0 GB** / 478 ms | 10.0 GB / 532 ms |
| window_wide | 31.8 GB / 737 ms | **16.1 GB** / 740 ms | 15.8 GB / 722 ms |
| filter_heavy | 2.3 GB / 52 ms | **1.6 GB** / 54 ms | 1.7 GB / 59 ms |

Two places per thread is the default: one place costs join_window_agg 12% over six reps
(507 against 461 ms; the state before the round, 450) for 8 GB on everything and nothing on
the others. Batches of 65,536 rows (`ARTIO_FAST_BATCH_ROWS`) take everything to 19.9 GB and
cost it 14%, join_window_agg 38% and filter_heavy 20%, so the batch stays at 131,072. GOGC
100 takes everything to 24.1 GB at 2,129 ms and quality_gate to 10.1 GB at 940 ms.

**The second half: the survivors alone** (`b62c036`, `72850e9`). The live heap at everything's
peak was then in-flight batches of the second pass: `lateReader.compact` 2.3 GB (the surviving
rows' bytes of the late string columns), `newGathered` 1.4 GB (the survivors of every other
column), the direct decoders' outputs. The second pass read every row of the wide columns again
and cut each batch to the survivors afterwards, for a filter (`recency <= 5`) that keeps one row
in four at 50M. So the first pass now carries each row's raw position (`ReadOptions.Positions`:
the scan computes it from the files' record counts and the row groups' sizes in its fixed
order, as a trailing column) and the second is opened with the survivors' positions
(`ReadOptions.Keep`): row groups with no kept row are skipped, each batch's selection is the
scan's own filters intersected with the kept rows, and the late columns are read for those
rows only. With it: the direct column decoders run one batch ahead of their unit rather than
four (`ARTIO_FAST_DECODE_AHEAD`; the gate counts a batch when the unit's loop takes it, and
the decoders had been running four ahead of that), a scan keeps half the threads' worth of
units alive rather than all of them (`ARTIO_FAST_UNITS`), the late readers take their decode
scratch from a pool for one read and give it back, the first pass holds only the windows' and
the early filter's columns (the source's filter columns are read for the selection and dropped
batch by batch), and `frame.CollectOwned` lets go of each batch's column as it is copied.

| shape | round start | after the gate and GC change | after the survivors-only second read |
|---|---:|---:|---:|
| everything | 74.2 GB / 1,805 ms | 37.6 GB / 2,066 ms | **21.1 to 23.8 GB / 1,513 to 1,686 ms** |
| window_wide | 31.8 GB / 737 ms | 16.1 GB / 740 ms | 16.2 to 30.4 GB / 714 to 730 ms |
| quality_gate | 24.2 GB / 806 ms | 14.0 GB / 831 ms | 14.5 to 14.8 GB / 834 to 853 ms |
| join_window_agg | 15.0 GB / 471 ms | 10.0 GB / 478 ms | 9.5 to 10.8 GB / 482 to 487 ms |
| filter_heavy | 2.3 GB / 52 ms | 1.6 GB / 54 ms | 1.7 GB / 52 to 58 ms |
| scalar_wide | 83.7 GB / 9,234 ms | 56.3 GB / 10,244 ms | 53.6 GB / 10,150 ms |
| explode_agg | 12.3 GB / 714 ms | 8.2 GB / 637 ms | 6.0 to 6.2 GB / 768 to 774 ms |
| aggregate_wide | 18.5 GB / 924 ms | 10.9 GB / 971 ms | 10.6 to 11.0 GB / 977 to 1,003 ms |

Ranges are two runs of the same build in one sitting: window_wide's resident set in
particular lands at 16 or at 30 GB depending on where a collection falls against the fused
window pass, which allocates its eleven answer columns at once. everything is now faster than
the round started and holds a third of the memory; the DuckDB gate is MATCH on every shape
above after every change.

**Measured and not taken, on the final build.** One in-flight place per thread: everything
19.4 GB at 1,797 ms, join_window_agg 514 ms (482 at two). The live-heap limit at three times
the live heap: everything 22.1 GB at 2,205 ms, window_wide 24.4 GB at 844 ms; at four,
everything 22.9 GB at 1,996 ms, window_wide 15.4 GB at 916 ms. The limit buys little here and
costs 20 to 45% where it binds; the percentage stays the one lever.

**What is still held.** At everything's peak the live heap on this box is about 7.6 GB:
the second pass's batches in flight (the survivors' late strings 1.0 GB, their text outputs
0.8 GB, their gathered columns 0.8 GB, the readers' scratch 0.7 GB and open column streams
0.5 GB) and the first pass's frame; the resident set is the percentage over that. The window's
own storage in window_wide (the fused ranking buffers, the navigation gathers, the collected
frame) is about 6 GB at 50M rows and is the shape's floor while the output is written in input
order; a partition-ordered output would change the row order a reader sees and is not taken
lightly. The scalar shapes hold about 50 GB because every one of their 50M rows is output: the
writers' row groups in flight across twelve writers and the batches between.

**The third pass: on par** (`5a4b559`, `dbc51d8`, `9b0edb6`). The question put was whether the
engine could hold what DuckDB and Polars hold, keeping its output in input order. Where the
two hold less: DuckDB's window emits in partition order (hash partition, sort, stream each
partition out; its window_wide output begins at customer 585, 588, 656) and never holds the
input-ordered frame, with 2,048-row vectors under backpressure and exact freeing; Polars keeps
input order (`WINDOW maintain_order: true`) and holds frame and answers as this engine does,
10.6 GB, which is the data with no headroom. This engine's live set was the same size as
Polars' and the resident set two to three times it.

1. *The kept-row read.* A read told which rows to keep reads every column late, the filters'
   own included, for the kept rows, and runs the filters over that frame; in batches of 65,536
   rows (131,072: everything 20.2 GB at 1,622 ms; 65,536: 11.0 GB at 1,825; 32,768: 10.1 GB at
   2,476).
2. *Collect at phase boundaries* (`memory.Reclaim`): after the window plan is built, after the
   interleaved buffers are split, after the batches are collected, and at the start of a run,
   when a gigabyte or more has accumulated since the last collection. A collection costs 50 to
   70 ms on this box and buys the garbage back before the next phase allocates on top of it:
   window_wide 30 to 13 GB; at every boundary unconditionally join_window_agg went 478 to 688
   ms, with the floor 538.
3. *Answers by chunk, built when the batch is.* The fused pass lays its interleaved buffers out
   in chunks of 131,072 rows and splits them a chunk at a time; a window block streams its
   frame a chunk at a time and each batch's answer columns are built when the batch is, so what
   is held past the computation is the chunks still to come. The integer rankings stay int32
   until their column is built. window_wide's live heap at the peak went from 8.1 to 4.8 GB and
   the shape got faster, 780 to 702 ms (one split pass per chunk instead of one over the whole).
4. *One in-flight place per thread* in the scan, now that the kept-row read holds little per
   batch: level on time over eight shapes, explode_agg 8.4 to 5.2 GB, scalar_wide 55 to 49.

Direct writes in the fused pass (each answer into its own column, no interleave) were measured
and are a switch: 7% slower and no smaller at the peak. GOGC 150 was measured on the final
build: quality_gate 14.0 to 11.7 GB and scalar_wide 55 to 44 for everything 14% slower; 200
stays.

**Final, this box, 50M rows, four reps in one process, peak RSS / best timed rep:**

| shape | round start | final | DuckDB | Polars |
|---|---:|---:|---:|---:|
| everything | 74.2 GB / 1,805 ms | **10.7 GB** / 1,831 ms | 14.1 GB / 1,943 ms | – |
| window_wide | 31.8 GB / 737 ms | **10.5 GB** / 724 ms | 4.2 GB / 703 ms | 10.6 GB / 2,406 ms |
| join_window_agg | 15.0 GB / 471 ms | **5.5 GB** / 556 ms | 9.0 GB / 348 ms | 3.7 GB / 250 ms |
| quality_gate | 24.2 GB / 806 ms | **13.5 GB** / 904 ms | 13.2 GB / 2,093 ms | 10.0 GB / 542 ms |
| filter_heavy | 2.3 GB / 52 ms | **1.6 GB** / 48 ms | 0.5 GB / 65 ms | 1.6 GB / 93 ms |
| scalar_wide | 83.7 GB / 9,234 ms | **48.7 GB** / 10,161 ms | 102.1 GB / 25,298 ms | 83.3 GB / 12,476 ms |
| aggregate_wide | 18.5 GB / 924 ms | **9.2 GB** / 1,087 ms | 8.0 GB / 1,362 ms | 12.2 GB / 1,346 ms |
| explode_agg | 12.3 GB / 714 ms | **5.2 GB** / 660 ms | 7.2 GB / 436 ms | 6.2 GB / 608 ms |

One run in a process of its own: window_wide 9.6 GB, everything 9.4 to 10.4 GB,
join_window_agg 4.7 GB. The DuckDB gate is MATCH on every shape after every change. What
remains above DuckDB is window_wide (its partition-ordered output) and filter_heavy's
gigabyte, which is the scan's read-ahead on 48 threads against a 10,606-row answer.

**Caveat.** The DuckDB script derives filter_heavy's thresholds from `--rows`; run at the
default (5M) the thresholds equal the document's literals and the gate is MATCH, run at
50M DuckDB keeps a hundred times as many rows and the gate says so. The harness passes the
default.

## Fifteenth round: a window block's row order becomes a choice

The fourteenth round ended with one shape above DuckDB on memory, window_wide, and named
the reason: DuckDB writes a window's rows in partition order, this engine kept the order
they were read in, and keeping it means every row's answers wait in memory for the rows
read before it. Contract 1.11 makes that a field of the block, `preserveOrder`, off by
default.

**Off (the default).** The engine is free to choose, and takes whichever of the two forms
moves less per row (below). In the partition-ordered form the plan is built once over the
collected frame. It is then cut into runs of whole partitions of about 131,072 rows
(`ARTIO_WINDOW_ORDERED_ROWS`); a piece's rows are gathered, answered, filtered and projected
together on one core and handed on, in the plan's order, with about as many pieces in flight
as there are workers. The rows leave grouped by partition. Nothing holds answers for the
whole frame.

**On.** The path the fourteenth round measured: the whole frame is answered, by chunk, and
the rows leave as they were read.

**The choice with the setting off.** The partition-ordered form gathers every column of the
frame into the plan's order, once. The input-ordered form leaves the frame where it is and
scatters each answer back to its row. Both are a cache miss per row per column at these
sizes, so the engine compares bytes per row (`transforms.OrderedMovesLess`): the frame's (8
for a fixed-width column, 16 and a sampled average length for a string) against the
answers' (4 for an integer ranking, 8 for a fractional ranking or an aggregate, 4 and the
owner column's bytes for lag, lead, first_value, last_value and nth_value). The rows leave
by partition only when the answers are strictly the larger; a tie goes to input order.
`ARTIO_WINDOW_ORDERED=always|never` overrides the choice, for measurement and for the tests.

The rule was fitted at 50M rows on 48 threads (the box below, four writers, one run to a
process) over a frame of four bigint columns, 32 bytes a row, adding window columns one
family at a time:

| answers, bytes a row | window columns | by partition | input order | taken |
|---:|---|---:|---:|---|
| 4 | one ranking | 1,109 to 1,131 ms, 5.6 GB | 915 to 923 ms, 5.6 GB | input |
| 20 | two rankings, lag | 1,244 to 1,248 ms, 5.8 GB | 1,181 to 1,187 ms, 5.3 to 5.6 GB | input |
| 32 | and a lead | 1,284 to 1,300 ms, 5.8 GB | 1,273 to 1,311 ms, 5.6 GB | input (tie) |
| 44 | and a first_value | 1,340 to 1,363 ms, 5.8 GB | 1,401 to 1,419 ms, 6.2 GB | partition |
| 56 | and a last_value | 1,423 to 1,567 ms, 6.1 to 6.4 GB | 1,493 to 1,679 ms, 6.8 to 6.9 GB | partition |
| 92 | window_wide's eleven | 1,551 to 1,588 ms, 8.2 to 8.8 GB | 1,973 to 2,060 ms, 9.5 to 9.6 GB | partition |

join_window_agg is the first row's case in the suite: one row_number over a three-column
frame. Forced by partition it took 1,293 to 1,640 ms and 4.8 to 4.9 GB against 1,156 to
1,245 ms and 4.6 to 4.7 GB in input order, so it is answered in input order in both
settings.

Apart from that choice the rows keep their input order, whatever the setting, where the
block takes the two-pass read (a replayable source, a computed column and a filter on the
window: everything here), where its window columns do not share one OVER clause, or where
a partition is larger than 1,048,576 rows (`ARTIO_WINDOW_ORDERED_MAX_PART`): a piece is never
less than a partition, and past that size the input-ordered path spreads one partition's
evaluation over the cores, which a piece does not.

**Measured** on the development laptop (12 cores, not a quiet machine), window_wide, the
same 803,141 output rows in both settings:

| rows | setting | time, reps after warm-up | peak RSS, one run per process | live heap at the peak |
|---|---|---:|---:|---:|
| 5M | off | 116 to 127 ms | – | – |
| 5M | on | 114 to 117 ms | – | – |
| 10M | off | 209 to 218 ms | 1.39 to 1.41 GB | 513 MB |
| 10M | on | 218 to 223 ms | 1.84 to 2.38 GB | 889 MB |

At 10M the live heap with the setting off is the collected frame (309 MB: four columns of
ten million), the plan (50 MB) and the pieces in flight; with it on, the answers for every
row are added (int32 rankings 346 MB, int64 153 MB). The fourteenth round's window_wide
figures (10.5 GB, 724 ms on that round's box) are what `preserveOrder: true` gives.

**Measured at 50M rows on 48 threads.** The fourteenth round's box was returned; this is
another, and its figures are not comparable with that round's: an AMD EPYC 7443P, 24 cores
and 48 threads, 62 GB of memory, Ubuntu 26.04, Go 1.26.8, DuckDB 2.0.0, Polars 2.1.0, the
same 50M-row lake, 12 writers. window_wide, 2,500,000 output rows:

| | time, best rep | peak RSS, four runs in a process | peak RSS, one run per process | output |
|---|---:|---:|---:|---:|
| Go, `preserveOrder` off (by partition) | 1,515 to 1,557 ms | 7.7 to 7.9 GB | 7.4 to 7.5 GB | 53 MB |
| Go, `preserveOrder` on | 1,941 to 1,974 ms | 9.8 to 10.0 GB | 9.6 GB | 28 MB |
| DuckDB (by partition) | 1,266 ms | 3.9 GB | – | 84 MB |
| Polars (input order) | 4,930 ms | 10.2 GB | – | 32 MB |

DuckDB's and Polars' output matched the default's and DuckDB's matched the
`preserveOrder: true` run's, 2,500,000 rows and 14 columns each. On this box the default is
22% faster than keeping input order and holds about a fifth less. DuckDB is still ahead on
the shape, 1.2x on time and half the memory. The live heap at the default's peak is 3.1 to
3.9 GB (the collected frame 1.55 GB, the writers' zstd history 0.5 GB, the plan and the
pieces in flight); with the setting on it is 4.6 to 5.3 GB, the difference being the
answers (int32 rankings 1.7 GB, int64 1.0 GB). The resident figure is two to two and a half
times the live one, which is the GOGC 200 headroom. What remains against DuckDB is the held
input-ordered frame and that headroom.

The other two window shapes on the same box, default setting, both in input order for the
reasons above: join_window_agg 1,276 ms and 5.5 GB over four runs (1,153 ms and 4.7 GB one
run to a process) against DuckDB's 753 ms and 8.5 GB; everything 3,938 ms and 11.0 GB (7.8 GB
one run to a process) against DuckDB's 4,010 ms and 13.7 GB. Both matched.

Two things about the measurement. With four writers instead of twelve the default's four-run
peak on window_wide was 10.2 to 10.8 GB and its single-run peak 8.2 to 8.8 GB: fewer writers
hold finished pieces longer. And in a process that runs the shape several times, some later
runs take about a second longer in both settings (the live heap sits at 3.3 GB while the
plan is built); the best rep is not affected and the cause is not yet found.

**The whole harness on one box at this build.** `docs/COMPARISON-20261113-LINUX.md`: every
shape at 50M and 5M rows against DuckDB and Polars on an EPYC 9254 (24 cores, 48 threads,
377 GB), 12 writers, all gates matching. On that box the default puts window_wide ahead of
DuckDB on time, 673 to 786 ms against 838 to 840, at 8.8 to 9.8 GB against 4.1; with
`preserveOrder` on it is 986 to 1,003 ms and 10.6 to 11.3 GB against Polars' 3,050 to 3,077
ms and 10.3 to 10.4 GB. The same document corrects the fourteenth round's writer count (that
harness ran with four, not twelve) and sets the two counts side by side. Open from that
run: join_window_agg's time at 50M moves between 650 and 1,400 ms from rep to rep, at both
writer counts and with `ARTIO_WINDOW_ORDERED=never`, so it is not the row-order choice;
DuckDB and Polars are steady on the shape.

**What the default costs.**

- Output size. A target written straight from the block gets its rows in partition order.
  On window_wide at 5M the data files are 13.7 MB against 9.6 MB in input order, and at 50M
  53 MB against 28 MB: the lake's event_id and updated_at rise with the input order and no
  longer compress as a run, while cust_id now does. It depends on the data; where the file's order matters, set the field.
- Floating-point aggregates downstream. A sum, average or deviation of doubles taken over
  the block's rows adds the same values in another order, so its last digit can differ from
  the input-ordered answer, and between machines of different core counts (the partitions'
  order follows the worker count). Rows, window answers and exact types are the same.
  The tests compare the two settings exactly on everything else and to six decimal places
  on those.

**Found on the way.** The filter after window_wide (`amount_cents - w_lag > 49000`) was
answered a row at a time in both settings: the integer-arithmetic kernel declined any column
whose null bitmap stopped at its last null, which is the shape a gathered or appended column
has. It now pads the bitmap to the batch. Single-threaded, the filter went from 0.36 s to
0.12 s of the run with the setting off; the first measurement of the new default was 20%
slower than input order for that reason and for pieces of 32,768 rows, which set up a gather
and an evaluation four times as often as they needed to.

The PySpark engine accepts the field and ignores it: Spark keeps no input order through a
window in either setting. The editor shows it as "Preserve input order" on a block with a
window column.

## Sixteenth round: the joins

The fifteenth round left two things open on the join shapes: join_window_agg at 50M rows
behind DuckDB and Polars (1,151 ms against 454 and 306 on that round's box), and its time
moving between 650 and 1,400 ms from rep to rep. This round took both, and found a
correctness bug on the way.

**Numbering only the rows a reader keeps.** join_window_agg numbers every event of a
customer by recency and its one reader keeps the first three. When a passthrough reader
bounds row_number from above (`<=`, `<` or `=` against an integer from 1 to 32) and every
window of the block is row_number over the same clause, the block is now answered for the
first k rows of each partition alone (`transforms.ComputeWindowTop`): rows past the bound
are never numbered, gathered or projected. Both forms of a window block take it, the whole
frame and the two-pass one, with `preserveOrder` on or off; the reader's other filters are
applied to the kept rows as before. `ARTIO_WINDOW_TOP=never` answers in full. The answers are
the full plan's, row for row: the runner test runs both and compares, and the engine_diff,
DuckDB and Polars gates match.

**A reader's filter stays above a window or a limit.** A filter a join or passthrough
declares over a block's plain column was routed into the block's read whenever the column
came straight from the source. For a block with a window that numbered or ranked the
filtered rows instead of the block's rows, and for a block with a limit it filtered before
the limit instead of after; either way the answer differed from Spark's, which pushes a
filter through a Window only on its partition columns and never below a Limit. The read now
takes such a filter only when the block has no limit and every window of the block
partitions by every column the filter names (dropping whole partitions leaves the other
rows' answers alone). The same rule guards the inferred `IS NOT NULL` on a join key and the
key filter carried to the far side of a join. The differential corpus gains
`window_filtered`, a row_number block read through a bound on the number, a plain column and
the partition column: 10,396 rows from both engines, where the engine before the change
returned 19,108. None of the benchmark shapes declares such a filter, so no published figure
moves.

**Late bigint and double columns decode into their cells.** A late-read bigint or double
column was decoded into a scratch slice and copied cell by cell into the frame's column; it
is now decoded straight into the column and, where the read holds nulls, spread from the
back, as the fixed-width reader already did. Not measurable on the shape; one buffer per
reader fewer.

**Measured at 50M rows on 48 threads.** The fifteenth round's box was returned; this is
another of the same model, not comparable in detail: an AMD EPYC 9254, 24 cores and 48
threads, 188 GB, two NVMe drives in an md RAID1 (the harness waited for the initial resync),
Ubuntu 26.04, Go 1.26.8, DuckDB 2.0.0, Polars 2.1.0, 12 writers, four runs to a process,
best timed rep. join_window_agg before and after the bounded form, same process shape, first
rep and the three after it:

| | first rep | reps two to four | peak RSS |
|---|---:|---:|---:|
| before (`9b6218a`) | 673 to 685 ms | 900 to 1,324 ms | 5.5 GB |
| after (`826b35a`) | 601 to 625 ms | 1,000 to 1,269 ms | 4.6 to 5.0 GB |
| DuckDB | 556 ms | 486 to 535 ms | 8.5 GB |
| Polars | 431 ms | 359 to 369 ms | 3.7 GB |

The bounded form takes 8 to 10% off the shape and a fifth off its memory (at 5M rows, 73 to
84 ms against 84 to 96, DuckDB 152, Polars 65); everything, whose window is a small part of
its cost, 2,345 to 2,533 ms against 2,507 to 2,642 and 9.2 GB against 10.9. The rep-to-rep
spread is the larger matter, and it is not the engine's work: over eight runs in one process
the CPU time is the same with and without it.

**Why the reps after the first are slower.** `memory.Reclaim` runs a collection at a
phase boundary where a large transient has just died (fourteenth round), and the collection
itself costs a millisecond or two. What costs is what the runtime does after it. The
collector's goal after a collection is a multiple of what it found live, which at a boundary
is the run's smallest point; the scavenger returns what the heap holds above that goal to
the operating system (the scavenger trace shows 0.5 to 1.3 GB a cycle), and the next phase
faults the pages back in, every thread at once. The first run in a process does not pay
this: its heap is growing, and a goal set on a growing heap sits above what is mapped. The
later runs pay it at every boundary. Measured on join_window_agg, four runs to a process:

| | reps, ms | peak RSS |
|---|---:|---:|
| as shipped | 600 then 1,000 to 1,300 | 4.6 GB |
| `ARTIO_NO_RECLAIM=1` | 611 to 830 | 12.3 GB |
| `ARTIO_RECLAIM_FLOOR=2g` | 606 to 651 | 9.4 GB |
| `GODEBUG=madvdontneed=0` (MADV_FREE) | 607 to 923 | 5.0 to 5.5 GB |
| transparent huge pages on (`always`) | 580 to 635 | 4.8 GB |

With huge pages the run faults 158,000 pages instead of 1.2 million and the churn is gone;
the box as leased had the setting at `never`, as did the fifteenth round's. Two engine-side
cures were tried and gained nothing: a collection between runs, when nothing is live, and
holding the collector's percentage after each collection so that the goal stays where the
heap stood (the rep spread and the fault counts were unchanged on join_window_agg,
window_wide and explode_agg). The runtime's own choices after a collection are not reachable
from the program, so the setting is the remedy, and `docs/MEMORY.md` says so. The CLI
runs one pipeline per process, so a production run sees the first-rep figure in either
setting; the harness's convention of discarding the first rep as a warm-up reports the later
ones, and this round's full-harness document gives both settings.

**The whole harness on the box.** `docs/COMPARISON-20261113-LINUX-2.md`: every shape at 50M
and 5M rows against DuckDB and Polars, 12 writers, all gates matching, at the box's huge-page
setting and again at 50M with the setting on. At 50M with it on, join_window_agg is 567 to
602 ms every rep against DuckDB's 492 and Polars' 340: a tenth of the fifteenth round's gap
to DuckDB and a quarter of its gap to Polars. On the other shared shapes the engine is ahead
of DuckDB except explode_agg, postgres_join_agg and postgres_ingest at eight readers.

**The shapes still behind, same box, huge pages on.** Three of the eleven shared shapes
were behind DuckDB after the round: explode_agg (764 against 570 ms), join_window_agg (567
against 492) and postgres_join_agg (1,141 against 481 at eight readers).

postgres_join_agg is the Postgres server's own scan. At eight readers the Go process
averages 3.6 cores over the run; the time is eight backends each scanning an eighth of a
7.3 GB table. DuckDB's scanner reads the same table over one backend per thread, 48 here.
The engine over 48 connections takes 532 to 545 ms (24: 601 to 638; 8: 1,129 to 1,145),
and postgres_ingest 2,107 to 2,138 ms at 48 against 2,160 to 2,279 at 24, where the write
is the bound. The document's `numPartitions` is now the read's parallelism when the caller
sets no `--source-readers`, as it is Spark's: the harness's eight-reader row is what the
document asks for, and what the two engines read alike. The remainder at 48 readers (DuckDB
481) is the row protocol: pgx decodes a DataRow a row at a time where DuckDB's scanner takes
the binary COPY stream; not done.

explode_agg is the aggregate: 75 million (tag, event_id) pairs into a count distinct over
sixteen groups. Its profile put 13 of 65 seconds in the distinct count's finish, 8 of them
on the first load of a probe into a bucket's table: a bucket of 73,000 pairs has a table of
4 MB, and 48 of those at once are not in any cache. A large bucket is now dealt by the next
bits of its hash into 64 sub-buckets first and each is deduplicated in a table that stays in
cache: 740 to 857 ms against 826 to 922 in one pair of processes, 812 to 889 against 872 to
920 in another, aggregate_wide and everything unchanged. (4,096 buckets in place of 64 was
tried first and was worse on every shape, 25% on aggregate_wide with 4 GB more resident:
the scatter into 4,096 chunk tails costs more than the tables gain.) What remains is the
design: a key hashes to one shard so that a group's rows reach it in order and float sums
match the row path to the bit, and sixteen keys keep sixteen of 48 workers busy through
the accumulate (streaming.go's preamble names this cost). Dealing rows out by range and
merging the workers' partial tables would use every core and change the last digit of a
float sum between runs, as the row-order setting does; that is a choice to make, not made
here. The key coding (7.7 of 65 seconds on the first load of each row's key string, a
random read into the batch) is the other item, open.

join_window_agg at 567 against 492: the read is a third of the profile and the window a
quarter; partitioning batches as they are read and decoding into the final frame are the
two structural items, both open.

**The distinct count, dealt.** The question was why a count distinct should wait on the
shard at all, since it has no order to keep. It need not. The shard does only what it alone
can, resolving a row to its group, and writes the group into the morsel's own buffer in its
run of the row permutation (`partition.sink`); once every shard has folded a morsel, one of
as many dealing goroutines as there are folding ones appends each (group, value) pair to the
bucket its hash names, in buckets of its own, so every core deals. At the end the same
bucket of every dealer is dealt by a counting pass into 256 sub-buckets in flat arrays
(nothing grows, nothing is copied) and each is deduplicated in a table that stays in cache;
the group is the shard and its code in one int64, so the count is exact and the sums stay
where they were. Four versions were measured on the way: tagging each row's group in place
cost more than it saved (sixteen shards writing one array, a cache line shared at every
boundary); the contiguous run was level; the flat radix pass took 9%; and coding the string
keys to batch-local ids in Prepare, where the rows are read in order, so that a shard reads
an int32 per row and looks a string up once per distinct key per batch (`localTable`,
4,096 keys, else the shard reads the strings as before), took the rest. On the box, huge
pages on, in the harness: explode_agg 648 ms and 6.7 GB against 764 and 5.4 before (DuckDB
560 and 8.1, Polars 1,182 and 6.6 in the same run); aggregate_wide 1,143 ms and 8.2 GB
against 1,060 to 1,143 and 10.4 (DuckDB 1,582 and 8.4). Every DuckDB and Polars gate
matched, and the Spark differential on the seven aggregate documents. The profile of the
shape now runs 33 cores against 23 and has no single item above 11%.

**Float sums that do not depend on the division.** DuckDB's parallel `sum` and `avg` of
doubles are "affected by ordering" (its own words), and its operations manual's remedy for
results that differ between runs is `SET threads = 1`; Polars' streaming engine adds
partial sums with a plain `+=`. The aggregator here had avoided the question by keeping a
group's rows on one shard in row order, at the price of sixteen keys keeping sixteen of 48
workers busy. The float sum is now a binned (indexed) floating-point number after Ahrens,
Demmel and Nguyen (ReproBLAS; `binned.go`, a port with the fold fixed at three): a value is
split by exponent into bins 40 bits wide and each bin's part added exactly into a
fixed-width accumulator with a carry, so two sums of the same values in any order, or merged
from any partial sums, hold the same bits, and those bits are within a few units in the last
place of the exact sum (a plain running sum of a million tenths is off in the eleventh
digit; this one is exact). The row path, the fused accumulator and the distinct sum all use
it, so every division answers the same bits: the frame path's per-worker-tables-merged
division, which float sums used to force off, is open to them, and the streaming path can
deal a morsel with few distinct keys out by row range (`horizontal`: one slice per
goroutine into its own partition, merged into the shards at the end, the dealt distinct
count told where each shared key code went) while a morsel with many keys still goes by
key. Moments and the gathering accumulators keep key sharding; a grouping with them does
not go wide. The property tests sum the same values in random orders and random partial
sums and ask for identical bits, and compare the wide, the sharded and the row-path
answers to the bit over mixed morsels, nulls and composite keys.

What it costs: the binned add renormalises once per 2,048 deposits, not per value, and
looks its bin up by exponent, and with that the sharded path with binned sums is within a
few percent of the plain sum on explode_agg (665 to 766 ms against 660 to 716 over two
processes each); dealt out by row range the same shape is 630 to 723, level with the plain
sum. Measured on the way: resolving a wide morsel's keys to the shared codes once per
partition under a lock cost 200 ms of lock contention (resolved once per morsel instead);
re-dealing every wide-tagged distinct pair at the finish cost 100 ms (needed only when a run
mixed the two routings, where a group may carry two tags).

**Where the wide routing pays.** explode_agg's shards were no longer its bound once the
distinct count was dealt and the keys coded, so it gained nothing there. The shape it is for
is a few groups with several float accumulators: `bench/rivals5m/docs/region_sums.pipeline.json`
groups the 50M events by region (eight groups) with a count, two sums, two averages, a min, a
max and a distinct count over amount_cents, price and qty. On the box with huge pages on,
four runs to a process, two processes each: dealt out by row range 335 to 394 ms, kept on
the key's shards (`ARTIO_AGG_HORIZONTAL=never`) 475 to 542, both 5.0 GB; a third off. The
two routings' outputs are the same bits, floats included, which is what the binned sum is
for. The full harness run on the same build (`results-thp4` on the box) is within noise of
the round above on every shape, all 26 gates matching.

