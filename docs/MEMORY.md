# Memory: the budget, the representation, and what is still unbounded

Two changes give this engine a memory story: a declared ceiling that a join will
spill to disk rather than exceed, and a columnar frame that made the ceiling
worth having by cutting what a row costs to hold by roughly an order of
magnitude.

They arrived in that order, and the order matters. The budget came first and
worked, but the measurements it produced were dominated by a representation that
spent most of its bytes on padding. Fixing the representation changed which
numbers the budget is choosing between.

---

## 1. The budget

```
etlgo --memory 4GiB --spill-dir /var/tmp/etlgo run pipeline.json
```

`--memory` is the ceiling a run is allowed to hold. It is optional; with no
flag the engine behaves exactly as it did before one existed, which is to say
it holds whatever the data needs.

**Allocated must not exceed available.** Asking for more memory than the host
has is not a request the engine can honour, so it refuses at startup rather
than discovering it under load:

```
MEMORY_OVER_AVAILABLE: --memory 64GiB exceeds the 24GiB this host has;
allocate at most what is available
```

Exactly the host total is allowed. It is a strange choice but not an incoherent
one, and refusing it would make the check about taste rather than arithmetic.
Where the host total cannot be read — a platform without a `hw.memsize` or a
`MemTotal` — the check is skipped rather than guessed at.

Sizes parse in both conventions, because operators use both: `1KiB` is 1024 and
`1KB` is 1000. A bare letter is binary, matching `-Xmx` and
`spark.executor.memory`, so `--memory 2G` means the same thing here as it does
in the Spark engine beside it.

A run that spilled says so, in its result:

```json
{ "spilled": ["orders_to_customers (4 partitions)"] }
```

A run that silently got slower is a support question. A run that reports it
spilled is a budget that needs raising.

---

## 2. Where the memory actually goes

The original representation stored every cell as a `frame.Value`: a tagged
union carrying an int64, a float64, a bool, a string header and a 24-byte
`time.Time`, so a boolean column cost the same as a timestamp column.
**80 bytes a cell, whatever it held.**

Storage is now columnar. A frame keeps one `Column` per field, and a column
knows its type once for all its cells rather than once per cell:

| | before | after |
|---|---|---|
| int, float, bool, date, timestamp | 80 bytes | **8 bytes** |
| string | 80 bytes | 16 bytes (header; contents shared, not copied) |
| null | 80 bytes | **1 bit** |

`frame.Value` still exists and is still 80 bytes, but it is now a *view*: the
row an operator is currently looking at, materialised on demand and reused
across iterations. The cost of the row view is bounded by the number of rows in
flight rather than by the size of the data, and the join's hot paths — key
building and output projection — read and write columns directly and never
build one at all.

Two details are not obvious and are worth stating.

**Times are microseconds, not nanoseconds.** Nanoseconds in an int64 only reach
from 1678 to 2262, which excludes dates that turn up in real data — a zero
date, a year-9999 sentinel. Microseconds cover the whole range `time.Time` can
render, and are the unit Parquet, Iceberg and Spark use for a timestamp, so it
is the precision this engine could actually write out even when it held more.

**A column widens rather than coercing.** Every operator dispatches on a
`Value`'s own Kind, so a column declared `bigint` that is handed a float has to
keep behaving as it did when each cell carried its own type. Rather than forbid
that or pay a type tag per cell, a column that meets a disagreeing value
allocates a per-cell kind array from that point on. Uniform columns — which is
all of them in practice — never allocate it, and
`TestAUniformColumnDoesNotAllocateKinds` pins that.

### 2a. The join key was the next 80 bytes

Once cells stopped being the dominant cost, the hash key became it. A key was
rendered as a string (`"i:12345"`), which is general — it handles a composite
key over mixed types — and allocates once per row on both sides, into a
`map[string][]int` that at ten million distinct keys outweighed the frames
being joined.

When the key is a **single fixed-width column that both sides declare the same
way**, the int64 the column already stores is itself a usable key and the
rendering disappears. The condition is that the packed form must be one-to-one
with the rendered one, or the fast path would find different matches from the
slow one:

- **int, timestamp, bool** — one-to-one, so they take it.
- **float** — no. Finite floats are one-to-one, but every NaN bit pattern
  renders as `"NaN"`.
- **date** — no. Its key is the calendar day, so two instants inside one day are
  equal as keys and differ as microseconds.
- **string** — no packed form.

`TestThePackedAndRenderedKeyPathsAgree` runs both representations over the same
data for all six probing join types and compares row for row, because the
choice is made from the schema: without it, a pipeline's answer would depend on
the column type it happened to join on.

The build side also stopped allocating a slice per key. Rows sharing a key are
chained through one `int32` array — four bytes a row, no allocations — instead
of each key owning a `[]int`. The chain is built from the last row backwards so
that following it yields rows in **ascending** order, which is what makes a left
row's fan-out come out in build-row order on every path.

---

## 3. The spilling join

When the build side does not fit in the budget, the join partitions both sides
by hash of the key and joins one pair of partitions at a time. Nothing about
the answer changes; only how much of it is resident at once.

Two properties make this safe to substitute for the in-memory path rather than
being a second, differently-behaved engine.

**The output is in the same order.** Left rows are written to their partition in
input order, so each partition's output is ascending by input index, and a k-way
merge over the partitions restores the exact sequence the in-memory join
produces. `TestSpillingJoinMatchesInMemoryJoinExactly` asserts row-for-row
equality rather than set equality — a spilled join that returned the same rows
in a different order would produce a different file for the same pipeline
depending on how much memory the machine happened to have, which is a worse
failure than running out of memory because it is silent.

**A null key still never matches.** Null-keyed left rows cannot be hashed to a
partition, so they go to a partition of their own that is joined against
nothing — the correct answer for all four types that spill, and what keeps an
anti join finding the order whose customer is null.

Inner, left, semi and anti spill. A full join additionally needs the right rows
that nothing matched, which means carrying a matched-set across every partition;
a right join is that with the sides swapped. Both keep the in-memory path rather
than a half-tested fast one.

The partition count is chosen from the build side's measured size against the
budget, capped at 128. Higher is not better: each partition is a file with a
64KiB write buffer, so the buffers alone reach the budget's own scale.

---

## 4. What the budget does not bound

This is the honest list, and it is where the next work is.

**Source frames are still fully materialised.** The engine reads a whole table
into a frame before any operator sees it, so a join's inputs are resident
whatever the budget says. The budget bounds the join's *working set* — its hash
table and the partition it is currently joining — not the data it was handed.
An end-to-end bound needs streaming sources, which is a change to the source
layer rather than to the join.

**A spilling join does not also run in parallel.** Both paths partition, but for
different reasons, and only one is a correctness matter: exceeding the budget is
what the operator asked to avoid, while running on one core is merely slower. So
spilling is chosen first and the parallel path is skipped. Doing both is the
right end state; the partitioning schemes already agree, so it is a scheduling
change rather than a redesign.

**The spill encoding is row-oriented, and is now the expensive part.** Rows are
written with `encoding/gob` as `[]frame.Value` — the 80-byte form — because it
round-trips a `time.Time` without a hand-written codec and a spilled join is
already paying for disk. That was a reasonable trade when the frames were also
row-major. It is not any more: see the 16MiB row of the table below, where
spilling now costs *more* peak memory than not spilling, because materialising
rows to encode them is more expensive than the columnar frame it was protecting.
Writing columns instead — Arrow IPC, or anything that keeps the 8-byte form —
would fix it.

**Recursive re-partitioning is not implemented.** When the build side is so
large that even 128 partitions do not bring a slice under the budget, the slice
is joined anyway and the budget is exceeded for that partition.

---

## 5. What it measured

Machine: 12-core Apple Silicon, 24GiB, Go 1.26.5, macOS. Peak RSS is the
process high-water mark from `getrusage`, measured in separate processes because
it is a per-process figure.

### The same 2M-row inner join, before and after

| | row-major | columnar |
|---|---:|---:|
| input frames | 467MiB | **57.9MiB** |
| peak RSS, no budget | 1.36GiB | **126MiB** |
| elapsed, no budget | 595ms | **101ms** |
| 64MiB budget | spilled, 4 parts, 704MiB, 2.97s | **does not spill**, 126MiB, 100ms |
| 16MiB budget | spilled, 15 parts, 783MiB, 2.85s | spilled, 3 parts, 238MiB, 2.84s |

Output was byte-identical in every run — 1,848,648 rows.

The 64MiB row is the point. Before, a 64MiB budget forced a join of this size to
disk and cost 5× the wall clock to stay inside it. Now the same join fits, and
the budget costs nothing at all. The 16MiB row is the counterpoint from §4: the
spill path's row encoding now costs more than the frame it protects.

### Crossover against PySpark

Both engines on the same 12 cores, same problem, wall clock from process start —
a run that computes in 40ms but waits four seconds for a JVM is a four-second
run to whoever scheduled it. Left side as shown, right side one fifth of it,
every twentieth key null. Both engines return identical row counts at every
size. Spark writes to a `noop` sink so that it materialises the whole output
rather than letting `count()` prune the columns Go is producing.

| left rows | Go, was (4w, GOGC=400) | **Go, now (12w)** | Spark `local[12]` |
|---:|---:|---:|---:|
| 1,000,000 | 221 ms | **66 ms** | 4,379 ms |
| 5,000,000 | 1,554 ms | **313 ms** | 4,770 ms |
| 10,000,000 | ~3,000 ms | **647 ms** | 5,141 ms |
| 20,000,000 | 12,547 ms | **1,340 ms** | 5,540 ms |
| 30,000,000 | — | **2,073 ms** | 6,747 ms |
| 50,000,000 | — | **3,518 ms** | 7,446 ms |
| 75,000,000 | — | **6,240 ms** | 9,323 ms |
| 90,000,000 | — | **7,359 ms** | 9,743 ms |
| 100,000,000 | — | **9,424 ms** | 10,244 ms |
| 125,000,000 | — | 11,434 ms | 11,422 ms |
| 150,000,000 | — | 16,031 ms | **11,755 ms** |

The "was" column is the Go engine's own previously recorded timings, at its
then-best settings of 4 workers and `GOGC=400`. The Spark figures from that
measurement are deliberately not repeated beside them: they were taken against a
`count()` action, which lets the optimiser prune the string column the Go engine
was producing, so the two are not the same problem. Everything in the Spark
column here is the `noop` sink, which is not.

**Crossover moved from ~12–13 million rows to ~125 million**, roughly ten times.
Treat it as a band rather than a point: past about 90M the machine is close
enough to its memory limit that the curve gets noisy, and the two engines are
within 1% of each other at 125M.

### Threads became a lever again

Same 50M-row join, varying only the worker count:

| workers | join ms | speedup | (before, at 10M) |
|---:|---:|---:|---|
| 1 | 9,452 | 1.00× | 1.00× |
| 2 | 4,399 | 2.15× | 1.18× |
| 4 | 2,988 | 3.16× | **1.62× — the old peak** |
| 8 | 2,342 | 4.04× | 1.41× |
| 12 | **2,248** | **4.20×** | 1.17× |

The previous measurement found that twelve cores bought 1.6× and that it got
*worse* past four workers, and concluded the ceiling was memory rather than
synchronisation. That was right. With the allocation removed, scaling is
monotonic to 4.2× and the best worker count is now the whole machine.

The garbage collector agrees. `GOGC=400` used to take the join from 5,714ms to
2,516 — GC was about 55% of it, and the knob beat every core on the machine. At
50M rows now, the default collector runs the join in 4,730ms and `GOGC=400` in
5,263: **the knob has stopped mattering**, because there is little left for it
to collect.

### A caveat on the largest numbers

Above roughly 6GiB, peak RSS stops being a faithful measure of the working set
on macOS — the OS compresses pages under pressure, so reported RSS flattens
while the data does not. At 150M rows the frames alone account for 11.5GiB
against a reported 7.9GiB peak. The timings are still real; the memory figures
at the bottom of the table are floors, not measurements.

---

## 6. Reproducing it

```sh
# Memory, with and without a budget. Separate processes: peak RSS is a
# per-process high-water mark, so measuring both in one reports the larger twice.
go run ./cmd/spillbench -rows 2000000
go run ./cmd/spillbench -rows 2000000 -memory 64MiB
go run ./cmd/spillbench -rows 2000000 -memory 16MiB

# Crossover, Go side.
go run ./cmd/joinbench -rows 50000000 -workers 12

# Crossover, Spark side. Needs the etl-engine virtualenv, which has pyspark
# and the JDK discovery.
PYTHONPATH=~/Desktop/etl-engine/engine/src \
  ~/Desktop/etl-engine/.venv/bin/python scripts/spark_joinbench.py \
  --rows 50000000 --sink noop
```
