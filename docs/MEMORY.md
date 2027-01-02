# Memory: the budget, the representation, and what is still unbounded

Four changes, in the order they happened: a declared ceiling that a join spills
to disk rather than exceed; a columnar frame that cut what a cell costs to hold
from 80 bytes to 8; a spill encoder that writes those columns instead of
turning them back into rows; and a streaming seam that stops the inputs and the
output being held at all.

The order matters, and so does where it ended up. The budget came first and
worked, but every measurement it produced was dominated by a representation
spending most of its bytes on padding. Fixing the representation — and then the
key, and then the encoder — moved the numbers by an order of magnitude and, in
doing so, **removed most of the budget's reason to exist**: the hash table it
bounds is no longer where a join's memory goes. §4 is that argument and §5 the
measurement behind it — a document that only recorded the wins would be hiding
the most useful thing here.

The fourth change answers it. The budget bounds the table; the seam bounds
everything else, and the two compose: a 5M-row join over a thirty-column table
goes from **4.68GiB to 213MiB**, and what is left is the build side, which is
the part `--memory` was always able to govern.

---

## 1. The budget

```
artio-etl --memory 4GiB --spill-dir /var/tmp/artio-etl run pipeline.json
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

### Spill files

Spilled rows are encrypted (AES-256-GCM), under a key that each spill makes for itself
and that is only in the memory of the run. Nobody can read the files of a run that was
killed, or of a host that lost its power. A file that was changed or cut off ends the run
that reads it with an error. Versions before v1.7.6 wrote the rows in the clear. What the
host swaps out of memory is the host's affair: turn swap off, or encrypt it.

Each spill is a directory of its own, `artio-etl-spill-*`, in `--spill-dir` (by default
the OS temp directory). Only the user running the engine can open it, and it is removed
when the run is done with it.

The PySpark engine leaves spilling to Spark, which encrypts its local files when
`spark.io.encryption.enabled` is set as the session starts. The engine sets it in a
session that it makes with the reveal jar. In a session that somebody else made, on a
cluster for one, it is theirs to set, and a run that reveals without it logs
`REVEAL_SPILL_NOT_ENCRYPTED`.

A run that is killed cannot do that. `run`, `serve` and `replay` therefore begin by
removing the spill directories under `--spill-dir` whose process is gone, and log each
one. A directory is taken only if the engine named it, the same user owns it, and the
lock its process holds for as long as it lives is free, so runs that share a
`--spill-dir`, in containers of one host too, leave one another's alone. Not swept:
directories of versions before v1.7.5, which have no lock file; a `--spill-dir` that is
not on a local disk of the host, where another host's lock may not be seen; and Windows.
Remove those by hand.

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
budget, capped at 128.

A partition is written as **batches of columns**, not as rows: the row indices as
one array, then each column's storage as it sits in memory. A partition read
back is a frame, which the join keys and probes with exactly the same `table`
and key functions the resident path uses — so the spilling join is not a second
implementation with its own bugs, it is the same one over a smaller slice.

Batch size is memory, and it is why the partition count is capped. Every open
partition accumulates a batch before writing it, so the cost is partitions ×
batch × row; the batch size is derived from the budget to keep all of them
together under an eighth of it, with a floor so that a small budget does not
degenerate back into writing a row at a time.

---

### 3a. The streaming seam

A budget can only divide what an operator holds on purpose. It cannot do
anything about what an operator was *handed*, or about what it is expected to
return, and on real shapes those are almost all of it.

`frame.Stream` is the seam that fixes that — a sequence of batches, ending at
the first error:

```go
for batch, err := range s {
    if err != nil {
        return err
    }
    ...
}
```

Three things consume or produce one today:

- **`joins.ExecuteStream`** probes a streaming side against a materialised build
  side, emitting one output batch per input batch. Only the probe-driven types
  do this — inner, left, semi and anti decide each probe row against the table
  and are finished with it. A full join owes the build rows that nothing
  matched, which is knowable only after the last probe row; a right join is that
  with the sides swapped. Both could stream with a tail batch and neither does.
- **`targets.Writer`** lands batches as they arrive. All three formats stream:
  CSV and JSONL by construction, Parquet as one row group per batch. The
  materialised `targets.Write` is now this writer with a single batch, so the
  two cannot drift in what they produce.
- **`frame.Of`, `frame.Batches` and `frame.Collect`** are the adapters at the
  boundary of the code that has not been converted. None of them bound anything
  — `Collect` in particular gives the whole bound back — and they exist so a
  streaming operator can be used before the thing feeding it streams.

- **`joins.ExecuteSharded`** takes *both* sides as streams and co-partitions them
  on the join key as they arrive, so neither is ever whole. It is the piece that
  makes the budget mean something; see §3b.

**The build side is not streamed and cannot be.** A hash join has to see every
build row before it can answer anything about the first probe row; that is what
blocking means, and no plumbing removes it. What the build side can do is spill,
which §3 already does. Between the two, a join's residency is the build table —
bounded by `--memory` — plus one batch each way, and nothing that grows with the
probe side or with the result.

### 3b. Sharding both sides, on the way in

`graceJoin` already co-partitions both sides — that is what a partitioned hash
join *is*, since equal keys hash equally and so shard p of one side can only
match shard p of the other. What it could never do is save anything, and §5
records it costing more peak memory than not spilling on every shape measured.

The sharding was never the problem. Sharding something already resident was.
`graceJoin` takes two frames, so by the time it is called both sides are whole
in memory and writing shards of them to disk is pure addition.

`ExecuteSharded` does it on arrival. Both sides come in as streams, each batch
is partitioned by key and written straight out, and nothing accumulates: the
join holds one build shard, its table, and a batch each way. The output is
sharded too — by the probe row that produced it — and merged back into probe
order as it is yielded, so the answer is identical to the resident join's, row
for row, and not merely as a set.

Two details make it usable by default rather than a mode to opt into:

- **A build side that fits is never written.** It is accumulated while its
  estimated table stays inside the budget, and if the stream ends first the
  resident probe-streaming join runs and no file is created. A dimension joined
  to a fact takes that path every time.
- **A stream does not know its own size**, so when the build side does overflow
  there is no way to compute a shard count from it — by the time you know, the
  shards are written. It uses the maximum. Over-partitioning costs throughput;
  under-partitioning costs the guarantee the budget was set to obtain, and
  erring toward the guarantee is the same choice made everywhere else here.

### 3c. Wiring it into a pipeline

A seam that only a hand-assembled caller can reach is a demonstration, not a
feature. The runner now plans a run before it opens anything.

**Every node's schema comes from the document.** A pipeline is a declaration, and
the declared column type already wins over whatever a driver or an Arrow schema
reports — that rule is what makes the two engines agree about a column whose
database type is vague. So a block's output shape follows from its columns, a
join's from its inputs and its type, and the whole pipeline's schema is known
before a connection is opened. That is not only convenient: a streaming target
has to commit to a CSV header or a Parquet schema before the first batch, and an
ambiguous join column or a transform that does not exist becomes a refusal
rather than a failure part-way through reading a database.

**A node is materialised only when it has to be**, and each rule is a thing that
genuinely cannot be answered a batch at a time:

| a node is held whole when | because |
|---|---|
| a `rowCount` guard names it | the guard runs before the node is consumed, and a stream does not know its size until after |
| more than one thing reads it | a stream can be handed over once |
| nothing reads it | nothing would close the cursor it holds |
| it feeds a full or right join | those owe the build rows nothing matched, known only after the last probe row |
| its target has a quality gate | uniqueness and a failing fraction are questions about the whole dataset |
| it is a grouped join | an aggregate cannot emit its first row until it has seen the last |
| the run is a dry run | it reports a row count without writing |

Everything else streams from the source, through projection, transforms and
filters, through the join, to the file. `planRun` is where those rules live and
`plan_test.go` states each of them as the reason it exists.

Being held whole and having a derivable schema are separate questions, and
conflating them was a bug. A grouped join is materialised, but its shape still
follows from the document — the group keys keep their column's type and each
aggregate takes the type its function produces — so `aggregate.OutputFields`
derives it and the planner applies it on top of the join's. Without that, the
node that *reads* a grouped join has nothing to plan against, and a pipeline
whose rollup feeds another join was refused outright:

```
UNKNOWN_INPUT: "df_final" reads "df_rollup", which is not produced
```

It also moves a class of error forward. An aggregate over a column the join does
not produce, an unregistered function, or an alias colliding with a group key is
now a refusal before a database is opened rather than a failure after the join
has already run.

## 4. What the budget does not bound

This is the honest list, and it is where the next work is.

**The budget bounds the hash table, and the hash table is no longer where the
memory goes.** This is the finding that matters, and it is a consequence of the
other work rather than a defect in the spilling. A join holds three things: its
input frames, its hash table, and its output frame. The budget governs the
second. Columnar cells made the frames eight times cheaper, and the packed key
with its chained build side made the table cheaper still — so on every shape
measured in §5, spilling now *raises* peak memory rather than lowering it. It
replaces a hash table that costs about 100MiB with disk traffic and batch
buffers, while the inputs and the output stay exactly where they were.

That does not make the budget useless: it is still a guarantee that a join will
not hold an unbounded table whatever the data turns out to be, which is the
thing an operator asked for. It does mean the flag no longer buys a smaller
process on ordinary work, and the honest advice is to leave it off unless the
build side's cardinality is the thing you are afraid of.

Where it cannot deliver, it now says so rather than reporting success — a join
that exceeds the budget comes back with `overBudget` and the figure it actually
held (§5). "Held" is the peak: the largest build-side partition and the table
over it, or the result, whichever is bigger. It used to be the result alone,
which meant a spilled join holding a whole partition resident reported the size
of whatever it happened to return.

**The probe side and the output no longer have to be held.** This was the whole
problem, and §3a is the answer to it: `frame.Stream` is a sequence of batches,
`joins.ExecuteStream` probes one batch at a time, and `targets.Writer` lands one
batch at a time, so a join's residency is its build table plus one batch in and
one batch out. Measured in §5: 4.68GiB to 213MiB on the shape the budget could
not touch.

**A declared pipeline now uses all of it.** `sources.Open` streams both the
JDBC and Iceberg readers — `sources.Read` is that drained into one frame, so
there is a single implementation — and the runner plans each node as either
streamed or materialised before a row is read. §3c has the rules. What is left
materialised is what genuinely cannot stream: a grouped join, a quality gate, a
dry run, a node two things read, and the join types that owe rows nothing has
matched yet.

**A spilling join does not also run in parallel.** Both paths partition, but for
different reasons, and only one is a correctness matter: exceeding the budget is
what the operator asked to avoid, while running on one core is merely slower. So
spilling is chosen first and the parallel path is skipped. The partitioning
schemes already agree, so doing both is a scheduling change rather than a
redesign.

**The build table is presized to the row count, not the key count.**
`make(map[K]int32, n)` costs the same 40 bytes a row whether the build side has
a million distinct keys or a thousand — measured, not assumed. Presizing avoids
rehashing a large build side, so this is a trade rather than a bug, but for a
low-cardinality join it is most of the table's cost and nothing is using it.
Sizing it from a sampled cardinality estimate is the obvious next move.

**Recursive re-partitioning is not implemented.** When the build side is so
large that even 128 partitions do not bring a slice under the budget, the slice
is joined anyway and the budget is exceeded for that partition. That case is
now reported: the peak is what `held` carries, so a run that could not be
divided far enough says so.

**Skew is not handled, only reported.** When one key carries most of the build
side, every row hashes to one partition and re-partitioning cannot separate
rows that are genuinely equal. A block-nested-loop pass over an oversized
partition would keep the budget here and is not implemented; the run reports
`overBudget` with what the partition cost.

**A change stream has its own division of the budget.** `serve --memory` splits it
between blocks and batches and spills a source transaction that does not fit
([CDC.md](CDC.md#memory)).

**The superseded rows of a history merge are not spilled.** The streamed merge
bounds both its inputs and its output; the rows it supersedes accumulate across
every partition and stay resident until the commit. For a delta that is the
day's changes. For a snapshot that changes a tracked column on every key it is
the table. `MergeResult.held` and `overBudget` carry it.

---

## 5. What it measured

Machine: 12-core Apple Silicon, 24GiB, Go 1.26.5, macOS. Peak RSS is the
process high-water mark from `getrusage`, measured in separate processes because
it is a per-process figure.

### The same 2M-row inner join, three representations

| | row-major frames | columnar frames, row spill | columnar throughout |
|---|---:|---:|---:|
| input frames | 467MiB | 57.9MiB | **58.2MiB** |
| peak RSS, no budget | 1.36GiB | 126MiB | **126MiB** |
| elapsed, no budget | 595ms | 101ms | **89ms** |
| 64MiB budget | spilled, 704MiB, 2.97s | does not spill | **does not spill** |
| 16MiB budget | spilled, 783MiB, 2.85s | spilled, 238MiB, 2.84s | **spilled, 164MiB, 345ms** |
| 4MiB budget | — | — | **spilled, 164MiB, 484ms** |

Output was byte-identical in every run — 1,848,648 rows.

The middle column is the state after the frames went columnar but the spill
encoder still wrote rows, and it is why that encoder was replaced: spilling a
frame meant materialising every 8-byte cell back into the 80-byte `Value` form
to encode it, which cost more than the frame being protected. Writing batches of
columns instead makes the 16MiB case **8× faster and 31% smaller**, and brings a
4MiB budget over twelve partitions into range at all.

### Where the budget stopped paying for itself

The same join at 20M rows, and two more shapes, with and without a budget:

| join | no budget | with a budget | |
|---|---:|---:|---|
| inner, 20M | 1.23GiB / 3.41s | 128MiB → 1.57GiB / 3.91s | 4 partitions |
| semi, 20M | 962MiB / 1.76s | 128MiB → 1.12GiB / 3.32s | 4 partitions |
| anti, 20M | 703MiB / 1.17s | 128MiB → 1.14GiB / 1.90s | 4 partitions |

**Spilling costs more than it saves on all three.** That is not the encoder any
more — it is §4's first point. Inputs are 533MiB and the inner join's output is
another ~880MiB, neither of them governed by the budget, while the hash table
the budget *does* govern now costs about 100MiB. There is nothing left for
partitioning to save, and the disk traffic and batch buffers are pure addition.

The measurement is worth keeping precisely because it is negative. The budget
was built, then the representation underneath it changed by an order of
magnitude, and the thing it was built to bound stopped being the problem.

### The wall is byte-shaped, and the trigger was measuring the wrong thing

The crossover below is a row count, which is the wrong unit for a memory
question. The same join at 5M rows, widening the left side with string columns:

| left columns | input frames | peak RSS | elapsed |
|---|---:|---:|---:|
| 2 (int, int) | 137MiB | 320MiB | 519ms |
| 10 (+8 text) | 1.85GiB | 2.58GiB | 820ms |
| 18 (+16 text) | 3.47GiB | 4.16GiB | 1.18s |
| 30 (+28 text) | 5.89GiB | **6.1GiB** | 1.80s |

A thirty-column row costs about **1.2KB**, against 29 bytes for a two-column
one. So a realistic wide table exhausts an 8GiB container at roughly **6 million
rows** — twenty times sooner than the ~125M-row point where Spark starts winning
on speed. **This engine meets its memory limit long before it meets its CPU
limit**, and the crossover table is a best case for a narrow synthetic join
rather than a description of the range it can serve.

Worse, the budget did not fire on exactly that shape, and when it did fire it
often fired for the wrong reason. Both were the same mistake: **the trigger
measured the build side's *frame* when what partitioning divides is its
*table*.**

A hash table holds keys and row positions. It is sized by how many rows it
indexes and how large their keys are; the columns nobody joins on never enter
it. Measured on this machine, the chained table costs:

| | per build row |
|---|---:|
| packed int64 key | **40 bytes** |
| rendered string key | **57 bytes** + the key text |

The old estimate was three times the build frame's bytes, calibrated against a
`map[string][]int` and left behind when the table became a `map[K]int32` over an
int32 chain. Against those figures it is wrong in both directions, and not
slightly:

- **A wide build side spilled when it fitted.** A 25-column build side of a
  million rows is a 666MiB frame, so the old estimate claimed a 2.0GiB table and
  partitioned four ways under a 512MiB budget. The table is 40MB. It fits with
  room to spare, and the spilling was pure loss — the one measurably harmful
  case, since partitioning something that already fits can only add.
- **A wide probe side did not spill, and could not say why.** A join holding
  4.74GiB reported success under a 128MiB budget, because the thing it measured
  — the narrow build side — genuinely was small.

Both are fixed. `tableBytes` estimates the table from its row count and its
sampled key length, and both the trigger and the partition count now use it;
`TestTableCostEstimateMatchesReality` checks the constants against a heap
measurement so they cannot drift again, and
`TestAWideBuildSideIsNotMistakenForALargeTable` pins the case that regressed.

The second one needed more than a better estimate, because there is nothing to
fix: when the *output* is what does not fit, partitioning the build side cannot
help. So a join now reports it:

```json
{ "overBudget": ["orders_to_customers (held 2.97GiB)"] }
```

That is the difference between a budget that is a guarantee and a budget that is
a setting which appears to have been accepted. `--memory` now either keeps the
join inside, or says plainly that it could not.

### What the seam was worth

One join end to end — probe side in, join, file out — run twice in separate
processes. The materialised run builds the whole probe frame, joins it, and
writes the whole result; the streaming run produces the probe side a batch at a
time and hands each output batch straight to the writer. Output was byte-for-byte
identical in every pair.

| shape | materialised | streaming | |
|---|---:|---:|---|
| 20M rows, 2 columns | 1.51GiB / 5.12s | **711MiB / 3.71s** | 2.1× less |
| 5M rows, 18 columns | 4.68GiB / 10.44s | **213MiB / 9.88s** | **22× less** |

The second row is the one that matters. That is the shape from the previous
section — the one where a join held 4.74GiB while reporting itself comfortably
inside a 128MiB budget, because the only thing the budget could see was a 40MB
hash table. Streaming takes it to 213MiB, and what remains *is* the build side
and its table, which is exactly the part `--memory` governs.

So the two mechanisms compose, and neither is sufficient alone. The budget
bounds the table. The seam bounds everything else. Before the seam the budget
was bounding the small half; after it, the halves are the same size.

It is also not slower. Streaming wins on wall clock in both rows, because a
batch that is written and dropped stays in cache and never has to be collected.

### How much is spent on rows that cannot match

Whether pruning is worth building depends on how much work a run does on probe
rows that produce nothing. Same 20M-row streaming join, varying only how many
probe keys exist on the build side:

| probe rows that can match | output rows | elapsed |
|---:|---:|---:|
| 100% | 19,000,000 | 3.78s |
| 50% | 9,400,000 | 2.48s |
| 5% | 800,000 | 1.40s |
| 0% | 0 | **1.24s** |

**A join where nothing matches still costs a third of one where everything
does.** That 1.24s is the floor: producing 20M probe rows, extracting 20M keys,
and doing 20M lookups that all miss. It is the ceiling on what any scheme for
skipping unproductive work can recover — and most of it is *producing* the rows
rather than probing them, since a lookup that misses is one hash and one bucket
read.

The conclusion is about where to put the effort. Making the probe cheaper — a
Bloom filter in front of the table, or range shards with min/max so a shard can
be skipped — attacks the smaller part of that floor. Not *reading* the rows
attacks the larger part, and needs the predicate to reach the source: a
`BETWEEN` derived from the build side's key range, pushed into the SQL where an
index can serve it, or into Iceberg where it prunes files and row groups before
anything is decoded.

Range sharding the spill specifically is not the move. Shard-level min/max only
prunes when the two sides' key ranges fail to overlap, which for a fact joined
to a dimension is never — every fact key is in the dimension by construction.
Hash shards are uniform for free, whereas ranges need quantile sampling or they
skew, and a skewed shard is the one that blows the budget. Ranges earn their
place for a different job: an ordered merge, or a range predicate that a hash
cannot express at all.

### The stats are already there

An Iceberg table carries per-file column statistics in its manifests — lower and
upper bounds, null counts, value counts — which is what makes file and row-group
pruning possible without reading anything. This engine was asking for none of
it: `readIceberg` called `tbl.Scan()` with no options at all, read every column
of every file, and trimmed afterwards. That contradicted the package's own
stated principle, which the JDBC path does follow: *a block that declares three
columns issues a SELECT for three columns, not a SELECT \* that is trimmed
afterwards.*

The projection is now pushed (`WithSelectedFields`), resolved against the
table's own spelling first, since Iceberg field names are case-sensitive and a
contract is written by a person — `CUST_ID` against a `cust_id` column would
otherwise be a scan that quietly returned nothing. Columns a scan does not ask
for are never decoded out of Parquet, and on a wide table that is most of the
read. The e2e tables are five rows, so this is verified for correctness and not
for speed.

The other half is the one worth building next, and it is where the earlier
question about range shards actually leads. `WithRowFilter` takes a boolean
expression and Iceberg uses the manifest stats to skip files before opening
them. A hash join reads its build side first, so by the time the probe side is
read the engine knows the exact range of keys that can possibly match — and can
hand Iceberg a `BETWEEN` derived from it, or an `IsIn` when the build side is
small. That is dynamic partition pruning, it needs no statistics this engine
would have to compute or maintain, and unlike a cheaper probe it attacks the
larger part of the floor measured above: the rows are never read.

It needs one thing first, which is a planning change rather than an operator
one: the runner reads every block before it joins anything, so nothing is
available to derive a filter from. Reading the build side first is what unlocks
it.

### What sharding both sides is worth

A 20M-row probe side joined to a **20M-row build side**, both generated as
streams so that neither is materialised before the join sees it — which is the
measurement the earlier spill numbers got wrong by handing the join two finished
frames.

| | peak | elapsed |
|---|---:|---:|
| build side resident (`ExecuteStream`) | 2.8GiB | 7.37s |
| co-partitioned, 256MiB budget | 764MiB | 9.99s |
| co-partitioned, 64MiB budget | **194MiB** | 9.97s |

**14× less at the tighter budget, and — for the first time — asking for less
memory gets you less memory.** That is the whole point: until both sides were
sharded on arrival, `--memory` was a dial connected to nothing, because the
build side it was meant to bound was handed over already resident.

The cost is about 35% more wall clock, which is the disk traffic and the merge.
Output was byte-identical to the resident join's in every pair.

So the three mechanisms compose, and each covers what the others cannot:

| | bounds |
|---|---|
| the streaming seam (§3a) | the probe side and the output |
| co-partitioning on arrival (§3b) | the build side |
| the budget (§1) | how large a shard's table is allowed to get |

### The pipelines themselves

Verified against the 25 published e2e pipelines, reading live Postgres, MySQL
and a governed Iceberg table. 23 run — the two refusals are the intentional
`scd2` and `cdc` load modes — and every one of them produces **byte-identical
output to the previous engine**, with the sole exception of the dead-letter rows
in the two pipelines that have quality gates, which carry a run id and a
timestamp that differ by construction between any two runs.

The sharded path is reached by a declared pipeline rather than only by a test:

```
$ artio-etl run --file join_inner.pipeline.json --memory 1 ...
{ "spilled": ["df_j (128 shards, 5 build rows)"] }
```

Five build rows over 128 shards is a silly thing to do, and doing it on purpose
is the point — a one-byte budget is the smallest statement that the path is
live, the co-partitioning is real, and the answer does not change.

### A realistic pipeline: eight sources, seven joins, two targets

One join is not a pipeline. This is a star schema — 20M orders against seven
dimension tables, six of the joins streaming and one (`j_store`, read by both a
join and a target) materialised — writing 19,000,000 enriched rows and a
100,000-row dimension.

Where the time goes, isolated by running the same document three ways: reading
the sources and stopping, adding the joins but filtering the result away before
the write, and the whole thing.

| | wall | what it adds |
|---|---:|---|
| read 8 sources (25.6M rows) | 8.8s | |
| + 7 joins | 22.9s | ~14s of joining |
| + write 19M rows to Parquet | 25.3s | ~2s, because the writer overlaps the joins |

**The join is where the time is**, which is the opposite of the single-join
pipeline above, where the JDBC read dominated and the join was noise. Both are
true; which one you are looking at depends on how much work happens per row
read. That is the argument for parallelising the probe, and the measurement that
justifies it.

### Why the streaming join needs no key ranges

A hash table is immutable once built. Any number of goroutines can probe it at
the same time; each batch produces its own output frame and shares nothing but
the table it reads. So the probe parallelises by simply handing batches to
workers — no shuffle, no key ranges, no partition boundaries to get wrong.

Partitioning by key is what you need when a worker has to *own* part of the
table: to build it in parallel, or because it does not fit, which is what §3b
already does. For probing, a key-range shuffle would be work added to solve a
problem that is not there.

Order is preserved by numbering the batches rather than keeping the workers in
step, so a slow batch can be overtaken without changing the file that comes out.
An error does not jump the queue either: a consumer sees the batches before the
failing one and then the error, the same prefix a serial run would have given.

### Provisioning the probe workers, and a measurement I got wrong

The curve has a knee at two workers per streaming join and is flat after it. The
full star pipeline, and the same pipeline with the write filtered away so the
joins are the bottleneck:

| workers per join | total | star | star peak | join-bound |
|---:|---:|---:|---:|---:|
| 1 | 6 | 45.1s | 1083MiB | 23.1s |
| **2** | 12 | **25.8s** | 1131MiB | **8.5s** |
| 4 | 24 | 25.5s | 1168MiB | 8.5s |
| 12 | 72 | 25.4s | — | 8.4s |
| 16 | 96 | 25.8s | 1400MiB | — |

**Correcting the record.** An earlier version of this section reported that
twelve workers a join made the star pipeline four times slower — 198s against
25s — and explained it as oversubscription: seven stages each asking for the
whole machine. That number was an artifact. It was a first run immediately after
a build, on a cold page cache, and the same setup produced a 463s reading for a
configuration that measures 25.3s when run warm. Re-measured in the middle of a
warm sequence, twelve and sixteen workers a join are indistinguishable from two.
There is no collapse. The explanation was tidy and the measurement was junk, and
a benchmark's first iteration should not have been trusted to carry an argument.

What is true is duller and more useful. **Over-provisioning costs memory, not
time**: ninety-six probe workers on twelve cores runs exactly as fast as twelve
and holds about 25% more, because every worker in flight is holding a batch.
**Under-provisioning costs a third of the run**, and there is exactly one way to
land there — one worker per join.

Which is what dividing the cores by the joins does, as soon as there are more
joins than half the cores. Seven streaming joins on twelve cores is 12/7 = 1 in
integer arithmetic, and the join-bound pipeline took 23.1s under that default
instead of 8.5s. The floor of two is what stops an arithmetic detail from being
the most expensive decision in the run.

So the rule is: divide the cores between the joins that run at once, and never
go below two. Given a choice between the two mistakes, make the memory one.
`--join-workers` overrides it.

### Wide rows: where the two engines meet

The star pipeline above is realistic in shape and thin in bytes — its widest
table has six columns. Real fact tables are not like that, and §5 already
established that this engine's limit is byte-shaped rather than row-shaped, so
the same pipeline was rebuilt over wide tables: **8 sources, 64 source columns**,
20M orders with twenty columns of their own, seven joins, producing
**19,000,000 rows of 57 columns** and a 14-column dimension. The Postgres source
is 4.2GB.

Both engines write the same thing, verified by counting the Iceberg table Spark
produced: 19,000,000 × 57 and 100,000 × 14.

| | wall clock | memory |
|---|---:|---|
| **Go**, 2 probe workers a join | **101–103s** | 4.5GiB peak RSS |
| **PySpark**, 8g driver + 2×4g executors (8 cores) | **102–107s** | 16GiB provisioned |

**They meet.** On the narrow pipeline the Go engine finished the same 20M rows in
25.7s and Spark could not get near it; widen the rows and the two are within a
few percent of each other. That is the crossover arriving through width rather
than through row count, which is the same lesson as §5's byte-shaped wall seen
from the other end: what decides this is bytes of work per row, not rows.

The memory column is the part not to skip. The Go engine's figure is measured
peak resident; Spark's is what it was *given* — a driver and two executors sized
to hold what they hold. Parity in time at a quarter of the provisioned memory is
a different result from parity in time.

Two caveats, both learned the hard way. Every number here is a warm run: the
first Go run of the wide pipeline took 143s against 101s warm, the same
cold-cache effect that produced a fake 198s reading earlier in this document.
And Spark needs its executor memory set explicitly — the engine's allocator asks
for 10g executors by default, which a 4g worker refuses to launch.

The worker knee does not move with width:

| probe workers a join | wall | peak RSS |
|---:|---:|---:|
| **2** | **101.4s** | 4529MiB |
| 4 | 102.9s | 4762MiB |
| 8 | 103.5s | 5295MiB |

Flat above two, with memory the only thing that grows — the same shape as the
narrow pipeline, so the default holds.

### A hundred columns: Spark pulls ahead, and a hypothesis of mine fails

Two of the eight tables widened to **100 columns** and the rest to 20–30, giving
340 source columns and a **333-column output**; 8M orders against 2M customers,
10.2GB in Postgres. Both engines wrote the same thing, verified by counting
Spark's table: **7,600,000 × 333** and 100,000 × 63.

| | wall | memory |
|---|---:|---|
| Go, 2 probe workers a join | 586.3s | 7267MiB measured peak |
| **PySpark**, 8g driver + 2×4g executors | **391.0s** | 16GiB provisioned |

So across three widths of the same seven-join pipeline:

| output columns | Go | Spark | |
|---:|---:|---:|---|
| ~10 | 25.7s | — | Go dominant |
| 57 | 101–103s | 102–107s | parity |
| **333** | **586s** | **391s** | **Spark 1.5×** |

The crossover is a width, not a row count. At this width, cold and warm runs also
converge (580.2s against 586.3s), which is worth knowing: the cold-cache artifact
that produced two false readings earlier only bites when a run is short.

**And a prediction of mine did not survive.** I had said the 8192-row batch was
"almost certainly a large part" of the peak, because 8192 rows of a 333-column
table is nearly 40MB against 800KB for six columns. Byte-shaped batches were
built, and:

| | wall | peak |
|---|---:|---:|
| 8192-row batches, no budget | 586.3s | 7267MiB |
| byte-shaped batches, no budget | 637.2s | 6949MiB |

**4% of the memory for 9% of the wall clock.** The batches were not where the
memory was. It was in the materialised build sides — 2M customer rows at 100
columns is a couple of gigabytes on its own — which is the thing `--memory`
already addresses, and the thing a batch size cannot.

### Where the budget finally earns its keep

The same pipeline, byte-shaped batches, under a 64MiB budget:

| | wall | peak | |
|---|---:|---:|---|
| no budget | 637.2s | 6949MiB | |
| **`--memory 64MiB`** | **524.6s** | **5714MiB** | `j_cust (128 shards, 2000000 build rows)` |

**18% faster and 18% lighter.** This reverses the finding in "Where the budget
stopped paying for itself" above, and the reversal is the point rather than an
embarrassment: that section measured narrow build sides, where the table was
~100MiB and partitioning it could only add cost. A 2M-row build side of 100
columns is a different object, and sharding it pays for itself twice over.

The budget is not a throughput tax that buys a memory guarantee. On wide data it
is faster *and* smaller. Which of those two regimes you are in is decided by how
much the build side weighs, and the engine reports which one it chose.

### Byte-shaped batches, but only under a budget

Two measurements pull in opposite directions. Without a budget, byte-shaped
batches cost 9% of the run to save 4% of the peak. With one, they are the
difference between finishing and not: the old row-shaped batching under the same
64MiB budget had **not finished after 66 minutes** and was using 9% of a core —
thrashing rather than computing — where byte-shaped took 8.7 minutes. A 333-column
row at 8192 rows a batch is 40MB being sharded 128 ways.

So the batch is bounded in bytes exactly when the run asked to be bounded, and
left as a row count otherwise. That is not a compromise between two preferences;
it is the two regimes having different right answers.

One thing had to be fixed alongside it. The Parquet writer emitted **one row
group per batch**, so a byte-shaped batch would have written a file of hundreds
of tiny row groups — mostly footer, with statistics too fine-grained to prune on.
Row groups now accumulate to ~32MiB independently of the batch size, and
`TestSmallBatchesDoNotFragmentTheParquetFile` reads the file back to check that
200 batches do not become 200 row groups.

### The probe workers were doing nothing when it mattered

`--join-workers` reached `ExecuteStream`, the resident path. It did not reach the
sharded one, which joined its shards in a plain serial loop:

```go
for p := 0; p <= parts; p++ {
    joinPartition(p, parts, leftRun, rightRun, outRun, ...)
}
```

So a run that spilled was single-threaded in its join however many workers it was
given. That reframes the 100-column result above: the 64MiB run finished in
524.6s **single-threaded**, against 637.2s for the unbounded run using every
core. The budget was not winning despite the parallelism; it was winning without
any.

Shards are independent by construction — equal keys hash equally, so shard p of
one side can only match shard p of the other — so they are now joined
concurrently, work taken rather than assigned because a hash is uniform over
keys and not over the rows behind them. Nothing is shared but the sealed input
files and the output run's per-shard accumulators, which are indexed by the shard
they belong to.

### Do workers and shard count have to rise together?

Yes in principle, no in practice, and the difference is worth stating because the
principle is a real constraint that simply is not binding yet.

A spilling join's resident set is `workers × (one shard's build table + a batch
each way)`. For a fixed budget B and W shards in flight:

```
tableBytes / shards  ≤  B / W      →      shards  ≥  W × tableBytes / B
```

**Shard count scales linearly with workers.** And it is pulled the other way by
the write side, where `parts × batchRows × rowBytes` is memory nobody accounted
for — at 333 columns that is already ~82MB at 128 shards.

It is not binding because the shard count is not derived from the budget at all:
a stream does not know its own size, so `parts` is pinned at `maxParts` = 128. On
the 100-column pipeline that made one shard's table about `80MB / 128 ≈ 625KB`,
three orders of magnitude under a 64MiB budget. There is room to raise the worker
count without touching the shard count, and the rule above only becomes the
correct one once `parts` is computed rather than maxed.

### What deriving the shard count was worth

The 100-column pipeline again, with the shard count computed from the write
buffers instead of pinned at 128 — which chose **44 shards**, not 128:

| | 128 shards | 44 shards | |
|---|---:|---:|---|
| 64MiB, 2 workers | 1648.2s | **381.9s** | 4.3× |
| 64MiB, 8 workers | 408.2s | **370.7s** | 1.1× |

The 2-worker collapse was the shard count, not the worker count. 128 shards over
2 workers meant 64 rounds of seeking across a set of files whose write buffers
alone came to four times the budget; at 44 shards the worker count barely
matters, because each shard is now enough work to be worth the seek.

**370.7s is the best this pipeline has run**, against 391.0s for PySpark on the
same data with 8g of driver and two 4g executors — so on the widest schema
measured here the two have swapped places again, narrowly.

The worker-versus-memory coupling shows up plainly: 6710MiB at 2 workers against
7676MiB at 8, for 3% of the wall clock. More workers means more shards in flight
and each one is holding its slice of the build side.

### The budget is per run and is enforced per join

The honesty fix works, and immediately shows the next thing wrong. Under 64MiB:

```json
"spilled":    ["j_cust (44 shards, 2000000 build rows, held 209MiB)"],
"overBudget": ["j_store (117MiB)", "j_cust (209MiB)", "j_prod (609MiB)",
               "j_site (121MiB)", "j_final (432MiB)"]
```

Five joins, each admitting it held more than the whole run was allowed. That is
the reporting doing its job — and it exposes that **`--memory` reads as a budget
for the run and is applied as a budget for each join**. Five joins each inside a
4GiB budget hold 7.5GiB between them.

Which is exactly what the 4GiB run shows:

```
4GiB, workers 8: wall=626.7s peakRSS=7492MiB
        spilled=None
        overBudget=None
```

**7492MiB held under a 4GiB budget, and nothing reported.** Every individual join
was inside 4GiB, so none of them had anything to declare. The number that was
exceeded is one no operator can see.

There is a second half to it. A join decides to shard by comparing the *table*
against the budget, but `Held` measures the frame and the table together — so
`j_prod` reports holding 609MiB under a 64MiB budget while never sharding,
because its table is 40MB and fits. That is not an inconsistency to paper over:
sharding divides the table and nothing else, so a join whose weight is in its
frame has nothing to gain from it. The engine is right not to shard and right to
say it could not honour the budget.

Both point the same way: the budget needs to be held by the *run* and drawn down
by the joins that are live at once, rather than handed to each of them in full.
That is a scheduling change, and it is where this should go next.

### Sizing the shard, measured

The 100-column pipeline under a 64MiB budget, as the shard stopped being a count
and became a size:

| shard policy | shards | shard size | batch | 2 workers | 8 workers |
|---|---:|---:|---:|---:|---:|
| pinned constant | 128 | 625KB | 64 rows | 1648.2s | 408.2s |
| derived from buffers | 44 | 79MiB | 64 rows | 381.9s | 370.7s |
| **sized at 128MiB** | **25** | **~136MiB** | **100 rows** | **369.6s** | **356.0s** |

**356.0s is the best this pipeline has run**, against 597.6s unbounded and 391.0s
for PySpark with 8g of driver and two 4g executors. The whole distance from
1648s to 356s is one question asked three ways, and only the third asking —
*how big should a shard be?* — was the right one. The first two asked how many.

Most of it came from escaping the constant; the last 3–4% came from sizing
properly. That ordering is worth remembering: the large win was in noticing a
number was never chosen, not in choosing it well.

The worker-versus-memory coupling is now visible in what the join reports of
itself:

```
2 workers: j_cust (25 shards, 2000000 build rows, held 343MiB)
8 workers: j_cust (25 shards, 2000000 build rows, held 1.24GiB)
```

Four times the workers, near enough four times the resident set, for 4% of the
wall clock — because each worker in flight is holding its own ~136MiB shard.
That is the constraint derived earlier, arriving as a measurement rather than an
argument, and it is the reason the budget has to be drawn down by the joins that
are live rather than handed to each of them whole.

### The writer, and what it was hiding

Everything above this point tuned the joins. Decomposing the 100-column pipeline
put that in proportion: with the output filtered away it runs in **152.5s**, and
whole it runs in **356.0s**. Writing 7.5GB of Parquet cost **203.5s — 57% of the
run**, more than eight JDBC reads and seven joins together, and it was the reason
the process averaged 2.27 cores against eight probe workers. Over half the run
was one goroutine.

Benchmarking split that into two independent defects:

| building a record | ms per 4096×333 batch | cells/s |
|---|---:|---:|
| walking the rows, doing nothing | 9.60 | 142M |
| **`Rows()` + `appendValue` per cell** | **35.00** | **39M** |
| **column-wise `AppendValues`** | **9.70** | **141M** |

The per-cell path pays a type switch and an interface assertion for every value
— 2.5 billion of them here — and the column-wise path costs no more than merely
walking the rows, so the whole of the difference was dispatch. It was the last
row-oriented thing in the engine, doing precisely what the columnar rewrite
existed to stop, and it survived because nothing measured the writer until it
became the bottleneck.

Building is 26% of the Parquet write and encoding plus compression is 74%, so
the two fixes are complementary. `appendColumn` hands Arrow the array the column
already holds; `--target-writers` deals batches to writers owning a part file
each. A table is a directory of part files, so the second was never a
constraint, only a habit — it costs the output's global row order, which nothing
downstream can observe, and is opt-in for that reason.

| | wall | CPU | parallelism |
|---|---:|---:|---:|
| before both | 356.0s | 808.3s | 2.27× |
| column writer, one file | 338.2s | 880.2s | 2.60× |
| **column writer, four files** | **196.0s** | 939.5s | **4.79×** |

**A caveat on that 196.0s.** A later sequence measured the same configuration at
275.6s, and eight writers at 266.5s — with CPU time up from 939s to 1370s for
identical work, which is the signature of a machine that has been running heavy
benchmarks for hours and is now clocking down. The *within-sequence* comparisons
hold, and every one of them says the same thing: parallel writing roughly halves
the run and takes parallelism from 2.3× to about 5×. The absolute figure depends
on the state of the machine, so 196.0s is the best measured and not a number to
quote out of its sequence. Four writers and eight are within 3% of each other.

One reading in that first sequence was 2375.1s at eight writers, with
parallelism of **0.51×** — a process using less CPU than wall clock, meaning it
was mostly not running. That is the same host-suspend signature as the 512MiB
reading discarded earlier, and the re-check of 266.5s confirms it. Recording CPU
alongside wall clock is what makes those visible in one glance instead of an
hour of forensics, and it should have been in the harness from the beginning.

### Giving Spark the tuning Go got

Every measurement above tuned one engine. Spark ran on defaults throughout,
which is not a comparison. Both engines were therefore run back to back in a
single sequence, so that machine state — which had already been caught inflating
one reading by six hours and drifting another by 40% — could not favour either.

| | wall |
|---|---:|
| **Go**, tuned across this document | **233.6s** |
| PySpark, 200 shuffle partitions (the default) | 367.1s |
| PySpark, 16 partitions + CBO | **820.9s** |
| PySpark, 32 partitions + CBO | 349.9s |

**Cost-based optimisation makes no difference here, and cannot.** Enabling it
leaves the plan identical — seven sort-merge joins, fourteen exchanges, no
broadcasts — because CBO needs table statistics and `ANALYZE TABLE` cannot run
against a JDBC relation. The only lever is `spark.sql.defaultSizeInBytes`, one
value for every source, so nothing can make a 100-row dimension broadcastable
without also making an 8M-row fact table broadcastable. It is not a setting
anyone forgot; it is inapplicable to this shape of pipeline.

**And the shuffle-partition default was already close to right.** The prediction
was that 200 partitions across fourteen exchanges on eight executor cores was
far too many. Cutting it to 16 made Spark **2.2× slower** — 7.6M wide rows over
16 partitions is nearly half a million rows apiece, enough to spill inside a 4g
executor. 32 is 5% better than the default and that is the whole of it.

So Spark's best here is 349.9s against 233.6s, and the honest finding is that
there was no easy configuration win waiting on its side. The one advantage it
still has and has not been given is a partitioned JDBC read: every scan is
`numPartitions=1`, so it reads each source single-threaded exactly as this
engine does.

### Reading the sources concurrently: a change that bought nothing

The sources are read strictly in sequence. A join drains its build side before
touching its probe side and the graph is walked depth-first, so on the
eight-source star schema the order is currencies, promos, channels, regions,
stores, products, customers — each to completion — and only then does the fact
table begin to stream. Seven sources finish before the eighth starts, and there
was not one goroutine in the source or runner path.

That looked like an obvious win. It was not. Prefetching each source a couple of
batches ahead, measured A/B/A/B against the same binary without it:

| | wall | CPU |
|---|---:|---:|
| sequential reads | 195.9s / 194.3s | 946.8s / 940.4s |
| prefetched reads | 195.4s / 195.8s | 955.0s / 951.8s |

Within one percent, for slightly more memory. It was reverted.

Two reasons, and the second is the one worth keeping. First, the implementation
read ahead *within* a source rather than starting sources early — the producer
goroutine begins when the stream is first ranged, which is the same depth-first
moment it would have been read anyway. Second, and fatally, making it eager
would not have helped either: with a two-batch buffer a source reads two batches
and blocks, so a two-million-row dimension is still read serially when its turn
comes. Buffering enough to change that is materialising it.

**The serialisation is structural.** A hash join cannot start until its whole
build side is in hand, so build sides genuinely precede probes; the only
concurrency available is running *independent branches* at the same time.

### Running the branches concurrently: also nothing

So that was tried too. Each streaming join was started at construction rather
than when something first pulled it, which makes the independent branches —
`j_geo`/`j_store`, `j_promo`, `j_cust` — build at the same time instead of in
document order. The handoff stayed at two batches, so it pipelined the work
rather than caching the read, and the build sides were already all resident
anyway: a join holds its build side from the moment it drains until the run
ends, so depth-first was building them in turn and then keeping all of them.

| | wall | CPU | parallelism |
|---|---:|---:|---:|
| depth-first branches | 193.4s / 195.2s | 923.7s / 954.4s | 4.78× / 4.89× |
| concurrent branches | 200.5s / 197.5s | 954.8s / 959.2s | 4.76× / 4.86× |

**2.4% slower, consistently** — both concurrent runs slower than both depth-first
runs, with slightly more CPU. Reverted.

The reason both attempts failed is the same and it is worth more than either
change would have been: **the read-and-build phase is compute-bound, not
latency-bound.** Parallelism sits at about 4.8× whichever way the work is
ordered, so there is no idle waiting for a concurrent branch to fill. JDBC
decode and frame building keep the cores busy already, and overlapping them adds
scheduling without adding throughput.

Which says something about where the remaining wins are. Reads, joins and writes
already overlap once the fact table is streaming — that is what the streaming
seam bought, and it is why parallelism went from 2.27× to 4.8× when the writer
stopped being serial. What is left is not sequencing but work per row.

### The decode path is not ours to fix

The obvious candidate was the JDBC reader, which builds a `frame.Value` per cell
on the way in — the same shape as the defect the Parquet writer had on the way
out, where fixing it was worth 3.6× on that stage. Reading 2M rows of 100
columns takes 15.5s, or 12.9M cells a second, against the writer's 39M before it
was fixed. It looked like the same bug twice.

It is not. Scanning the same query into holders and doing nothing else — no
conversion, no frame — takes **15.40s against 15.51s**:

| | wall |
|---|---:|
| full decode: `Scan`, convert, build the frame | 15.51s |
| the driver's `Scan` alone | 15.40s |

**Everything this engine does with a row costs 0.7% of reading it.** Making the
decode columnar would optimise seven-tenths of one percent. The remaining 99.3%
is the driver: the Postgres wire protocol in text mode, and `database/sql`
boxing every cell into an `any` before this package ever sees it.

The lever is therefore not our code but the driver interface — pgx's native API
reads binary results into typed values with no `any` in the path, where the
`database/sql` shim we use cannot. That is a Postgres-specific change and real
work, and it is the only thing left between here and the wire.

Worth noting how that was established: two benchmarks and half a minute, against
the hour it would have taken to write the columnar decoder and the day it would
have taken to notice it had achieved nothing. `BenchmarkDecodeWide` and
`BenchmarkDriverScanOnly` are kept for that reason and skip unless
`ARTIO_ETL_BENCH_CONNECTIONS` names a connections file.

### Crossover, end to end through the runner

Everything above measures operators. This measures a *pipeline*: `artio-etl run`
against `etl-engine run`, same declaration, same Postgres, from process start to
the last byte written. Twenty million orders joined to four million customers on
`cust_id`, every twentieth key null, both engines returning **19,000,000 rows**
at 20M — verified by counting the Iceberg table Spark wrote.

| left rows | **Go, end to end** | Go peak RSS | PySpark `local[12]`, 8g driver |
|---:|---:|---:|---:|
| 1,000,000 | **0.85s** | 77MiB | 6.74s |
| 5,000,000 | **3.20s** | 213MiB | 10.05s |
| 10,000,000 | **6.10s** | 373MiB | 14.69s |
| 20,000,000 | **11.96s** | 704MiB | 21.75s |

**There is no crossover in this range, and the curves diverge rather than
converge**: Go costs about 0.59s per million rows and Spark about 0.79s, on top
of roughly six seconds Spark spends before it reads anything.

That is not a contradiction of the ~125M figure above; it is a different
question. The operator benchmark hands both engines data that is already in
memory, so Spark can put twelve cores on the join and its per-row cost falls
below Go's. A pipeline reads from somewhere, and a single JDBC connection is
serial for everyone — neither engine can parallelise the thing that dominates,
so Spark's advantage never appears and its fixed cost never amortises.

The case that would change it is a source both engines can read in parallel: an
Iceberg table across many files, where Spark reads files concurrently and this
engine still reads record batches one after another. That is untested here and
is the honest place to expect the crossover to reappear.

Two things are worth noting about the Spark column. Its peak memory is not in
the table because the JVM is a child process, so measuring the Python driver
measures the wrong thing. And at its default driver memory the 20M run **failed**
— `Retried waiting for GCLocker too often`, a heap exhaustion — where the Go
engine completed the same pipeline in 704MiB. The 8g figure above is Spark given
what it needs, which is the fair comparison, but the default being insufficient
at twenty million rows is itself the operational point.

### What wiring streaming into the runner was worth

The same pipeline, before and after the runner used the seam — and the streaming
join is *single-threaded*, where the frame path ran the partitioned parallel
join across every core:

| left rows | frames + parallel join | streaming | |
|---:|---:|---:|---|
| 1,000,000 | 1.88s / 317MiB | **0.85s / 77MiB** | 4.1× less memory |
| 5,000,000 | 3.37s / 1262MiB | **3.20s / 213MiB** | 5.9× |
| 10,000,000 | 6.20s / 2216MiB | **6.10s / 373MiB** | 5.9× |
| 20,000,000 | 13.96s / 3481MiB | **11.96s / 704MiB** | 4.9× |

Streaming is five times lighter *and* slightly faster, despite giving up the
parallel join. Losing twelve cores cost nothing measurable because the join was
never the bottleneck in a pipeline that reads over JDBC — which is the same
lesson as the section above, arriving from the other direction. Restoring
parallelism inside the streaming join is worth doing when a source can feed it
faster than one connection can.

### The budget, in a real pipeline

The same 20M-row pipeline, varying only `--memory`:

| | peak RSS | elapsed | |
|---|---:|---:|---|
| no budget | 704MiB | 12.03s | |
| `--memory 256MiB` | 708MiB | 11.92s | does not shard — the table is 160MB and fits |
| `--memory 64MiB` | **227MiB** | 17.54s | `df_j (128 shards, 3999999 build rows)` |

All three wrote 19,000,000 rows. The middle row is the point as much as the
last: a budget the join already fits inside costs nothing, and the flag reports
plainly when it did have to shard.

### Crossover against PySpark, at the operator

This measures the join with both engines handed data that is already in memory.
It is the older question and the more flattering one; the pipeline measurement
above is what a scheduled run actually experiences, and it answers differently.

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

### The read is one connection, and that was the whole of it

The writer having been fixed, the reads were the next largest thing left. The
obvious suspect was our own decode loop: `database/sql` hands every cell back as
an `any`, so a 100-column row costs a hundred interface boxes and a hundred type
switches before it reaches a column. Benchmarking it said otherwise — over 2M
rows of a 100-column table, the full decode took **15.51s** against **15.40s**
for the driver's `Scan` doing nothing with the values. Our code was 0.7% of it.

That left the driver interface. pgx's native API reads the binary protocol into
typed destinations with no `any` anywhere in the path, which is precisely what
`database/sql` cannot do. Three variants of it, against the same table:

| reading 2M × 100 columns | wall |
|---|---:|
| `database/sql` + pgx stdlib (what we ship) | 15.93s |
| pgx native, `Values()` | 15.44s |
| pgx native, typed `Scan` into `pgtype` | 15.75s |
| pgx native, `RawValues()` — no decode at all | 20.15s |

All four are the same number. The variant that does no decoding whatsoever is
not faster than the one that decodes every cell, which is only possible if
decoding was never the cost. Two server-side timings said where the cost is:

| | wall |
|---|---:|
| server scans the table, sends nothing (`EXPLAIN ANALYZE`) | 0.31s |
| server formats it to `/dev/null` (`COPY TO PROGRAM`), no network | 5.70s |
| any client reading it over a socket | ~15.5s |

Reading the pages is nothing. Formatting 200M values costs the server ~5.4s, and
the socket and its single client backend cost another ~9.8s. 1584MB in 15.5s is
102MB/s over loopback, which will do gigabytes. Nothing was saturated: the read
was one connection, one server backend and one core at each end.

Splitting it is the entire fix:

| connections | wall |
|---|---:|
| 1 | 14.72s |
| 4 | **5.75s** |
| 8 | 5.73s |

4 connections give 2.56×, 8 give nothing more, and 5.73s is the server's own
5.70s floor — so the split takes the read to the point where the server, not the
client, is the constraint, and stops exactly there. `maxReaders` is 8 for that
reason.

The usual way to divide a table is a numeric key with min/max bounds, which
needs an indexed column, a prior pass to find the bounds, and a special case for
rows whose key is null. Postgres has something better: `ctid`, every row's
physical (page, slot) address. Page ranges are disjoint by construction, cover
null-keyed rows like any other, need no index and no bounds query, and each
reader scans only its own pages. `relpages` is a stale estimate maintained by
VACUUM, which affects only how evenly the work divides — the last range is left
unbounded above, so rows written since the last analyze are still read.

Through the whole 333-column pipeline, where the reads compete with the joins
and the writes rather than running alone:

| 333-column pipeline | wall | cpu | par |
|---|---:|---:|---:|
| control | 186.3s | 943.3s | 5.06× |
| `--source-readers 4` | 175.4s | 972.6s | 5.55× |
| **`--source-readers 8`** | **152.2s** | 986.0s | **6.48×** |
| control, repeated | 198.8s | 952.9s | 4.79× |

The two controls bracket 186.3–198.8s, so a single run is worth about ±12s and
the 4-reader figure sits inside that — it is not a result. 8 readers at 152.2s
are 21% below the control mean and well outside it, with CPU time up and
parallelism up from 4.79× to 6.48×, which is the machine doing more at once
rather than a lucky run. All five produced the same 7.7M output rows.

8 beats 4 here although they tied in isolation, because the pipeline reads its
sources one table at a time: each table gets the whole split to itself, and the
server has the headroom for it while the previous table's rows are still being
joined and written.

It is opt-in as `--source-readers`, for the same reason `--target-writers` is:
batches arrive in whatever order the readers produce them. Deterministic order
and parallel reads cannot both be had — holding partition 0's output back until
it is complete means buffering the whole partition — so the ordering is the
price, and the flag is where the choice is made. A partitioned read is otherwise
invisible: reading the same table over 2, 4 and 8 connections returns the same
row count and the same order-independent checksum as one.


## 6. The history merge, sharded — and the scan, in bulk

Two changes, measured together because they compound: the streamed merge now
merges its partitions in parallel, and the Iceberg scan builds frame columns
from Arrow columns instead of a Value per cell.

### The merge

The streamed merge partitions both sides by key on the way in, so a partition
of each is all that has to be resident. Those partitions are independent — a
key's incoming rows and its open rows hash to the same one — so they are merged
by several workers at once rather than one after another.

Measured on 5M customer profiles against a 5M-row historized dimension, on
twelve cores, unbounded budget, with the bulk scan in both columns:

| merge workers | partitions | wall | CPU | held |
|---:|---:|---:|---:|---:|
| 1 (serial) | 8 | 18.4 s | 28.4 s | 404 MB |
| 12 (default) | 96 | 11.7 s | 30.1 s | 403 MB |

**The held column does not move.** The first cut kept the partition count
fixed and held 3.4 GB at eight workers against 423 MB at one, because W workers
hold W partitions. The count is now multiplied by the workers, so finer
partitions divide back out to what one worker held. Sharding to go faster while
holding the whole table would have been a worse answer than the serial merge.

`--merge-workers` sets the count; 1 is the serial merge, and the two land the
same table — `TestTheShardedAndSerialMergesLandTheSameTable` runs both and
compares. A bounded budget divides itself between the workers rather than
exceeding itself: each holds a partition of both sides, so a ceiling that fits
two merges with two.

### The scan

The scan's inner loop was one 80-byte `frame.Value` per cell — 250 million of
them for this table — which the profile showed as a third of the run's CPU and
most of its garbage. Arrow hands over typed arrays and the frame stores typed
slices, so where the two line up the conversion is now a slice into a slice.
In CPU terms it went from 2.1 s (`valueFromArrow` plus `Column.Append`) to
0.14 s.

It is taken only where it is exactly equivalent: the file's type and the
declared type must agree, which leaves decimals, containers, declared types
that disagree with the file's, and nanosecond timestamps on the per-cell path.
`TestTheBulkReaderAgreesWithTheCellReader` compares the two paths cell by cell,
type by type, nulls included, because the fast path is only safe as an
optimisation of the slow one.

### Both together

| pipeline, 5M rows | before | after | |
|---|---:|---:|---|
| customer_dim_scd2, everything unchanged | 20.9 s | 11.7 s | 1.8x |
| customer_dim_scd2, fresh 5M-row load | 17.7 s | 13.4 s | 1.3x |
| customer_txn_summary (join and aggregate) | 9.7 s | 8.7 s | 1.1x |

The third line is the honest one. That pipeline's time is neither in the merge
nor in the conversion: it is allocation, spread across the join and the
aggregate, and it is what to measure next. The aggregate is also still one hash
table on one core, which is the next shard-shaped thing after this.

## 7. Reproducing it

```sh
# Memory, with and without a budget. Separate processes: peak RSS is a
# per-process high-water mark, so measuring both in one reports the larger twice.
go run ./cmd/spillbench -rows 2000000
go run ./cmd/spillbench -rows 2000000 -memory 64MiB
go run ./cmd/spillbench -rows 2000000 -memory 16MiB
go run ./cmd/spillbench -rows 20000000 -memory 128MiB
go run ./cmd/spillbench -rows 20000000 -type anti

# Row width, and the two sizing cases: bytes on the probe side, then on the
# build side. The first cannot be helped and says so; the second must not spill.
go run ./cmd/spillbench -rows 5000000 -text 28
go run ./cmd/spillbench -rows 5000000 -text 16 -memory 128MiB
go run ./cmd/spillbench -rows 5000000 -righttext 16 -memory 512MiB

# What streaming is worth. Separate processes, and it writes real files.
go run ./cmd/streambench -rows 5000000 -text 16 -mode materialise -out /tmp/sb
go run ./cmd/streambench -rows 5000000 -text 16 -mode stream      -out /tmp/sb

# Sharding both sides, with the build side as large as the probe side.
go run ./cmd/streambench -rows 20000000 -ratio 1 -mode stream               -out /tmp/sb
go run ./cmd/streambench -rows 20000000 -ratio 1 -mode shard -memory 64MiB  -out /tmp/sb

# What a run costs when nothing can match, which bounds what pruning can save.
go run ./cmd/streambench -rows 20000000 -match 0 -out /tmp/sb

# Crossover end to end. Needs bench tables in the e2e Postgres:
#   CREATE TABLE bench.orders   AS SELECT ... FROM generate_series(1, 20000000) i;
#   CREATE TABLE bench.customers AS SELECT ... FROM generate_series(1, 4000000) i;
# then the same pipeline document through each engine.
artio-etl run --file bench.pipeline.json --connections-file ... --warehouse /tmp/wh
etl-engine run --file bench.pipeline.json --connections-file ... --master 'local[12]'

# Crossover at the operator, Go side.
go run ./cmd/joinbench -rows 50000000 -workers 12

# Crossover, Spark side. Needs the etl-engine virtualenv, which has pyspark
# and the JDK discovery; ETL_ENGINE is a checkout of etl-engine.
PYTHONPATH="$ETL_ENGINE/engine/src" \
  "$ETL_ENGINE/.venv/bin/python" scripts/spark_joinbench.py \
  --rows 50000000 --sink noop

# What the read costs, and what splitting it buys. Needs a connections file
# with `finance_pg` and the bench tables; the partitioned read is Postgres only.
ARTIO_ETL_BENCH_CONNECTIONS=.../connections.json go test ./internal/sources/ \
  -run XXX -bench 'DecodeWide|DriverScanOnly|Pgx|ParallelRead' -benchtime 1x

# And that splitting it changes nothing but the order.
ARTIO_ETL_BENCH_CONNECTIONS=.../connections.json go test ./internal/sources/ \
  -run PartitionedRead
```
