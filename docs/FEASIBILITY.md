# Moving etl-engine to Go: what is possible, what it costs

Written 2026-08-11. Every number here was measured on this machine tonight, not
estimated. The prototype in this repository is the evidence for the claims about
joins and transforms; the claims about Iceberg commits are about `pushparq`,
which already exists.

**Amended 2026-08-18.** §2a closed with a prediction: that a columnar frame was
the only change that would move the crossover materially. It was built, and §2b
records what it actually did. The measurements in §2 and §2a are left exactly as
they were taken — they are the reason the work happened, and a document that
quietly rewrites its own evidence after the fact is worth less than one that
shows both readings.

---

## 1. The short version

A Go engine is viable for a large share of what this platform runs, and the
reason is not that Go is fast. It is that **two of the three stages already
exist in Go**, and the missing middle is smaller than it looks.

```
        read                     compute                    commit
   ┌──────────────┐        ┌────────────────┐        ┌────────────────┐
   │   pullparq   │        │   THE GAP      │        │    pushparq    │
   │   copyparq   │  ───▶  │  joins,        │  ───▶  │  Iceberg /     │
   │              │        │  transforms,   │        │  Delta commit  │
   │  2,039 +     │        │  aggregates,   │        │                │
   │  3,531 LOC   │        │  SCD2, CDC     │        │   1,429 LOC    │
   │  ALREADY GO  │        │                │        │   ALREADY GO   │
   └──────────────┘        └────────────────┘        └────────────────┘
```

Your instinct — "treat each dataframe as ingestion and create files, then join
in Go" — is the architecture the existing tools were already built for.
`pullparq` extracts a database to Parquet with a chain-of-custody manifest;
`pushparq` commits landed Parquet into Iceberg or Delta *without a JVM*, and its
README already says where the rest belongs: *"General SCD and merge processing
belongs in the transform layer."* That transform layer is the thing that does
not exist yet, and it is what this prototype starts.

**Recommendation.** Build the Go engine as a *fast path*, selected per job, not
as a migration target. Route work to it by size and by feature, fall back to
PySpark otherwise, and keep both honest with one shared conformance suite. Do
not plan to retire the PySpark engine: it owns capabilities that would take a
long time to match, and above some join size it is simply the better machine.

*Where that size falls has moved.* It was ~12–13 million rows when this was
written; after the columnar rewrite it is ~125 million (§2b). The recommendation
is unchanged — route by size — but the routing threshold is now high enough that
most of what this platform runs falls on the Go side of it.

---

## 2. What was measured

### Fixed cost, before a single row is read

| | seconds |
|---|---|
| `validate` — contract only, no Spark | 0.12 |
| PySpark: import + session + first action | **3.88** |
| Go engine: entire run against live Postgres (read 2 tables, join, write) | **0.021** |

The 3.88 s is a local session with no cluster. On YARN, container allocation is
added on top of it.

### The same inner join, both engines, timed from process start

**These numbers were re-measured after the first version of this document used a
single-threaded Go join against Spark on `local[2]`.** That comparison gave one
core to Go and two to Spark on a 12-core machine, and the crossover it produced
(~6–7M rows) was wrong. What follows gives both engines the machine: Go with a
partitioned parallel join, Spark on `local[12]`.

Left side as shown, right side one fifth the size, every twentieth key null.
Both engines return **identical row counts at every size**.

| left rows | output | Go (4 workers, GOGC=400) | Spark `local[12]` | Go join | Spark join |
|---:|---:|---:|---:|---:|---:|
| 10,000 | 9,500 | **3 ms** | ~4,200 ms | 2 ms | — |
| 100,000 | 95,000 | **27 ms** | ~4,200 ms | 19 ms | — |
| 1,000,000 | 950,000 | **221 ms** | 4,223 ms | 169 ms | 351 ms |
| 5,000,000 | 4,750,000 | **1,554 ms** | 4,177 ms | 1,306 ms | 520 ms |
| 10,000,000 | 9,500,000 | **~3,000 ms** | 4,920 ms | ~2,500 ms | 1,383 ms |
| 12,000,000 | 11,400,000 | **4,435 ms** | ~4,600 ms | 3,836 ms | ~1,500 ms |
| 14,000,000 | 13,300,000 | 5,820 ms | ~4,800 ms | 5,120 ms | ~1,600 ms |
| 20,000,000 | 19,000,000 | 12,547 ms | **4,989 ms** | 11,556 ms | 1,714 ms |

**Total wall clock crosses at about 12–13 million rows**, not 6–7. Spark's total
barely moves across the whole range — roughly 4.2–5.0 s whatever you ask it to
do — because almost all of it is fixed cost.

**Join time alone** crosses far earlier, at about 2–3 million rows. Spark's join
is nearly flat (351 ms at 1M, 1,714 ms at 20M); Go's is linear and then worse.

Run-to-run variance at 10M is roughly ±12% (2,982 / 2,995 / 3,352 ms), so treat
the crossover as a band rather than a point.

---

## 2a. What parallelism actually bought — and what did

Worth reading before concluding "add more cores". Same 10M-row join, varying
only the worker count:

| workers | join ms | speedup |
|---:|---:|---:|
| 1 | 7,087 | 1.00× |
| 2 | 5,986 | 1.18× |
| **4** | **4,388** | **1.62×** |
| 8 | 5,023 | 1.41× |
| 12 | 6,052 | 1.17× |

**Twelve cores buy 1.6×, and past four workers it gets worse.** The partitioning
is clean — disjoint buckets, no locks, no shared state, and the race detector is
clean — so that curve is not a synchronisation problem. It is a memory problem,
and more goroutines allocating concurrently make it worse.

The GC knob shows it plainly. Same join, 4 workers:

| GOGC | join ms |
|---|---:|
| 100 (default) | 5,714 |
| 400 | 2,516 |
| off | 2,432 |

**Garbage collection was about 55% of the join.** Tuning it bought 2.3× — more
than every core on the machine did.

The root cause is the representation, and it is a design decision recorded in
`internal/frame/frame.go` rather than an accident:

- `frame.Value` is **80 bytes** — a tagged union carrying an int64, a float64, a
  string header and a 24-byte `time.Time`, so every cell pays for the widest
  member.
- A 4-column row is **320 bytes** of values plus a slice header.
- A 9.5M-row result is therefore **~3 GB** of allocation, per join.

That is why Go goes superlinear past ~10M rows (memory pressure) while Spark
stays flat, and why at 20M Spark's join is 1,714 ms against Go's 11,556 — 6.7×
faster.

**So the lever is not threads.** A columnar Arrow representation — 8 bytes per
int64 cell instead of 80, with nulls in a validity bitmap — would cut allocation
by roughly an order of magnitude, and it is the only change that would move the
crossover materially. Adding cores to the current layout is close to spent.

---

## 2b. What the columnar rewrite bought — measured 2026-08-18

§2a ended with a prediction: *"a columnar representation — 8 bytes per int64 cell
instead of 80, with nulls in a validity bitmap — would cut allocation by roughly
an order of magnitude, and it is the only change that would move the crossover
materially."*

It was built. The prediction was right about the mechanism and understated the
effect.

**Storage.** A frame keeps one column per field. A fixed-width cell costs 8
bytes and a null costs one bit; a string cell costs a 16-byte header with its
contents shared rather than copied. `frame.Value` still exists at 80 bytes, but
only as the row an operator is currently looking at — materialised on demand,
reused across iterations, and never built at all on the join's hot paths.

**And then the key.** With cells no longer dominant, the rendered string join
key became the largest cost: one allocation per row on both sides into a
`map[string][]int` that at ten million distinct keys outweighed the frames being
joined. A join on a single fixed-width column now uses the packed int64 the
column already holds, and rows sharing a key chain through one `int32` array
instead of each key owning a slice. Details, and why float and date keys are
excluded from it, are in `MEMORY.md` §2a.

**The same 2M-row inner join:** input frames 467MiB → **57.9MiB**; peak RSS
1.36GiB → **126MiB**; elapsed 595ms → **101ms**. A 64MiB budget used to force
this join to disk at 5× the wall clock; it now fits inside it with room to
spare.

**Crossover**, both engines on all 12 cores, wall clock from process start,
Spark materialising its whole output rather than counting:

| left rows | Go, was | **Go, now** | Spark `local[12]` |
|---:|---:|---:|---:|
| 1,000,000 | 221 ms | **66 ms** | 4,379 ms |
| 10,000,000 | ~3,000 ms | **647 ms** | 5,141 ms |
| 20,000,000 | 12,547 ms | **1,340 ms** | 5,540 ms |
| 50,000,000 | — | **3,518 ms** | 7,446 ms |
| 100,000,000 | — | **9,424 ms** | 10,244 ms |
| 125,000,000 | — | 11,434 ms | 11,422 ms |
| 150,000,000 | — | 16,031 ms | **11,755 ms** |

**Crossover: ~12–13 million rows → ~125 million.** Treat it as a band; past
about 90M the machine is near its memory limit and the curve gets noisy.

**"Adding cores to the current layout is close to spent" was true of that
layout, and only of that layout.** Twelve workers used to buy 1.6× and to get
*worse* past four. On a 50M-row join they now buy **4.2×**, monotonically, and
the best worker count is the whole machine. The `GOGC=400` knob that once took a
join from 5,714ms to 2,516 — GC being ~55% of it — now makes no difference at
all: 4,730ms at the default against 5,263 with it.

That is the useful lesson, and it generalises past this engine. Every ceiling
measured in §2a — thread scaling, the GC knob, the crossover — was the same
ceiling wearing three hats, and none of them were the thing they looked like.

Full numbers, method, and what is still *not* bounded: `MEMORY.md`.

---

## 3. Why the contract makes this cheap

The PySpark engine already separates the declaration from the execution, and by
more than is usually true of such claims. Of its 60 Python modules, **only 11
import pyspark**:

```
session.py            transforms/apply.py      transforms/aggregate.py
dry_run.py            targets/scd2.py          targets/cdc.py
registry/generate.py  quality/deequ.py         quality/gate.py
quality/native.py     quality/rules.py
```

Everything that decides *what a pipeline means* — `models.py`, `validation/`,
`interpreter/plan.py`, `lineage.py`, `manifest.py`, `catalogs.py`, `errors.py`,
`cli.py` — is Spark-free. `interpreter/execute.py` orchestrates a whole run
without importing Spark, because it is written against ports.

The practical consequence: **a second engine does not need a second contract.**
This prototype reads the same `*.pipeline.json` files the PySpark engine runs,
unmodified. Where the two engines disagree, it is about execution, never about
what was asked for — which is exactly the property that makes a dual-engine
platform maintainable instead of a permanent source of drift.

---

## 4. What the prototype proves

Built tonight, in this repository, ~2,000 lines of Go:

- **All eight join types**, run against the real pipeline documents and the live
  Postgres/MySQL fixtures, matching the answer key in the testing guide §3:

  | join | expected | Go engine |
  |---|---|---|
  | inner | 3 | ✅ 3 |
  | left | 5 | ✅ 5 |
  | right | 5 | ✅ 5 |
  | full | 7 | ✅ 7 |
  | semi | 3 | ✅ 3 |
  | anti | 2 | ✅ 2 |
  | cross | 25 | ✅ 25 |
  | passthrough | 3 | ✅ 3 |

- **The null rule holds.** A null key never matches, so order 14 is absent from
  the inner join and present in the anti join. Outer joins pad with *typed*
  nulls. A cross join whose sides share a column name is refused rather than
  emitting two columns with one name.
- **Transforms propagate nulls.** `upper` of a null email is null, not `"NONE"`.
  `coalesce` and `nullif` are the deliberate exceptions.
- **Projection is pushed into the database** — a block declaring three columns
  issues a three-column `SELECT`.
- **Typed errors with JSON pointers**, so a bad document fails with a location.

This is the part of your hypothesis that needed testing, and it held: the joins
really are all expressible in Go, and the fixture semantics come out right.

---

## 5. What is missing, and how hard each piece is

| capability | difficulty | note |
|---|---|---|
| Iceberg/Delta **append** | **done** | `pushparq append`, zero-rewrite AddFiles snapshot |
| Iceberg **upsert** | **done** | `pushparq upsert`, copy-on-write `ReplaceDataFiles`, atomic |
| Parquet write | easy | `arrow-go/v18` is already used by `copyparq` |
| Mainframe/EBCDIC source | **done** | `copyparq`, 3,531 LOC |
| Database → Parquet extract | **done** | `pullparq`, with chain-of-custody manifests |
| Aggregation / `groupBy` | easy | hash aggregate; the contract shape landed today in `aggregate.py` |
| Lineage (OpenLineage) | easy | it is JSON over HTTP, and needs no run |
| Run manifests | easy | already emitted by the prototype |
| **CDC apply** | moderate | needs sequence ordering and a watermark; `pushparq upsert` does the commit |
| **SCD2** | built, unwired | close-and-insert, soft deletes, absence detection and tracked-column comparison all live in `internal/targets`; see `docs/adr/0002`. This row read "needs MERGE semantics" until `iceberg-go` turned out to ship them already. |
| **Quality gates + dead-letter** | moderate | Deequ is Spark-based; rules would be reimplemented |
| **Delta upsert** | hard | `pushparq` supports Delta append only |
| **Spill to disk** | hard | the real boundary — see below |
| **Distributed execution** | out of scope | if you need a cluster, you want Spark |

### The one that actually constrains the design

**Everything is resident.** This engine materialises every node. At 10M rows the
benchmark's frames are comfortably into the gigabytes, and there is no spill
path. Spark's advantage above a few million rows is not only parallelism; it is
that it degrades gracefully when the data stops fitting, and this design does
not degrade, it fails.

Two honest options:

0. **Make the frame columnar.** On the measurements in §2a this is worth more
   than parallelism and GC tuning combined, and it is the precondition for the
   memory bound in option 1 being generous rather than tight.
1. **Bound it.** Route only jobs under a declared row budget to the Go engine
   and let the router send the rest to Spark. Simple, and matches where the
   measured win already is.
2. **Give up hand-rolled compute** and embed DuckDB (`go-duckdb`, CGO). That
   buys real SQL, spill-to-disk, a vectorised engine, and native Parquet — and
   it is the natural answer to "we can work on SQL transformations post that",
   since you would stop implementing SQL functions one at a time. The cost is
   CGO: cross-compilation and static linking get materially harder, which
   matters for a tool that currently builds anywhere Go builds.

My recommendation is (1) first, because it is cheap and the measurements already
justify it, and to treat (2) as the decision to make only if the Go engine's
share of jobs grows past what a memory bound allows.

---

## 6. Proposed shape

```
  pipeline.json  ──▶  router  ──┬──▶  Go engine    (small/medium, supported features)
       (one contract)           │       pullparq → joins/transforms → pushparq
                                │
                                └──▶  PySpark engine  (large, SCD2, CDC, quality)
```

The router decides on declared features and an estimated row count, and the
decision is recorded in the manifest so a run can always be explained. Both
engines emit the same manifest shape and the same lineage dataset names, so the
graph does not care which one ran.

**The conformance suite is the load-bearing part.** The 119 e2e assertions
already exist and are derived by hand from fixture rows chosen to break things.
Point them at both engines and any divergence becomes a test failure rather than
a discovery in production. That suite is what makes two engines safe; without
it, this is how a platform acquires two subtly different definitions of a left
join.

---

## 7. Suggested next steps

1. **Parquet output** via `arrow-go/v18`, so the Go engine's output is directly
   what `pushparq` consumes. This closes the loop end to end and is a day's work.
2. **Wire `pushparq`** as the target for `format: iceberg`, and run one existing
   pipeline entirely through Go, commit included.
3. **Aggregation**, matching the `groupBy`/`aggregates` contract that landed in
   the PySpark engine today (ADR 0008).
4. **Run the 119-assertion suite against the Go engine** for the subset it
   claims to support, and make that a gate.
5. **Then decide on DuckDB**, with the memory bound and the job mix as evidence
   rather than as a preference.

Steps 1–4 are all bounded and each ends in something demonstrable. Step 5 is the
only architectural fork, and it is better made after 1–4 than before.
