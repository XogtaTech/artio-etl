# Moving etl-engine to Go: what is possible, what it costs

Written 2026-08-11. Every number here was measured on this machine tonight, not
estimated. The prototype in this repository is the evidence for the claims about
joins and transforms; the claims about Iceberg commits are about `pushparq`,
which already exists.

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
not plan to retire the PySpark engine; above roughly 6–7 million rows per join
it is simply the better machine, and it owns capabilities that would take a long
time to match.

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

Left side as shown, right side one fifth the size, every twentieth key null.
Both engines returned **identical row counts at every size**, which is the
result that matters most: they agree, including on nulls.

| left rows | output | Go total | Spark total | Go join | Spark join |
|---:|---:|---:|---:|---:|---:|
| 10,000 | 9,500 | **6 ms** | 3,690 ms | 5 ms | 177 ms |
| 100,000 | 95,000 | **40 ms** | 3,182 ms | 29 ms | 194 ms |
| 1,000,000 | 950,000 | **365 ms** | 3,247 ms | 297 ms | 258 ms |
| 5,000,000 | 4,750,000 | **2,490 ms** | 3,341 ms | 2,170 ms | 417 ms |
| 10,000,000 | 9,500,000 | 9,257 ms | **5,384 ms** | 8,671 ms | 1,767 ms |

Read that table twice, because it says two opposite things.

**Total wall clock**: Go is 600× faster at ten thousand rows and still nearly
50× faster at a hundred thousand. Spark's total barely moves between 10k and 5M
— about 3.2 s whatever you ask it to do — because almost all of it is startup.

**Join time alone**: Spark's join is close to flat, 177 ms at 10k and 1,767 ms
at 10M, because it parallelises and Go's hash join does not. Go's is linear.
They cross at about **1 million rows** on the operator, and at about **6–7
million rows** on total wall clock.

So the honest summary is: *Go wins overwhelmingly on small and medium batches
because Spark's overhead dominates them, and loses on large ones because Spark's
execution is genuinely better.* Not "Go is faster".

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
| **SCD2** | moderate–hard | MERGE semantics, effective-from/to, tracked-column comparison |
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
