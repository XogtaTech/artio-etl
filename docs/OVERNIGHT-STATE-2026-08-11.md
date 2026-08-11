# Overnight state — 11 August 2026

> A readable version of this report is published at
> <https://claude.ai/code/artifact/6dc01847-e2cd-4ad8-b0fb-3963495e658f>
> (private to you until you share it).

Three pieces of work, in the order they happened. Everything is committed;
nothing is left half-applied. Read §0 if you read nothing else.

---

## 0. The one-minute version

| | state |
|---|---|
| **e2e stack** | All 7 services up. Two had been dead for 6 days; restarted. **119/119 assertions pass.** |
| **gomainframe → source-only** | Synced. Builds, 8/8 packages pass, consumer `copyparq` 7/7 passes. |
| **etl-engine → source-only** | Merged, **not** overwritten. 22 files in, 0 deleted. Engine suite green, UI 103/103 green. |
| **Go engine (new)** | `~/Desktop/etl-engine-go`, 10 commits. Runs **23 of 25** real pipelines; all 8 joins + grouping match PySpark. |
| **Re-verified at the end** | The 119 assertions were run again after all of tonight's work: still **119/119**. |

**The one thing to check first:** the etl-engine merge resolved a genuine
semantic collision — both sides had independently claimed contract version
**1.4**. I merged them so 1.4 means *both* table sources and grouping. Details
in §2.3. If you disagree, that is the decision to revisit.

**Nothing was destroyed.** A verified snapshot was taken before any change:
`~/Desktop/xogtatech-source-only-backups/xogtatech-source-only-20260811T015510Z`
(with `SOURCE_SHA256SUMS`).

---

## 1. The e2e stack

`raaga-outcomes` and `raaga-agent` were **down**, and had been since 3 August at
23:26 — about six days. Both died of the same cause:

```
KafkaError{code=_MAX_POLL_EXCEEDED, str="Application maximum poll interval
(300000ms) exceeded by 618468ms"}
```

Neither process polled Kafka for ~918 seconds against a 300-second
`max.poll.interval.ms`. A 15-minute gap in a poll loop on a laptop is the
machine sleeping. The consumers were evicted from the group and both processes
exited.

**Worth fixing properly.** `raaga_kafka/kafka_bus.py:69` turns *any* Kafka error
into a fatal `RuntimeError`:

```python
raise RuntimeError("Kafka consume failed: {}".format(error))
```

`_MAX_POLL_EXCEEDED` is recoverable — the right response is to rejoin the group
and carry on, not to exit. As it stands, every laptop sleep kills the agent and
the outcome consumer, and runs then sit in `PENDING` until someone notices. I
did not change this, because it is in `raaga`, not in tonight's scope.

**It happened again while I worked.** Both processes died a second time at
02:47 UTC, roughly nineteen minutes after I restarted them, with the identical
error — this time `exceeded by 677880ms`. I restarted them again and the stack
finished the night healthy, but this is a recurring failure mode rather than a
one-off, and it will keep silently stalling scheduled runs. I would raise this
from "worth fixing" to "fix first": three lines in `kafka_bus.poll` to treat a
poll-interval eviction as a rejoin rather than a fatal error.

Restarting: the pidfiles were stale, so `stack.sh` reported the components down
but `kill $(cat pids/…)` did not free the ports. The real listeners had to be
found with `lsof`. `stack.sh` is idempotent (`spawn` skips anything already
running), so once the ports were free a plain `./stack.sh start` fixed it.

After restart: all 7 services up, 25 pipelines published, scheduler lease held,
and the full verification suite passes — **25 + 74 + 20 = 119 of 119**.

---

## 2. etl-engine: merged, not copied

### 2.1 Why this was not a copy

`SOURCE_ONLY_MANIFEST.md` says `etl-engine` mirrors `~/Desktop/etl-engine`, so
the obvious move was to copy the newer tree over the older one. **That would have
destroyed a lot of work.** The two had diverged in both directions:

- Only in `~/Desktop/etl-engine` (the new work, commit `b9b68fe`, today):
  `transforms/aggregate.py`, `tests/test_join_groupby.py`,
  `docs/adr/0008-group-by-is-a-join-field.md`, plus `4145a99` (the JDK fix).
- **Only in `xogtatech-source-only`**: `cost.py`, `backfill.py`, `skew.py`,
  `partition_aggregates.py`, `spark_packages.py`, `sources/tables.py`,
  `targets/iceberg.py`, `fixture_scaffold.py`, six test modules, and
  `docs/COST_CONTROLS.md`.

The source-only-exclusive files appear in **no git history anywhere on this
machine** — not in `etl-engine`, not in `etl-engine-code`. They were written
directly into the delivery copy on 2–3 August and exist nowhere else. Local work
was 77 files, +6,451/−278; the incoming change was 22 files, +2,103/−17.

**Worth deciding in the morning:** that work is unversioned and lives only in a
directory the manifest describes as a mirror. It should probably go back into
the `etl-engine` repo so the next sync is a fast-forward instead of a merge.

### 2.2 How it was merged

A real 3-way merge, base = `94a73a9` ("sync", 1 Aug), ours = the live source-only
tree, theirs = `b9b68fe`. Git auto-merged `execute.py`, `lineage.py`, `models.py`
and `Inspector.tsx`. Two files conflicted.

Installed with `rsync --delete` excluding `.venv/`, `*.egg-info/`,
`node_modules/`, `spark-warehouse/`: **22 files added or modified, 0 deleted.**

### 2.3 The conflict that mattered — read this

Both sides had independently used contract version **1.4** for different
features:

- source-only: 1.4 = Iceberg/Delta **table sources**
- upstream: 1.4 = **`groupBy`/`aggregates`** on a join (ADR 0008)

A textual merge would have silently picked one description and left the other
feature undocumented at that version. Since both features now live in one
engine, I resolved it so **1.4 unlocks both**, and made `requiredVersion` in the
UI return `'1.4'` if *either* is used:

```ts
if (
  body.blocks.some((block) => isTableSource(block.source)) ||
  (body.joins ?? []).some(isAggregating)
)
  return '1.4'
```

The alternative was bumping one feature to 1.5, which I did not do: upstream's
ADR 0008 and its test suite both assert 1.4, and the schema pattern is
`^1\.[0-4]$`. **This is the decision most worth a second opinion.**

### 2.4 Verification

- Baseline before the merge: engine suite green (exit 0) with `JAVA_HOME` set.
- After the merge: engine suite green, UI `tsc --noEmit` clean, UI tests
  **103/103**.
- Merged schema is valid JSON and carries both gates (`groupBy` ×6,
  `aggregates` ×7, iceberg table sources ×5).
- `apply_grouping` is invoked at `execute.py:550`; `TableSourceReader` is still
  registered at `sources/__init__.py:35`. Both features are wired, not merely
  present.
- The full 119-assertion e2e suite passes against the merged engine.

**One incidental finding.** The incoming commit `4145a99` ("Pick a JDK Spark
supports") works: with `JAVA_HOME` unset, `spark_env.discover_java_home()` finds
`/opt/homebrew/opt/openjdk@21` and the Spark tests pass. Note that running
`test_spark_env.py` *before* the Spark tests in the same session poisons the
session-scoped fixture, because that file patches the environment. Harmless
(`stack.sh` always exports `JAVA_HOME`) but it will confuse someone eventually.

---

## 3. gomainframe: a clean fast-forward

`~/Desktop/mainframe/gomainframe` was strictly ahead — new `CHANGELOG.md`,
`copybook/malformed_test.go`, `canon/multiseg_nested_test.go`; modified
`parser.go`, `canon.go`, `multiseg.go`, `go.mod`/`go.sum`. Nothing was
source-only-exclusive, so this one *was* a copy.

Synced with `rsync -a --exclude=.git/`. Zero residual drift.

Verified: `go build ./...` clean, **8/8 packages pass**, `go work sync` clean,
and the real consumer **`copyparq` builds and passes 7/7** — which mattered,
because the incoming change makes the copybook parser *reject* two malformed
forms it used to accept silently.

---

## 4. The Go engine — `~/Desktop/etl-engine-go`

A second engine, in its own repo, touching nothing that already exists. Four
commits. `go test ./...` is green.

### 4.1 What it does

It reads **the same `*.pipeline.json` documents** the PySpark engine runs —
unmodified — and executes them without a JVM. Verbs mirror the Python CLI:
`validate`, `plan`, `lineage`, `run`.

Verified against the live fixtures:

| join | expected | Go |
|---|---|---|
| inner | 3 | ✅ |
| left | 5 | ✅ |
| right | 5 | ✅ |
| full | 7 | ✅ |
| semi | 3 | ✅ |
| anti | 2 | ✅ |
| cross | 25 | ✅ |
| passthrough | 3 | ✅ |

Plus grouping, validated **differentially** — the same document through both
engines gives identical rollups, including `count(email)=1` for EU where one
customer's email is null while `count(cust_id)=2`.

Parquet output goes through `arrow-go` and **Spark reads it back correctly**,
with left-join padding arriving as real Parquet nulls rather than sentinels.
That is the handoff point to `pushparq`.

### 4.2 The numbers

Fixed cost before any row is read:

| | |
|---|---|
| `validate` (no Spark) | 0.12 s |
| PySpark session + first action | **3.88 s** |
| Go: whole run against live Postgres | **0.021 s** |

Same inner join, both engines, from process start. Identical row counts at every
size:

| left rows | Go total | Spark total | Go join | Spark join |
|---:|---:|---:|---:|---:|
| 10,000 | **6 ms** | 3,690 ms | 5 ms | 177 ms |
| 100,000 | **40 ms** | 3,182 ms | 29 ms | 194 ms |
| 1,000,000 | **365 ms** | 3,247 ms | 297 ms | 258 ms |
| 5,000,000 | **2,490 ms** | 3,341 ms | 2,170 ms | 417 ms |
| 10,000,000 | 9,257 ms | **5,384 ms** | 8,671 ms | 1,767 ms |

**Corrected on the morning of 11 Aug — the table above was measured with a
single-threaded Go join against Spark on `local[2]`, on a 12-core machine.** One
core against two, reported as a property of the two engines. Re-measured with a
partitioned parallel join and Spark on `local[12]`:

| left rows | Go (4 workers, GOGC=400) | Spark `local[12]` |
|---:|---:|---:|
| 1,000,000 | **221 ms** | 4,223 ms |
| 5,000,000 | **1,554 ms** | 4,177 ms |
| 10,000,000 | **~3,000 ms** | 4,920 ms |
| 12,000,000 | **4,435 ms** | ~4,600 ms |
| 20,000,000 | 12,547 ms | **4,989 ms** |

**Crossover is ~12–13 million rows**, not 6–7 — roughly double.

Threads were not the lever, and this is the more useful finding. Twelve workers
buy only **1.6×** and it degrades past four (1: 7,087 ms · 2: 5,986 · 4: 4,388 ·
8: 5,023 · 12: 6,052). The partitioning is clean and passes `-race`, so that is
not contention — it is memory. At 4 workers, `GOGC=400` alone takes the join
from 5,714 ms to 2,516: **GC was ~55% of it**, and the collector knob beat every
core on the machine.

The cause is `frame.Value` at **80 bytes** — a tagged union paying for an int64,
a float64, a string header and a 24-byte `time.Time` in every cell. A 9.5M-row
result allocates ~3 GB. That is why Go goes superlinear past ~10M while Spark
stays flat, and why at 20M Spark's join is 1,714 ms against Go's 11,556.

**The next move is a columnar frame, not more cores.** 8 bytes per int64 cell
instead of 80, nulls in a validity bitmap — roughly an order of magnitude less
allocation. Adding threads to the current layout is close to spent.

### 4.3 The finding that matters most

Two of the three stages **already exist in Go**: `pullparq` (database →
Parquet, 2,039 LOC), `copyparq` (mainframe → Parquet, 3,531 LOC) and `pushparq`
(commits landed Parquet into Iceberg/Delta with no JVM, including copy-on-write
upsert, 1,429 LOC). `pushparq`'s own README already says *"General SCD and merge
processing belongs in the transform layer"* — that layer is the gap, and it is
what this prototype started.

Also: of the PySpark engine's 60 modules, **only 11 import pyspark**. Everything
that decides what a pipeline *means* is already Spark-free. A second engine
needs a second executor, not a second contract.

### 4.4 Coverage against your real pipelines

All 25 pipeline documents in `live/work` were run through it:
**25 validate, 23 run, 2 refused.**

The refusals matter more than the runs. An earlier pass "ran" 20 — including
`customer_scd2` and `orders_cdc` — but only because the writer ignored the
`scd2`/`cdc` load modes and wrote a plain file. That is a table with the right
row count and the wrong contents, and it would pass a count-based comparison. The
engine now checks every document against its real capabilities *before reading a
row* and refuses with a typed error naming the JSON pointer.

The only two refused are `customer_scd2` and `orders_cdc` — both the same
underlying gap, row-level MERGE. Everything else these 25 documents exercise now
runs. Three features were built through the night to get there:

- **Iceberg sources**, via `iceberg-go`'s hadoop catalog, resolving the current
  snapshot rather than listing the directory (an overwritten Iceberg table keeps
  its superseded files for time travel, so a directory read returns every
  generation at once). The Go engine reads `chain.step1_customers` — a governed
  table the PySpark engine wrote into the shared lake — and joins it to MySQL.
- **`when` guards** (ADR 0006). Verified on `guarded_load` both ways: with
  `load_mode=full` both targets fire; with `load_mode=delta` the reconciliation
  target is skipped and absent from the output, so it leaves no lineage edge. An
  unresolvable guard errors rather than defaulting — defaulting true runs work
  the author asked to skip, defaulting false skips work they asked to run, and
  both are silent.
- **Quality gates** with a mandatory dead-letter. On `quality_gate`: 4 clean rows
  written, customer 4 rejected for its null email and landed carrying
  `_dq_failures=email_notNull`, under the same `_dq_*` column names the PySpark
  engine uses. Run twice, the dead-letter holds two rows while the target still
  holds four — rejected rows accumulate, the target does not.

Verified value-by-value against PySpark, not just by row count:
`transform_string`'s **14 transform outputs are character-for-character
identical**, including a one-argument `replace` (removal), `lpad`, `rpad`,
`regexp_replace`, `initcap` and a `concat` with a column reference. Full matrix
in `docs/COVERAGE.md`.

### 4.5 What is deliberately absent

SCD2, CDC, quality gates, governed-table commits, spill to disk, decimal types.
Nothing is half-implemented. `docs/FEASIBILITY.md` grades each one.

**My recommendation:** treat the Go engine as a *fast path selected per job*,
not a migration target, and keep the PySpark engine as the reference. Above ~6M
rows it is simply the better machine. Route on size and declared features, and
gate both engines with the same 119-assertion suite.

---

## 5. Open questions for you

1. **The 1.4 collision** (§2.3) — union, or bump one feature to 1.5?
2. **The unversioned source-only work** (§2.1) — should `cost.py`, `skew.py`,
   `backfill.py`, `targets/iceberg.py` and friends go back into the `etl-engine`
   git repo?
3. **The Kafka crash loop** (§1) — worth making `kafka_bus.poll` treat
   `_MAX_POLL_EXCEEDED` as recoverable?
4. **Go engine direction** — hand-rolled compute with a memory bound, or embed
   DuckDB for real SQL and spill-to-disk at the cost of CGO? I would do the
   former first; the measurements already justify it.

## 6. Where things are

| what | where |
|---|---|
| Snapshot taken before any change | `~/Desktop/xogtatech-source-only-backups/xogtatech-source-only-20260811T015510Z` |
| Merged etl-engine (live, what the stack runs) | `~/Desktop/xogtatech-source-only/etl-engine` |
| Synced gomainframe | `~/Desktop/xogtatech-source-only/gomainframe` |
| New Go engine | `~/Desktop/etl-engine-go` (4 commits, `main`) |
| Feasibility assessment | `~/Desktop/etl-engine-go/docs/FEASIBILITY.md` |
| Conformance procedure | `~/Desktop/etl-engine-go/docs/CONFORMANCE.md` |

Neither desktop source repo (`~/Desktop/etl-engine`, `~/Desktop/mainframe/gomainframe`)
was modified — the sync was one-way into the delivery copy.
