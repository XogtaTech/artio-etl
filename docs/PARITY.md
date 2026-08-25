# Transform parity with the PySpark engine

The registry declares **410 functions** (harvested from Spark 4.2's catalog) plus
7 aggregates. This is the plan for matching them, and the reason the answer is
not a single number.

**Where it stands: 140 of 410 implemented, all differentially verified against
Spark.** Up from 35.

---

## 1. "410 functions" is four different problems

Counting them together produces a plan that is wrong for most of them. Sorted by
*what the Go engine would have to acquire*:

| tier | count | what it needs |
|---|---:|---|
| **done** | **140** | implemented and verified |
| **A — mechanical** | 42 | a Go stdlib call + a conformance case |
| **B — datetime dialect** | 65 | Spark's format/zone/interval semantics pinned by test |
| **C — needs complex types** | 78 | arrays, maps, structs, variants in the frame first |
| **D — not scalar** | 61 | a window/aggregate engine — the wrong layer entirely |
| **E — not portable** | 24 | cluster runtime, or a domain we do not model |

Regenerate with `python3 scripts/coverage_transforms.py`.

**What the ceiling actually is:**

- **247 of 410 (60%)** is reachable with the value model the engine has today —
  the 140 done, plus A and B.
- **325 of 410 (79%)** if arrays, maps and structs are added to the frame.
- **85 (21%) will never belong here.** Tier D is `rank`, `lag`, `row_number`,
  `percent_rank` and the sketch families — they are window and aggregate
  functions, not transforms, and a transform layer that implemented them would
  be lying about what it is. Tier E is `input_file_name`, `spark_partition_id`,
  `current_path`, the geospatial `st_*` set and the ML `vector_*` set.

So the honest target is **not "all 410"**. It is 247 with the current frame, and
the question worth deciding is whether tier C's 78 justify adding nested types.

---

## 2. Why each function needs measuring, not reading

This is the finding that governs the whole plan. Spark's conventions are not
uniform, not documented in one place, and not guessable. All of these were run
against Spark 4.2:

| expression | Spark | the trap |
|---|---|---|
| `sqrt(-1)` | `NaN` | |
| `acos(2)` | `NaN` | |
| `ln(0)`, `ln(-1)` | **NULL** | *the same kind of domain error, a different answer* |
| `log(10, 0)` | NULL | |
| `cot(0)` | **Infinity** | a third answer again |
| `pmod(-7, 3)` | `2` | floored, not Go's `-1` |
| `pmod(7, 0)` | **raises** | ANSI mode; not null, not NaN |
| `bround(2.5)` / `bround(3.5)` | `2` / `4` | banker's rounding |
| `round(2.5)` | `3` | half away from zero — *the neighbouring function disagrees* |
| `factorial(-1)`, `factorial(21)` | NULL | overflow is null, not a wrap |
| `ascii('')` | `0` | not null |
| `left('abc', -1)` | `''` | not an error |
| `log(base, expr)` | — | the base comes **first** |
| `sha2(expr, bits)` | — | the bit length is **required** |

A function written from its description looks right and is wrong on the edge,
and a row count never catches it. So the port is driven by a harness.

---

## 3. The harness

```bash
go build -o conformance ./cmd/conformance
python3 scripts/gen_cases.py > cases.json
./conformance cases.json > go_out.json
python3 scripts/spark_eval.py cases.json ./conformance > spark_out.json
python3 scripts/compare.py go_out.json spark_out.json
```

One case list drives both engines. The Go binary renders the SQL for each case,
so there is exactly one place that decides what a case *means* and the two sides
cannot drift apart in what they are being asked. Both answers are normalised the
same way — NaN and Infinity get stable names, doubles are compared to 9
significant figures — so a formatting difference is not reported as a semantic
one.

Cases are chosen for the edges, not the happy path: a domain error, a negative
length, an empty string, a null. The happy path is where two implementations are
most likely to already agree.

**Current: 177 cases, 177 agree, 0 differ.**

### What it caught on the first run

Out of ~130 functions, four defects that review had not:

1. `equal_null(NULL, NULL)` answered `false` — a literal `NULL` argument was not
   recognised as null, only an absent column value was.
2. `log(100, 10)` answered `2` — Spark spells it `log(base, expr)`, so the
   answer is `0.5`. Symmetric, plausible, wrong.
3. `sha2('abc')` — Spark requires the bit length; a one-argument version would
   have accepted a document Spark rejects.
4. `log(0, 10)` answered `-0` — dividing by `-Inf` produces negative zero, which
   is neither NaN nor Inf and slipped past the guard.

It also corrected an earlier mistake: `sqrt(-1)` had been implemented as null on
the reasoning that "SQL returns null for a domain error". Spark returns NaN.

---

## 4. Suggested order

1. **Finish tier A (42 left).** Same pattern, same harness. Roughly a day.
2. **Tier B, datetime (65).** Slower per function — Spark's format strings,
   `try_*` variants and interval types each need cases — but no new machinery.
3. **Decide on tier C (78).** This is the real fork: adding arrays, maps and
   structs is a change to the value model. The columnar rewrite it was going to
   interact with has since landed (`FEASIBILITY.md` §2b), so the question is now
   concrete rather than hypothetical: a nested type needs a child-column layout
   in `internal/frame`, not another member on `frame.Value`.
4. **Never do D and E (85).** Route any pipeline declaring one to the PySpark
   engine; the capability check in `internal/runner/capability.go` already
   refuses unknown functions with a typed error, so this is already safe.

## 5. What is not covered yet

The harness compares scalar results for literal inputs. It does not yet cover:

- **Column arguments** — only literals are exercised, though the engine supports
  `{"kind": "column"}` arguments.
- **Type coercion** — Spark's implicit casts between a declared column type and
  a function's expected input are not compared.
- **Decimal** — the Go frame holds `numeric` as float64, so anything depending
  on exact decimal arithmetic will diverge and is out of scope until a decimal
  type exists.
- **The 7 aggregates** — covered by `internal/aggregate` and its own tests, not
  by this harness.

## 6. Conformance sweep, 2026-08-24 (Spark 4.2.0, local)

The registry now holds 197 scalar functions. 274 deterministic cases were run
through both engines (`scripts/gen_cases.py` → `cmd/conformance` →
`scripts/spark_eval.py` → `scripts/compare.py`, under `TZ=UTC`):

| outcome | cases | reading |
|---|---|---|
| agree | 256 | byte-equivalent after canonicalisation |
| differ (type system) | 2 | see below |
| differ (we answer, Spark nulls) | 2 | see below |
| Spark raises or lacks the function | 14 | we answer or refuse with a typed error |

**The two type-system differences are literal-typing artefacts, not logic:**

- `shiftrightunsigned(-8, 1)` — Spark's `-8` literal is INT, so it shifts
  32 bits; `shiftrightunsigned(CAST(-8 AS BIGINT), 1)` returns exactly our
  answer (this engine's ints are always 64-bit).
- `typeof(4.5)` — Spark types the literal `decimal(2,1)`; this engine has no
  decimal kind yet and says `double`.

**Two places where this engine answers and Spark 4.2 nulls:**

- `parse_url(..., 'PORT')` and `'QUERY:key'` — Spark returns NULL for valid
  URLs; the values here are real.
- Spark's `parse_url` also silently NULLs *lower-case* part names; documents
  carrying them work here and silently break there.

**Where Spark raises and this engine answers gracefully** (each deliberate):

- `mod(x, 0)` → null, matching the `try_mod` behaviour Spark itself suggests.
- `make_date` of an impossible date → null, matching non-ANSI sessions and
  `try_make_date`; ANSI-on Spark raises instead.
- unknown charset in `encode`/`decode` → typed error (matching Spark's raise).
- `convert_tz` and `sha256` are not resolvable as SQL routines in this Spark
  build; both work here.

The timestamp family (`timestamp_seconds/millis/micros`, the zone shifts,
`try_to_timestamp`) agrees to the second once both sides render in UTC —
earlier disagreements were the harness collecting in the JVM's local zone,
which is why the sweep must run under `TZ=UTC`.

## 7. JSON extraction sweep, 2026-08-24

`get_json_object` and `json_array_length` were swept against Spark 4.2 after
implementation. 15 of 16 cases agree byte for byte; the sixteenth is `$.*`
over an object, where Spark answers a silent null and this engine refuses
with INVALID_PATH — a deliberate guard, because a document authored against
the spread behaviour would quietly diverge if routed to Spark.

Three semantics the sweep corrected before they shipped:

- strings render **bare** (`Acme`, not `"Acme"`), unlike older Hive-derived
  documentation;
- an explicit JSON `null` answers SQL null, same as a missing path;
- `json_array_length` takes **no path parameter** in Spark 4.2, and answers
  SQL null — not -1 — for non-array payloads.

**from_json stays unregistered on purpose.** Even single-field schemas return
a Row in Spark, so any scalar answer this engine gave would differ by
representation regardless of correctness. The portable composition is
`get_json_object(payload, '$.field')` plus `cast`.

## 8. Aggregate sweep, 2026-08-24

The aggregate family ran through the same differential treatment: small
deterministic datasets (`scripts/gen_agg_cases.py`), Go evaluation through
`cmd/aggconform` via `aggregate.Apply`, Spark running equivalent GROUP BY
queries over identical VALUES views (`scripts/spark_agg_eval.py`).

**4 of 4 cases agree** after one real correction: skewness and kurtosis use
Spark's BIASED central moments with no sample-size adjustment — the adjusted
Fisher–Pearson forms this engine originally shipped answer a different number
for every input. On the classic spread 2,4,4,4,5,5,7,9 Spark's skewness is
0.65625 (not the adjusted 0.81849) and its kurtosis is −0.21875 (not +0.94063).

Everything else agreed on the first run: sum/avg/min/max/count, both variance
forms, both stddev forms, median, mode, first/last, bit_and/or/xor,
bool_and/bool_or/every/any, and approx_count_distinct (exact here; Spark's is
an estimate that agrees exactly at these sizes).
