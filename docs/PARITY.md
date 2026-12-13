# Transform parity with the PySpark engine

The registry declares **410 functions** (harvested from Spark 4.2's catalog).
This is the plan for matching them, and the reason the answer is not a single
number.

**Where it stands: 282 of the 410 are implemented.** That is up from 35, then
140. The Go registry holds **312** scalar functions: the 282, plus 30 that
Spark 4.2's catalog does not list under those names (`mod`, `now`, `sha256`,
`shiftleft`, `uuid` and their kin). **254 of the 312 are conformance-tested**
against answers Spark 4.2.0 produced (`testdata/conformance/cases.json`, 2,092
cases); 235 of those 254 are among the 282. The other 58 have unit tests only.
(This line once said every implemented function was differentially verified.
They are not: 47 of the 282 have no conformance case.) Window functions are counted
separately: 16 are implemented (`transforms.WindowNames()`), in the window
engine rather than here, for the reason §1 gives. Aggregates are a separate
family again, 41 of them (`aggregate.Supported`), swept in §8. The README's
Status section has every count, says what each one measures, and is the one
place they are stated; known differences from Spark are in
`docs/SPARK-DIFFERENCES.md`.

Regenerate every number on this page with `python3 scripts/coverage_transforms.py`.
It asks the engine what it has registered rather than reading a list, which is
why this page was wrong for a while: the count came from a file dumped by hand
into a temp directory in August, so the report kept saying 140 while the
registry grew past 240, and regenerating reproduced the stale figure instead of
correcting it.

---

## 1. "410 functions" is four different problems

Counting them together produces a plan that is wrong for most of them. Sorted by
*what the Go engine would have to acquire*:

| tier | count | what it needs |
|---|---:|---|
| **done** | **282** | implemented (235 of them conformance-tested against Spark) |
| **A — mechanical** | 0 | a Go stdlib call + a conformance case; the last one, `sentences`, now follows Unicode UAX #29 (`docs/SPARK-DIFFERENCES.md` lists where that differs from Spark) |
| **B — datetime dialect** | 20 | Spark's format/zone/interval semantics pinned by test |
| **C — a codec, mostly** | 26 | see below — no longer the value model |
| **D — not scalar** | 61 | a window or sketch engine — the wrong layer entirely |
| **E — not portable** | 21 | cluster runtime, or a domain we do not model |

**Two of these tiers have moved since they were written.**

**C is no longer "needs complex types".** The frame has lists, structs and maps,
so the value model stopped being the blocker — the array, map and struct
functions that were waiting on it are in the 282. What is left under C is mostly
**format codecs**: `from_xml`, `to_protobuf`, `schema_of_csv`, the `xpath_*` family
and the whole `variant` family. Those need a codec or a type the engine has no
reason to carry yet, not a change to how a row is stored.

**D contains nine functions this engine has**, in the right place. `rank`,
`dense_rank`, `row_number`, `percent_rank`, `cume_dist`, `ntile`, `lag`, `lead`
and `nth_value` are implemented in the window engine, which is why they are not
in this registry: they answer a question about position among peers, and a
transform layer claiming them would be lying about what it is. The rest of D —
the sketch, bitmap and `session_window` families — is genuinely absent.

**What the ceiling actually is:**

- **302 of 410 (74%)** is reachable with what the engine has today: the 282
  done, plus B.
- **328 of 410 (80%)** with the codecs and the variant type in tier C.
- **82 (20%) will never belong here.** Tier D's sketch and bitmap families are
  aggregate state, not values per row. Tier E is `current_path`,
  `python_worker_logs`, `collation`, the geospatial `st_*` set and the ML
  `vector_*` set.

So the honest target is still **not "all 410"**. It is 302 with the engine as it
stands, and the question worth deciding is whether tier C's codecs are worth
carrying at all — a narrower question than the one this section used to ask.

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

**Current: 1339 cases; 1164 agree outright and 175 differ only in a type name
(integer width), pinned in `testdata/conformance/known-divergences.json`.**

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

1. **Tier A is finished.** `binary`, `to_binary` and `try_to_binary` were the
   last three.
2. **Tier B, datetime (20).** Slower per function — Spark's format strings,
   `try_*` variants and interval types each need cases — but no new machinery.
3. **Decide on tier C (26).** This was "the real fork" when it meant adding
   nested types to the value model. That fork was taken: lists, structs and maps
   landed child-column style, and the functions waiting on them are done. What
   remains is narrower and easier to decline — XML, CSV and Protobuf codecs, the
   `xpath_*` family, and Spark's `variant` type, which is a type this engine has
   no other reason to carry.
4. **Never do D and E (82).** Route any pipeline declaring one to the PySpark
   engine; the capability check in `internal/runner/capability.go` already
   refuses unknown functions with a typed error, so this is already safe. Note
   that nine of D's entries are implemented — the window functions, which live
   in the window engine and are refused here only as *transforms*.

## 5. What is not covered yet

The harness compares scalar results for literal inputs. It does not yet cover:

- **Column arguments** — only literals are exercised, though the engine supports
  `{"kind": "column"}` arguments.
- **Type coercion** — Spark's implicit casts between a declared column type and
  a function's expected input are not compared.
- **Decimal** — *no longer true as of 2026-09-08.* The frame holds a decimal
  exactly, as an unscaled int64 with the column's scale, and `internal/decimal`
  does the arithmetic. `sum` and `avg` are exact; `avg` divides to four more
  places, half-up, which is what Spark does. What is still not compared here is
  decimal behaviour *against Spark* — the harness feeds literals through scalar
  transforms, and arithmetic transforms on a decimal are refused rather than
  computed, so there is nothing yet to compare. *(Superseded: the arithmetic
  and rounding functions now compute exactly on decimals, up to 38 digits
  with Spark's result types since 2026-12-13, and 97 conformance cases are
  decimal(19..38). See `docs/design/decimal38.md` and
  `docs/SPARK-DIFFERENCES.md`.)*
- **The 41 aggregates** — covered by `internal/aggregate` and swept separately
  in §8, not by this harness.
- **Window functions** — 16 of them, not by this harness, because a window
  result depends on the frame around it and not on one row. They are checked
  against Spark separately, by `TestWindowMatchesSparkOracle` replaying
  `internal/transforms/testdata/window_spark_oracle.json` (§9).

## 6. Conformance sweep, 2026-08-24 (Spark 4.2.0, local)

The registry held 197 scalar functions on the day of this sweep; it holds 284
now, and the figures below are the record of that run rather than a current
count. 274 deterministic cases were run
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

**6 of 6 cases agree** after one real correction: skewness and kurtosis use
Spark's BIASED central moments with no sample-size adjustment — the adjusted
Fisher–Pearson forms this engine originally shipped answer a different number
for every input. On the classic spread 2,4,4,4,5,5,7,9 Spark's skewness is
0.65625 (not the adjusted 0.81849) and its kurtosis is −0.21875 (not +0.94063).

Everything else agreed on the first run: sum/avg/min/max/count, both variance
forms, both stddev forms, median, mode, first/last, bit_and/or/xor,
bool_and/bool_or/every/any, and approx_count_distinct (exact here; Spark's is
an estimate that agrees exactly at these sizes).

### The collectors, 2026-09-01

`collect_list` agrees with Spark exactly on every property that is specified:
nulls dropped, duplicates kept, input order preserved, and — the edge a row
count never catches — a group whose every value was null collects `[]` rather
than NULL, so a downstream `size()` reads 0 instead of propagating a null.

`collect_set` agrees on membership and diverges on order, deliberately. Spark
collects into an `OpenHashSet` and returns bucket order, which is neither
sorted nor insertion order and is not stable to reproduce:

| input | Spark returns |
|---|---|
| `2,1,2,1` | `[1,2]` |
| `500,3,71,12` | `[3,500,71,12]` |
| `pear,apple,fig` | `[pear,apple,fig]` |

Matching that would mean reimplementing Spark's hash-set internals to copy an
accident that moves with partitioning and version. This engine returns
first-seen order, which is stable across reruns; the harness compares the
column as the set both engines actually promise.

### percentile_approx, 2026-09-02

A port of Spark's `QuantileSummaries` rather than an exact quantile, because
Greenwald-Khanna admits several correct realisations that answer *different*
values for the same input at the same error bound. The bound is on rank, not
value: with accuracy `a` the answer's true rank is within `count/a` of the
requested rank, which says nothing about how near the value is.

The conventions, measured rather than assumed:

| | Spark 4.2 |
|---|---|
| rank | `ceil(percentage × count)`, counting from one — on 1..10, p=0.25 is 3 and p=0.75 is 8 |
| return type | the input column's own; an `int` column answers an `int` |
| nulls | ignored; an all-null group answers NULL, where the collectors answer `[]` |
| default accuracy | 10000, which is exact for ordinary column sizes |

The default accuracy proves nothing on its own — the sketch only loses values
once its retained set is compressed, so at 600 rows it answers exactly whatever
the port does. The conformance case therefore runs accuracies of 100, 10 and 5
against 600 rows, where compression is aggressive: there Go and Spark agree
value for value across p=0.25, p=0.5, p=0.9 and both tails. A port that merged
differently would answer a visibly different value, not a marginally different
one, so this is evidence of a faithful port and not merely of a valid sketch.


### DISTINCT, the second wave, and the ANSI rules, 2026-11-03

41 aggregates now (`aggregate.Supported`). The sweep grew to 61 cases against
live Spark 4.2.0 (ANSI on): **48 agree, 0 differ**, and 13 more are queries
Spark accepts that this engine refuses on purpose, each with a typed error.
(2026-12-13: 66 cases, **53 agree, 0 differ**, the five new ones decimal sums,
averages, minima and maxima over decimal(38,10), decimal(18,2) totals past an
int64, and the overflow of sum past decimal(38,0).)

**New names**: `any_value` (optional `ignoreNulls`), `max_by`, `min_by`,
`count_if`, `array_agg` (= `collect_list`), `listagg` and `string_agg`,
`approx_percentile` (= `percentile_approx`), `try_sum`, `try_avg`, `corr`,
`covar_pop`, `covar_samp`. An alias keeps the name the author wrote in the
default output column.

**DISTINCT** (`distinct: true` on the aggregate, contract 1.7) works for count,
sum, avg, try_sum, try_avg, the variance/stddev/skewness/kurtosis family,
median, bit and boolean aggregates, count_if, the collectors, listagg and
percentile_approx. Nulls are ignored (`count(DISTINCT)` of an all-null group is
0; `collect_list(DISTINCT)` of one is `[]`). `count(DISTINCT a, b)` is the
multi-column form: further columns ride in `args` as `{"kind":"column"}`, and a
row with a null in any of them is not counted. Distinct collectors return
first-seen order; Spark's is unspecified, so the sweep compares them as sets.

**Spark accepts, this engine refuses (`DISTINCT_UNSUPPORTED`)**: DISTINCT on
`min`, `max` (no effect), and on `first`, `last`, `any_value`, `max_by`,
`min_by`, whose answer depends on which of several equal inputs the shuffle
delivers first. Spark itself rejects `mode(DISTINCT ...)`. `WITHIN GROUP
(ORDER BY ...)` is declarable (`withinGroup`) so that it is refused with
`WITHIN_GROUP_UNSUPPORTED` rather than ignored: this engine cannot order a
group's input yet. Also refused, though Spark accepts them: `max_by`'s
three-argument array form, a literal `max_by` ordering, a non-string `listagg`
delimiter, and `sum`/`avg` over numeric text (the engine takes numeric columns
only).

**Measured conventions**

| | Spark 4.2 |
|---|---|
| `max_by` / `min_by` tie | the **later** row wins (not the first); a null ordering value is ignored; a null value with the winning ordering is returned |
| `first(x)` / `last(x)` / `any_value(x)` | respect nulls unless `ignoreNulls` is true. This engine used to skip nulls always; it no longer does |
| `listagg(s[, delim])` | nulls skipped, input order, no values gives NULL, one empty string gives `''`; the delimiter must be a literal; a null delimiter joins with nothing |
| `count_if` | boolean only; zero for an empty group |
| `sum(bigint)` past int64 | **ARITHMETIC_OVERFLOW**, including when the total overflows midway and would come back; `try_sum` gives NULL. This engine used to continue in floating point. `avg` of bigint is a double and never overflows |
| `sum` result type | bigint. An integer column's total is now an integer (it was a float that lost bits past 2^53) |
| `skewness`, `kurtosis` | answer from the second value on (kurtosis of `{4,5}` is -2); NULL only for an empty or constant group. This engine returned NULL below three and four values |
| `corr` | NULL for one pair; **DIVIDE_BY_ZERO** for a column with no spread in ANSI mode; `covar_pop` of one pair is 0, `covar_samp` NULL |

`corr` and the covariances use Spark's streaming co-moment update and match it
to the last digit (a 1e9-scale group is in the sweep and in a unit test with
Spark's `repr` values). Spark's planner evaluates the same products with a
different association when DISTINCT and plain aggregates share one query, which
lands elsewhere in the ninth digit; the sweep keeps DISTINCT corr to
well-conditioned groups for that reason.

**Error classes** differ from Spark's in six rejections, all benign: the
`any_value`/`first` second-argument errors carry no class in Spark (this
engine: `INVALID_ARGUMENT`); an unknown ordering column is `COLUMN_NOT_FOUND`
here and `UNRESOLVED_COLUMN` there; `corr` and `sum` over text are
`DATATYPE_MISMATCH` here and `CAST_INVALID_INPUT` there (Spark accepts numeric
text). Arity errors now use `WRONG_NUM_ARGS` and out-of-range arguments
`DATATYPE_MISMATCH`, as Spark does (they were `UNEXPECTED_ARGUMENTS`,
`TOO_MANY_ARGUMENTS`, `MISSING_ARGUMENT`, `INVALID_ARGUMENT`).

**Paths**: the vectorised path takes `count_if` (boolean column), `try_sum`
and `try_avg` beside the existing count/sum/avg/min/max; everything else added
here, and any spec carrying DISTINCT, arguments or WITHIN GROUP, runs on the row
path, and `vectorSpec` refuses those specs so a flag is never ignored.


## 9. Window value functions, 2026-09-02

`first_value` and `last_value` join `nth_value`, and all three take Spark's
optional `ignoreNulls`. They are one operation with three entry points — first
from the front, first from the back, k-th from the front — and share a single
walk so they cannot drift apart.

### The frame

Spark's default window frame depends on whether the window is ordered. Ordered,
it is `range between unbounded preceding and current row`; unordered, the whole
partition. Measured on `v = [a, NULL, c, d]` ordered by `o`:

| | Spark, default frame | this engine |
|---|---|---|
| `first_value(v)` | `a a a a` | `a a a a` |
| `last_value(v)` | `a NULL c d` | `a NULL c d` |
| `nth_value(v,2)` | `NULL NULL NULL NULL` | `NULL NULL NULL NULL` |

**Updated 2026-11-03: the engine now answers over Spark's default frame.** It
answered over the whole partition before (`last_value` was `d d d d`), the one
place the engine answered differently from Spark; that rule was a choice made
because the contract cannot declare a frame, and the subset rule (never answer
differently from Spark) outranks the "useful reading". `last_value` is the last
*peer's* value, so tied rows share an answer; `nth_value(k)` is null until the
frame reaches position k. A user who wants the whole partition's last value
orders descending and takes `first_value`. Verified over twelve seeded datasets
by `scripts/spark_window_eval.py` and `TestWindowMatchesSparkOracle`.

`sum`, `avg`, `count`, `min` and `max` are window-capable on the same terms:
with an `orderBy` they are running values over that frame (every peer of the
current row is in it, so ties share one value), without one they are the
partition's value. `sum` of an integer is an integer (wrapping on overflow),
of a double a double; `avg` is a double; sums over strings and decimals are
refused (Spark casts a string to double and widens a decimal's precision).
Spark rejects `nth_value` without an `ORDER BY`; this engine requires one for
every window function except these five, which is stricter, not different.

**Null ordering** follows Spark's default: nulls are smaller than any value,
so they come first under ASC and last under DESC (changed 2026-11-03; the engine
had sorted them as larger, last under ASC, which differed from Spark). The
contract's `WindowOrder` has no NULLS FIRST/LAST option, so only the default is
available. `scripts/spark_window_eval.py` writes no NULLS clause, so the default
itself is what the oracle verifies. DuckDB defaults to NULLS LAST for both
directions, so the DuckDB benchmark queries state `ASC NULLS FIRST` / `DESC NULLS
LAST` explicitly.

### ignoreNulls

It does not mean "return null-safely". It means the nulls are not counted at
all, so the walk skips past them rather than landing on one. On
`v = [NULL, b, c, NULL]`, read at the partition's last row (where the frame has reached everything):

| | plain | `ignoreNulls` |
|---|---|---|
| `first_value(v)` | `NULL` | `b` |
| `last_value(v)` | `NULL` | `c` |
| `nth_value(v,2)` | `b` | `c` |

A partition holding nothing but nulls answers NULL under either.

`nth_value` previously read only its position argument and silently ignored a
third, so a document declaring `ignoreNulls` on it got the answer for a document
that had not. It now honours it.


## 10. cast and try_cast, 2026-09-02

> **Superseded on 2026-11-03 (`a956589`).** `cast` now follows Spark's ANSI
> mode: it raises `CAST_INVALID_INPUT` and `CAST_OVERFLOW`, and only
> `try_cast` answers NULL (`internal/transforms/spark_cast.go`). The table
> below records the behaviour before that change. Current differences are in
> `docs/SPARK-DIFFERENCES.md`.

Spark 4.2 runs ANSI mode on by default, which splits the two:

| | Spark 4.2, ANSI on | this engine |
|---|---|---|
| `cast('abc' as int)` | raises `CAST_INVALID_INPUT` | NULL |
| `try_cast('abc' as int)` | NULL | NULL |
| `try_cast('42' as boolean)` | NULL | NULL |

This engine's `cast` has no raising mode — every conversion answers null on
input it cannot read — so `try_cast` is an alias of it rather than a second
implementation, the same arrangement `try_to_date` and `try_mod` already had.
A document written either way runs the same here.

**The divergence is on `cast`, not `try_cast`.** A document that relies on a
malformed cast failing the run will not get that here; it gets nulls, and a
quality gate is the way to make that loud. This is pre-existing behaviour,
documented now rather than changed, because making `cast` raise would change
what already-running pipelines do.

### Two things fixed on the way

The type table was a group check — "is this name registered in the conversion
group?" — and a group is how the registry is organised for the catalog, not a
statement about what is a type. `to_date` lives in the datetime group, so
`cast(x, 'date')` was refused as an unknown type while every numeric spelling
worked. It is an explicit table now, and reaches date and timestamp along with
Spark's alternate spellings: `integer`, `long`, `bool`.

A cast's result type is its argument, not its name. `cast` is registered as a
string function, and the schema is derived from a transform's registered kind,
so `cast(x, 'bigint')` produced an integer value in a column the schema called
a string. `KindFor` now resolves cast and try_cast through the target table.


## 11. to_json, 2026-09-02

Renders a container as JSON text. Measured against Spark 4.2 with the session
zone pinned to UTC, which is what this engine pins too.

**The null rule is not uniform, and it is the part most easily got wrong:**

| | Spark 4.2 | why it differs |
|---|---|---|
| `named_struct('a',null,'b',2)` | `{"b":2}` | a struct omits its null fields entirely |
| `array(1,null,3)` | `[1,null,3]` | an array keeps its nulls positionally |
| `map('k',null,'j',1)` | `{"k":null,"j":1}` | a map keeps its null values |

A struct whose every field is null renders `{}`, not `null`. A null container
renders as SQL NULL, not as the text `null`.

Scalar rendering:

| value | renders |
|---|---|
| `1.0` (double) | `1.0` — a decimal point is always present |
| `2.5` | `2.5` |
| date | `"2026-09-02"` |
| timestamp | `"2026-09-02T10:11:12.000Z"` — always three decimals |
| `he said "hi"` | `"he said \"hi\""` |

HTML escaping is off: Go's `encoding/json` turns `<`, `>` and `&` into
`\u003c` and friends by default, which is right for embedding in a page and
wrong for matching another engine.

Spark refuses a scalar at analysis time — "Input schema INT must be a struct,
an array, a map or a variant". This engine refuses it at the row, which is
where it learns the value's kind. Either way it is a typed refusal.

### json_tuple is a struct, not columns

`json_tuple('{"a":1,"b":"x"}','a','b')` produces **two columns** in Spark —
`struct<c0:string,c1:string>` in a scalar subquery — from a single call, and it
is a generator, so Spark will not run it inside an expression at all. A
transform in this contract owns exactly one column, so the engine registers it
as the nearest shape: one struct value with fields `c0`, `c1`, ... all strings,
null for a missing key, a JSON null, a malformed document or a null document.
A nested value is its compact JSON text; the last duplicate key wins. The
conformance cases compare it with Spark's own row, read through a scalar
subquery. `get_json_object` per column remains the way to get plain columns.
`TestTwoGetJsonObjectsDoWhatJsonTupleWouldHave` checks both.

Multi-column output is still the constraint that keeps `explode` out, and it is
the one architectural gap left in the transform layer.


## 12. Higher-order array functions, 2026-09-02

Phase B of the extensibility plan in `docs/ROADMAP.md`: forms taking a
*function name* where Spark takes a lambda.

| Spark | this engine |
|---|---|
| `transform(items, x -> upper(x))` | `array_transform(items, 'upper')` |
| `filter(xs, x -> x is not null)` | `array_filter(xs, 'isnotnull')` |
| `aggregate(xs, 0, (acc,x) -> acc+x)` | `array_aggregate(xs, 'try_add', 0)` |

`array_aggregate` calls its function as `fn(accumulator, element)` — the
accumulator owns the call and the element is its first argument, matching
Spark's `(acc, x)` merge lambda.

### The null rules are not uniform across the three

This is the part worth measuring rather than assuming. Spark 4.2:

| | result |
|---|---|
| `transform(array('a',null), x -> upper(x))` | `['A', null]` — the element is passed in, and upper's own null rule answers |
| `filter(array(1,null,3), x -> x > 1)` | `[3]` — only true keeps; a null predicate **drops** the element |
| `aggregate(array(1,null,3), 0, (acc,x) -> acc+x)` | `NULL` — one null element **poisons** the fold |
| any of the three over a NULL array | `NULL` |
| any of the three over an empty array | `[]`, `[]`, and the start value |

So a null element is transformed, dropped, and fatal, depending on which form
reads it. All three are pinned by test.

### Two typed refusals

A predicate that does not answer a boolean is refused rather than treated as
false, so `array_filter(xs, 'upper')` is an error and not a silently empty
array. And a window function named as the callee is refused: `row_number`
answers about a position in a partition, not about one element.

### Why not lambdas

The contract is shared with the PySpark engine, which cannot honour a lambda
this engine invented; cross-engine portability is the project's promise, and a
named function costs no new grammar while covering what lambdas are used for
here. Phase A (named expression UDFs, parsed by GoSQLX) and phase C (external
code) are still ahead. A Spark-routed document carrying a real lambda stays a
typed refusal naming the feature.


## 13. Null-key constraint inference, 2026-09-02

Catalyst's `InferFiltersFromConstraints`, narrowed to the one constraint this
contract can always prove: **an equi-join key that is null matches nothing.**
On the sides whose unmatched rows cannot reach the output, those rows need
never be read at all, so the constraint becomes a `WHERE` clause on the source
rather than a filter applied after the transfer.

Reading `EXPLAIN` on a naive join makes the rule visible — Catalyst pushes each
filter to the side owning its columns, prunes columns before the join, and
infers `isnotnull` on both the filtered columns and the join key. The first two
this planner already did; the third is what this adds.

### The prunable side is not the pushable side

This is the trap, and it is silent if got wrong — a dropped row changes no
error, only the count. Measured against Spark 4.2, whether a null-keyed row
survives to the output:

| join | left null key kept | right null key kept | prunable | `pushSides` says |
|---|---|---|---|---|
| inner | no | no | both | both |
| **left** | **YES** | no | **right only** | left ← opposite |
| right | no | **YES** | left only | right ← opposite |
| full | **YES** | **YES** | neither | neither |
| semi | no | no | both | left ← too narrow |
| **anti** | **YES** | no | **right only** | left ← opposite |

A left join keeps its null-keyed left rows, padded, so pruning them at the scan
would lose output. Anti is inverted the same way — a left row that matches
nothing is exactly what an anti join returns. Reusing `pushSides` here would
have dropped rows on three of the six join types, which is why
`nullKeyPrunable` is its own table with the measurement written above it.

Unlike the filter routing, this needs no declared filter and applies to a
grouping node too: the join happens before the grouping either way.

### What it cost the existing tests

Three assertions counted or indexed the pushed clauses and had to be retargeted
at the clause they actually meant. One of them —
`TestJoinKeyInferencePrunesBothScans` — asserted only that something was pushed
to both sides, which this rule would have satisfied vacuously without the twin
inference it is named for ever running. It now names the twin.


## 14. Filter simplification, 2026-09-02

Catalyst's `BooleanSimplification` and `SimplifyBinaryComparison`, over the
compiled filter tree.

**NOT is pushed to the leaves.** This is the one that pays: a NOT wrapped
around a subtree often cannot be rendered into a source's `WHERE` at all, so a
negated filter was evaluated after the transfer. Driven inward it becomes an
ordinary comparison and pushes.

**Unsatisfiable conjunctions are reported** — two different equalities on a
column, an equality against its own negation, a null test against its opposite,
and numeric ranges that cannot meet.

### Why the rewrites are safe under three-valued logic

Two separate arguments, both verified against Spark 4.2 on `a = [1, 7, NULL]`:

| | rows kept | | rows kept | same |
|---|---|---|---|---|
| `NOT (a > 5)` | `[1]` | `a <= 5` | `[1]` | yes |
| `NOT (a = 1)` | `[7]` | `a != 1` | `[7]` | yes |
| `NOT (a = 1 AND a = 7)` | `[1,7]` | `a != 1 OR a != 7` | `[1,7]` | yes |
| `NOT (a IS NULL)` | `[1,7]` | `a IS NOT NULL` | `[1,7]` | yes |

De Morgan and operator negation hold because a null operand answers UNKNOWN on
both sides.

The second argument is the one that looks wrong until stated: **a filter keeps
a row only when the predicate answers TRUE, so FALSE and UNKNOWN are
indistinguishable to it.** That is what licenses calling `a = 1 AND a = 2`
AlwaysFalse even though it is strictly UNKNOWN when `a` is null. Verified —
every unsatisfiable form keeps nothing, and `a >= 7 AND a <= 7`, which meets at
one inclusive point, correctly keeps a row:

    a = 1 AND a = 2               -> []
    a > 5 AND a < 3               -> []
    a IS NULL AND a IS NOT NULL   -> []
    a > 5 AND a < 5               -> []
    a >= 7 AND a <= 7             -> [7]      the rule must not fire here
    a > 5 AND a > 3               -> [7]

### Where contradiction detection actually applies

Not to the ordinary pushdown path. Conjuncts split at the top-level ANDs
*before* simplification, so `order_id = 1 AND order_id = 2` pushes both halves
independently and the source's own `WHERE` returns nothing without transferring
a row — the better outcome. The detection is for what splitting cannot reach: a
contradiction inside one branch of an OR, and a whole-filter verdict for a
skip-the-read path that does not exist yet.


## 15. Limit pushdown, 2026-09-02

`limit` is declared on a block and pushed into the source read. It lives in the
contract rather than a flag because this engine is contract-driven: a run is
what the document says, and a cap that only a command line could express would
not survive being handed to the other engine.

### Dialect

Six of the seven dialects take a trailing `LIMIT n`. SQL Server has no `LIMIT`
and takes `TOP (n)` after the SELECT instead; its `OFFSET … FETCH` form is not
used because it wants an `ORDER BY`, which a block read has no reason to carry.

    postgres, mysql, clickhouse,     SELECT id FROM orders WHERE … LIMIT 5
    trino, snowflake, databricks
    sqlserver                        SELECT TOP (5) id FROM orders WHERE …

### Two things it must not do

**A limited read is never partitioned.** Each reader carries the whole query,
so N readers each capped at the limit would return N times it. When a limit is
declared the read drops to one reader — and a read of a few rows has nothing to
gain from parallelism anyway.

**`mode: "sql"` is never rewritten.** The document's own query is returned
untouched: appending a clause to arbitrary SQL is wrong for a UNION, for a
query that already limits, and for anything ending in a comment.

### The cap is enforced twice, on purpose

Pushing it is an optimisation; honouring it is a correctness property. So the
batch stream is truncated as well, which is what makes the cap hold for a
source whose dialect cannot express it, for `mode: "sql"`, and for Iceberg.
Where the limit was pushed the truncation finds nothing to do, because the rows
never arrived.

### Not version-gated

Same reasoning as aggregate arguments in §8: `supportedVersions` mirrors the
PySpark engine's range and stops at 1.4, so minting a version here for a field
that engine does not have is the fork its comment warns about. The field is
additive and older documents do not carry it. **Which contract version
introduces `limit` is a decision for both engines together, and it is still
open.**


## 16. The contract version ladder, 2026-09-02

    1.0  base
    1.1  quality
    1.2  when
    1.3  a passthrough join
    1.4  groupBy / aggregates on a join
    1.5  Iceberg or Delta table sources
    1.6  an scd2 load declaring how deletes arrive
    1.7  aggregate arguments, and a block limit

**This engine now reads all of them.** It previously accepted only 1.0 through
1.4, which was a latent bug rather than a conservative choice: Iceberg sources
need 1.5, and this engine has read Iceberg since before it accepted that
version — so every correctly-versioned Iceberg pipeline was refused at the door
with UNSUPPORTED_VERSION. No fixture caught it because there is no Iceberg
pipeline in testdata.

Refusing a whole version was the wrong instrument anyway. `capability.go`
already refuses by feature — "this engine may be incomplete, never quietly
wrong" — so an scd2 load in a 1.6 document stops the run naming scd2, which is
a better error than refusing the version and saying nothing about why. Reading
the version and refusing the feature is the model; the version map was simply
lagging behind it.

### Why the new features are gated

A version gate exists for one reason: an engine that predates a field does not
refuse it, it ignores it. A `limit` ignored reads the whole table. A
percentile's `args` ignored answers a different percentile. Both look like
results. So `limit` and aggregate `args` require 1.7, and a document carrying
either at an older version is an UNDECLARED_FEATURE refusal naming the version
it needs.

This closes the two items left open in §8 and §15, where the fields were added
without a version because assigning one was a joint decision with the PySpark
engine.

### One thing to know about the comparison

Versions are compared as strings, which is the existing idiom (`d.Version <
"1.4"`). That is correct while the ladder stays single-digit and the schema
constrains it to `^1\.[0-7]$`. At 1.10 it would break, because `"1.10" <
"1.4"` lexically — worth changing before that rung.


## 17. The PySpark engine is in this repository, 2026-11-04

Everything above that says "the PySpark engine" and a version range, a missing
field or a sibling's schema describes the engine as it stood when this was
written, from outside. It now sits in `pyspark/` of this repository (a subtree
of the former `etl-engine` repository, commit `0203da0`) and reads this
repository's `schemas/pipeline.schema.json`, so the sentences about a decision
"for both engines together" are decisions for one schema.

- It reads versions 1.0 to 1.11, comparing them as numbers. The `^1\.[0-7]$`
  caveat above was the same bug in the other direction.
- What it does with 1.6 to 1.10 is the table in `pyspark/README.md`: generators,
  `limit`, `filters`, windows, aggregate arguments and DISTINCT natively;
  a `cdc` source, `maintenance`, `withinGroup` and scd2 deletes by absence
  refused by name (deletes by event are implemented since the Iceberg differential below), with this engine's codes.
- A block's `preserveOrder` (1.11) is accepted and changes nothing there: Spark
  hands a window's rows on in its own partition order in either setting. In this
  engine it decides the order a window block's rows leave in (off, the default:
  grouped by window partition where that is the cheaper way to answer the block,
  as read otherwise; on: as read). The rows and the window answers are
  the same either way. What can differ is a floating-point aggregate taken
  downstream of the block (a sum, average or deviation of doubles): it adds the
  same values in a different order, so its last digit can differ between the two
  settings, and with `preserveOrder` off between machines of different core
  counts, since the partitions' order follows the worker count. Spark has the
  same property. Exact types (integers, decimals) are not affected.
- `scripts/engine_diff.py` is the proof that the two agree: 20 documents (16
  generated shapes and the 4 `examples/`; 19 until `window_filtered` was added
  on 2026-11-13), run through both and compared row for row, plus 6
  multi-batch merge scenarios. The divergences it found are written up in
  the findings section of `scripts/engine_diff_known.json`'s entries and below.

### What the differential run found

In the PySpark engine, all fixed in this change:

1. A dead-letter row dropped the rules it broke (`_dq_failures`), against ADR
   0005 and against this engine's table.
2. A join with `using` returned the keys first (Spark's USING order) where the
   contract, the engine's own static column model and this engine return the left
   input's columns in place, then the right's non-key columns. A positional
   write would have scrambled columns.
3. `date_trunc(fmt, ts)`, `date_part` and `locate` received the owning column
   as their first argument.
4. `cast`, `try_cast`, `timestampadd`, `timestampdiff` and `sha256` (SQL syntax
   or aliases the contract lists as functions) were not callable, and the
   registry omitted `array_sort`, `div`, `mod`, `like`, `ilike` and the shifts.

In this engine, found by the differential and since fixed (2026-11-04; the
entries are gone from `scripts/engine_diff_known.json` and all 19 documents
match):

- **G1. A JSON integer literal reaches the transforms as a `float64`.** Documents
  are decoded from JSON, where `2` and `2.0` are one type, so a function or
  window default typed integer sees a double. `try_element_at(tags, 2)` and
  `date_add(ts, 10)` fail with DATATYPE_MISMATCH, and `lead(x, 1, -1)` answers
  `0` where the default applies, whatever the default is (`-1` and `7` both gave
  `0`): a silent wrong answer.
  The same documents run in-process with Go integers, as the benchmarks run them,
  and match Spark exactly, which is why the benchmark suite never saw it.
- **G2. `artio-etl validate` rejects `examples/customer_dim_load.pipeline.json`.**
  `Source.Layout` is a string (the changetable cdc driver's `layout`, added with
  the cdc work), and a file source's `layout` is an object (`{"kind": "copybook",
  "ref": ...}`) in the shared schema, so every document with an EBCDIC source
  fails to parse: `cannot unmarshal object into Go struct field
  Source.pipeline.blocks.source.layout of type string`. It also stops
  `artio-etl lineage --dir examples`, which regenerates the UI's golden; the two
  entries this change added to `ui/src/state/lineage.examples.golden.json` were
  taken from a run over just the two new examples. The differential run reads the
  example through an Iceberg stand-in for that source, so it is not affected.

Fixed. G1: `contract.Arg` now decodes its literal with `json.Decoder.UseNumber`
(`internal/contract/literal.go`): a number written without a fraction or exponent
is an `int64` and any other is a `float64`, as Spark types a SQL literal, also
inside arrays and objects; an integer beyond int64 becomes a double. Every
document reaches the engine through `contract.Parse`, so `run`, `validate`,
`plan`, `lineage`, `serve`, `replay` and `maintain` all get it. G2: `Source`
keeps the changetable string in `Layout` and gains `FileLayout` (`kind`, `ref`)
for the object, with custom `UnmarshalJSON`/`MarshalJSON` for the one key and
the schema's rules per format (`internal/contract/file_layout.go`); `validate`
on an example that needs the PySpark engine now answers the routing refusal, not
a decoding error. Regression tests: `TestLiteralTyping`,
`TestFileLayoutDecodesAndValidates` (contract),
`TestCLIBoundaryKeepsIntegerLiteralsIntegers` (runner),
`TestExamplesValidateAndLineageRuns` (cmd/artio-etl). The UI golden was
regenerated with `artio-etl lineage --dir examples` and came out byte-identical
to the hand-spliced one.

### The differential with a real Iceberg runtime, 2026-11-04

Until now the PySpark side of the differential ran without an Iceberg runtime:
an Iceberg source was read as its Parquet files and a target was captured to
Parquet, so merges were never compared. An Iceberg Spark 4.2 runtime built from
apache/iceberg main (commit `ea73769`, sha256 `e09136cc...3e5fbc`; the Spark 4.2
module merged on 2026-09-04 and no release carries it yet, `pyspark/setup/build-iceberg-spark42.sh`)
now removes that. With the jar (`ETL_ENGINE_ICEBERG_JAR`, or `pyspark/.jars/`)
the PySpark engine runs every document as written, through its own writers into
a hadoop catalog; without it the Parquet stand-ins remain the documented
fallback and the merge scenarios are skipped, saying so.

Smoke: a v2 table created, written, row-deleted (merge-on-read) and `MERGE`d on
Spark 4.2.0 gives the expected rows.

**The 19 documents, Iceberg sources read as Iceberg tables: 19 of 19 match**,
the same as with the stand-ins (Spark reads artio-etl's hadoop-catalog tables).

**Merge scenarios** (`internal/runner/diffmerge_test.go`; one `artio-etl run`
and one PySpark run per batch, separate warehouses; the whole table compared
after every batch, artio-etl's table read back by artio-etl, Spark's by Spark):

| scenario | batches | rows after last | versions | match | divergence |
|---|---:|---:|---:|---|---|
| scd2_historized (updates, untracked-only change, unchanged re-send, deletes, delete of an already-deleted key, re-insert, third life) | 6 | 82 | 82 over 49 keys | yes | none (after the fix below) |
| cdc_replace_hard (insert, update, delete, re-insert) | 5 | 31 | - | yes | `_cdc_seq` not compared (below) |
| cdc_replace_soft | 5 | 39 | - | yes | `_cdc_seq` not compared (below) |
| append_events (a batch repeating earlier events) | 4 | 115 | - | yes | none |
| overwrite_table | 5 | 14 | - | yes | none |
| overwrite_filter (`business_date`, a day replaced twice) | 5 | 34 | - | yes | none (quoting, below) |

Fixed in the PySpark engine, because artio-etl's model is the one compaction
relies on:

- **scd2 deletes by operation were refused** (ADR 0003 left them for a later
  decision). Implemented in both strategies: a delete event closes the key's open
  version at its own `effectiveFrom`, sets the deleted flag, opens nothing, and
  is not written; one for a key with no open version changes nothing. `absence`
  stays refused by name. (`targets/scd2.py`, `validation/semantic.py`.)
- **`deleteMode: soft` was parsed and ignored**, every delete being a hard
  delete. Implemented: the row stays, `is_deleted` is set and the other values
  are the table's; an insert brings a soft-deleted key back.

Differences left, written down and not fixed:

- **`_cdc_seq`.** artio-etl keeps the sequence column in a cdc table, the PySpark
  writer drops it (its tests assert that, and changing it would break tables
  that already exist). The column is ignored in the comparison.
- **`overwriteFilter` quoting.** *Fixed since:* artio-etl needed `d = '${d}'`
  and rejected the bare placeholder, which is the only form PySpark takes. It
  now accepts both, rendering a bare placeholder by its declared type, and the
  harness runs the bare form on both engines unchanged.
- **cdc strictness.** PySpark fails an insert for an existing key and an update
  for a missing one; artio-etl upserts. The corpus feeds only valid streams.
- **`artio-etl run` refuses a cdc load** (`CDC_REQUIRES_SERVE`), so the cdc
  scenarios hand each batch to the cdc sink `serve` uses (`difflake -apply`),
  not to `run`.
- The PySpark scd2 and cdc writers need the target table to exist; the harness
  creates it with governed DDL before batch 1.
