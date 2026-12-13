# Conformance: keeping two engines honest

Two engines that read one contract are only safe while something proves they
agree. This is that procedure.

## The principle

The e2e suite's 119 assertions were derived by hand from fixture rows chosen to
break a plausible implementation — a null email, a negative balance, a unicode
name, an order pointing at a customer who does not exist, an order with no
customer at all, a replayed CDC sequence. They are a better oracle than any test
written against the Go engine's own behaviour, because they were written before
it existed and without it in mind.

So: the Go engine is never verified against itself. It is verified against the
answer key, and against the PySpark engine's output on the same document.

## What is compared, and the one tolerance

The comparison is exact everywhere it can be, and carries exactly one
tolerance. That is a change: it used to convert every number to a float and
print nine significant digits before comparing, on both sides.

    // Go
    case frame.KindInt:
        return fmt.Sprintf("%.9g", float64(v.I))

    # Python
    if isinstance(v, (int,)):
        return "%.9g" % float(v)
    ...
    f = float(v)          # a Decimal reached here
    return "%.9g" % f

Under that rule 9007199254740993 and 9007199254740992 were the same answer, and
because a Python `Decimal` is neither bytes nor an `int` it fell through to the
last branch — so every decimal Spark produced was converted to a double before
being compared with the Go engine's exact one. The harness could not have seen
a decimal diverge, which is the one property the engine exists to guarantee.

| Type | Compared | Tolerance |
|---|---|---|
| integers | exactly, every digit | none |
| decimals | exactly, at their own scale | none |
| float32, float64 | to 9 significant digits | the only one |
| booleans, strings, dates, timestamps, lists | exactly | none |
| result type | exactly, against Spark's `typeof()` | none |

Nine digits for approximate numbers, because they are approximate on both
sides, the two engines round the last places differently for reasons that are
not semantic, and a difference in the fifteenth digit of a double is not one
anybody can act on. Decimal *precision* is not compared: a `frame.Value`
carries the scale it holds and not the width the column was declared with, so
the comparison is on scale alone. That limit is stated in code as
`conform.DecimalPrecisionIsNotCompared` rather than left for someone to find.

Result types are compared because values alone hide a whole class of
divergence: `round()` on a decimal answers 123.5 in both engines, and in Spark
that is a decimal while here it is a double. The rendered values match, a
value-only diff is clean, and a money column has quietly become approximate.

The rule is written twice, once per engine — internal/conform.Canonical and
scripts/conform_canonical.py — and `TestTheTwoCanonicalisersAgree` runs the
same values through both, because two copies of a rule are two chances to get
it wrong. Both old copies were wrong in the *same* direction, which is why the
diff stayed clean while the information was being destroyed.

## The gate

Spark needs a JVM, a Python environment and half a minute of startup, and a
gate that heavy is a gate people find ways not to run — which is what happened:
this document described a procedure and `ci/check.sh` never ran any of it, so
"the two engines agree" was a claim with no mechanism behind it.

So Spark's answers are pinned. `testdata/conformance/spark.golden.json` is what
a real Spark 4.2.0 produced for `testdata/conformance/cases.json`, and
`TestGoMatchesPinnedSpark` runs the same cases through the Go engine and
compares. It needs nothing but Go, so it rides `go test ./...` and cannot be
skipped. `scripts/refresh_conformance.sh` regenerates the golden against a live
Spark, which is how the pinned answers stay true.

Divergences are pinned as well, in `testdata/conformance/known-divergences.json`,
and the test fails in both directions: an unlisted divergence fails, and a
listed divergence that has *stopped* diverging fails too. The second half is
what stops the list rotting into a place where problems go to be forgotten —
fixing something forces you to strike it off. No value difference may be listed,
only a type difference: a value difference means the engines computed different
answers, and pinning that would be using the list to hide the thing it exists
to surface. The one exception is the `uax29-segmentation` class, confined to
`sentences()`, which follows Unicode UAX #29 where Spark follows the JVM's
break rules: each such entry pins both answers (`goValue`, `sparkValue`), and
either one changing fails the gate (`docs/SPARK-DIFFERENCES.md` lists them).

### The four classes on the list

- **integer-width** (25) — Go has one integer width where Spark has four.
  `length()` answers bigint where Spark answers int. Same exact integer;
  accepted permanently.
- **exactness-lost** (13) — **a bug, tracked as task #78.** `abs`, `greatest`,
  `least`, `negative`, `positive`, `pmod` and `zeroifnull` answer a double for
  integer input, and `round`/`bround` answer a double for decimal input. This
  corrupts values and not merely types: `abs(-9007199254740993)` returns
  9007199254740992.
- **integer-for-decimal** (4) — `ceil`/`floor` answer an exact integer where
  Spark answers decimal(n,0). Both exact, same value.
- **binary-as-string** (2) — `unbase64`/`unhex`; Go has no binary kind.
- **uax29-segmentation** (12) — `sentences()` on text where UAX #29 and the
  JVM segment differently: line feeds, hyphens, `$` and `%`, CJK and Thai.


## Level 1 — unit, no databases

```bash
cd artio-etl    # the repository root
go test ./...
```

`internal/joins` encodes the guide's §3 answer key directly against the fixture
rows written out by hand. `internal/transforms` pins the null rules and the
cases the verification matrix checks — rounding a negative balance, unicode
length, a column argument to `datediff`.

## Level 2 — the live fixtures

Requires the e2e stack's containers (`src-postgres`, `src-mysql`) to be up.

```bash
export E2E=path/to/xogtatech-e2e            # a checkout of the e2e fixture stack
"$E2E/stack.sh" status                      # containers should be up
bash <<'SH'
ARTIO_ETL=./artio-etl
W="$E2E/live/work"
for t in inner:3 left:5 right:5 full:7 semi:3 anti:2 cross:25 passthrough:3; do
  name="join_${t%%:*}"; want="${t##*:}"
  got=$("$ARTIO_ETL" run --file "$W/$name.pipeline.json" \
        --connections-file "$W/connections.json" \
        --warehouse /tmp/gowarehouse \
      | python3 -c "import json,sys; print(json.load(sys.stdin)['nodeRowCounts']['df_j'])")
  [ "$got" = "$want" ] && echo "$name ok" || echo "$name FAIL: got $got want $want"
done
SH
```

Last run: all eight pass.

**Always point `--warehouse` at scratch space.** The e2e verification scripts
assert against the shared lake under `live/work/warehouse`; writing there from a
second engine would corrupt a suite that other people are running.

## Level 3 — differential, against the PySpark engine

The strongest check, and the one to add next: run the same document through both
engines and compare outputs rather than counts.

```
artio-etl run --file p.json --format jsonl --warehouse /tmp/go-out
<pyspark engine> run --file p.json ...   # then export the target to jsonl
```

Compare sorted rows. Counts agreeing while values differ is the failure mode
worth catching — a transform that returns `"NONE"` where the other returns null
passes a row count and corrupts a table.

Where the two are *expected* to differ, record it here rather than in a commit
message:

| difference | why it is acceptable |
|---|---|
| Float rendering | Go prints the shortest round-trip form; Spark may pad. Compare parsed numbers, not strings. |
| Decimal precision | The Go engine holds `decimal(p,s)` exactly up to Spark's 38 digits: an unscaled int64 to 18 digits, a 128-bit integer past them (`docs/design/decimal38.md`). Only the scale is compared (`conform.DecimalPrecisionIsNotCompared`). (Until 2026-09-08 it held `numeric` as float64; until 2026-12-13 it refused a decimal wider than 18 digits.) |
| File layout | Spark writes many part files; the Go engine writes one. The committed table is what should be compared, not the directory. |

## What is not yet covered

When this page was first written the Go engine did not implement SCD2, CDC,
quality gates or governed-table commits. It now implements all four, and the
differential (`scripts/engine_diff.py`) compares scd2, cdc, append and
overwrite tables after every batch. The current counts are in the README's
Status section. Any gate should compare against the *subset* the engine claims, and the claim
should be explicit — a suite that silently skips is worse than one that fails.
