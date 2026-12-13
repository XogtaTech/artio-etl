# Decimals to 38 digits

Status: implemented (branch `decimal38`, 2026-12-13). Supersedes the 18-digit
limit that `docs/SPARK-DIFFERENCES.md` and the README used to state.

Spark, Parquet and Iceberg allow `decimal(p,s)` up to `p = 38`. This engine
carried 18 digits, the most an `int64` holds, and refused anything wider at
the point the type was resolved: a declared type, an Iceberg column, a cast,
or an arithmetic result. A `decimal(38,10)` column had to be declared `string`
and could not be summed. This document is how it now carries all 38 digits,
which Spark rules it follows to do it, and what that cost the decimals that
were already fast.

## 1. Representation

**Two widths, one meaning.** A decimal is an unscaled integer and a scale,
`12345` at scale 2 is `123.45`, as before. What changed is the integer's width:

| declared precision | unscaled value | where |
|---|---|---|
| 1 to 18 | `int64`, as before | `internal/decimal/decimal.go` |
| 19 to 38 | `decimal.Int128`: two words, two's complement | `internal/decimal/int128.go` |

`10^38 < 2^127`, so every 38-digit value fits with the sign to spare, which is
also the width Parquet and Iceberg give a wide decimal (a 16-byte
`FIXED_LEN_BYTE_ARRAY`) and Arrow's `Decimal128`. A value read from a file and
written to another is never widened or narrowed on the way.

**On a `frame.Value`.** The value gains `Hi int64` and `Prec int32`:

- `Hi` is the high word, with the unscaled value `Hi*2^64 + I` and `I` read as
  signed (`decimal.FromParts`, `Int128.Parts`). The encoding is chosen so that
  `Hi` is zero exactly when the value fits an `int64`, which is every decimal
  of up to 18 digits. All the code that reads `v.I` alone stays right for
  them; `v.Wide()` says when it is not, and `v.Unscaled()` gives the full
  value. A two's-complement high word would have been wrong for every existing
  `frame.Decimal(-5, 2)`, whose `Hi` is zero.
- `Prec` is the type's precision where it is known: from the column a value
  was read from, the cast that made it, or the arithmetic that produced it.
  Zero means unknown, and the digit count stands in, as a literal's precision
  is its digits. Spark's result types depend on it (section 3): two
  `decimal(38,10)` values multiply to `decimal(38,6)` whatever they hold.

`Prec` sits in the padding after `Scale`. `Hi` would have made the value a
word longer (96 to 104 bytes); moving the two `bool`s side by side gives the
word back, and `TestAValueIsNoLargerThanBeforeWideDecimals` holds it at 96.

**In a column.** A `KindDecimal` column keeps its `int64` array and grows a
second array of high words, `hi`, the first time a value that does not fit an
`int64` arrives (`Column.appendHi`), back-filled with zeros. A `decimal(38,2)`
column of ordinary amounts therefore costs 8 bytes a cell, as a narrow one
does; only a column that holds a wide value pays 16. The column records its
precision (`prec`) so `At` can hand it on.

**Keeping the fast paths off a wide column.** About thirty fast paths read a
column's `fixed` array directly (vector aggregates, kernels, packed joins,
spill, the Parquet writer). Each of them already checks `Column.Uniform()`
before it does, so a column holding a wide value reports itself not uniform,
and every one of them steps aside to the cell-at-a-time path without being
touched. `ColumnData` carries `Hi` (and `Prec`) so a spill round-trips both
words; `Column.Bytes`, `CellBytes`, `MoveBytes` and `RowBytes` count the high
words for the memory budget. The paths that *produce* decimals into a one-word
array (the column kernels' `slowFixed`, `evalTyped`, the JDBC staging) decline
a wide result and hand the column to the builder that keeps both words.

**Why two words and not `math/big`.** A `big.Int` is a pointer to a slice, so
every result allocates, and the allocation is most of the cost.
`internal/decimal/int128_test.go` measures it (`go test -bench .
./internal/decimal`, Apple M-series, median of three, ns/op):

| operation | `Int128` | `math/big` | ratio |
|---|---:|---:|---:|
| add | 0.71 | 30 | 42x |
| multiply | 2.1 | 27 | 13x |
| Spark `+` (result type, rounding, precision check) | 10 | 140 | 14x |
| Spark `/` (result type, HALF_UP quotient, check) | 18 | 184 | 10x |

For scale, an `int64` add with its overflow check (`decimal.Add`) is 0.53.

`math/big` is kept for the one case where a 128-bit intermediate is not
always enough — an operand rescaled past 38 digits, such as `decimal(38,0) +
decimal(38,38)` — and as the reference the property tests check the 128-bit
code against.

**The arithmetic** is schoolbook: carry-propagating addition and subtraction,
a product assembled from `math/bits.Mul64` partial products with overflow
detection, and division by a two-word divisor normalised so its top bit is
set, with the one-word quotient estimated by `math/bits.Div64` and corrected by
at most one, as Hacker's Delight (H. S. Warren, 2nd ed., section 9-5, "divlu")
describes it. `math/bits` is the Go standard library (BSD licence). Nothing is
copied from Spark, Arrow, DuckDB or any other project; the Spark rules below
are implemented from their documented behaviour and checked against a running
Spark 4.2.0.

## 2. Types

- `decimal(p,s)` with `1 <= p <= 38` and `0 <= s <= p`; wider is refused,
  never rounded (`decimal.ParseType`, `frame.DecimalField`).
- A bare `decimal` (or `numeric`, `dec`) is `decimal(10,0)`, as in Spark;
  `decimal(5)` is `decimal(5,0)`. It used to be refused.
- A numeric literal is typed as Spark types it: an integer that fits a
  `bigint` is one; a number with a point (or an integer too large for a
  `bigint`) of up to 38 digits is a decimal whose precision is its digit
  count; anything else is a double.
- An integer operand in decimal arithmetic is `decimal(10,0)` when it fits 32
  bits and `decimal(20,0)` otherwise (`decimal.IntPrecision`). Spark decides by
  the declared type (`INT` or `BIGINT`); this engine has one integer width
  (see section 9).

## 3. Spark's result types

With `spark.sql.decimalOperations.allowPrecisionLoss` at its default, true
(`internal/decimal/spark.go`):

| expression | precision | scale |
|---|---|---|
| `a + b`, `a - b` | `max(s1,s2) + max(p1-s1, p2-s2) + 1` | `max(s1,s2)` |
| `a * b` | `p1 + p2 + 1` | `s1 + s2` |
| `a / b` | `p1 - s1 + s2 + max(6, s1+p2+1)` | `max(6, s1+p2+1)` |
| `a % b`, `pmod` | `min(p1-s1, p2-s2) + max(s1,s2)` | `max(s1,s2)` |
| `sum(a)` | `min(38, p+10)` | `s` |
| `avg(a)` | `min(38, p+4)` | `min(38, s+4)` |
| `round(a, d)`, `bround`, `floor`, `ceil` | `p - s + 1 + min(s,d)` (38 at most) | `min(s, d)`; 0 when `d < 0` |
| a comparison, `greatest`, `least`, `coalesce` | `max(p1-s1, p2-s2) + max(s1,s2)` | `max(s1,s2)` |

A result type wider than 38 digits is adjusted (`decimal.Adjust`): the integer
digits are kept and the scale gives up what it must, but not below
`min(s, 6)`. So `decimal(38,10) + decimal(38,10)` is `decimal(38,9)`,
`decimal(38,10) * decimal(38,10)` is `decimal(38,6)` and
`decimal(38,0) / decimal(38,0)` is `decimal(38,6)`.

The comparison type is adjusted differently (`decimal.WiderType`, Spark's
`DecimalType.boundedPreferIntegralDigits`): past 38 digits the scale gives up
everything it must, down to zero. `decimal(38,10)` against `decimal(38,2)` is
compared at `decimal(38,2)`, so `1.0123456789 = 1.01` is **true** in Spark 4.2
and here (`decimal.CompareSpark`). Two decimals whose wider type fits 38 digits
are compared exactly, which is every pair of narrow ones.

## 4. Rounding and overflow

The exact answer is computed and rounded HALF_UP to the result scale **once**
(`decimal.ArithTo`). A division whose quotient would round differently if it
were first rounded at 38 places is in the conformance suite; Spark 4.2 rounds
once, and so does this.

A value that does not fit its result type is `NUMERIC_VALUE_OUT_OF_RANGE`
(`decimal.OverflowError`, wrapping `decimal.ErrOverflow`): an error under ANSI,
which is Spark 4's default and this engine's only mode. The `try_` forms
(`try_add`, `try_subtract`, `try_multiply`, `try_divide`, `try_mod`,
`try_sum`, `try_avg`, `try_cast`) answer a null typed with the result's own
precision and scale. Division and remainder by zero are `DIVIDE_BY_ZERO`. A
plain `sum` past its type raises `ARITHMETIC_OVERFLOW`, as Spark's does.

`sum` and `avg` total in 128 bits on both aggregate paths. The vector path
keeps its `int64` loop and moves a group's total to 128 bits only when it
leaves `int64` (`colAcc.addWide`), so a sum of `decimal(18,2)` amounts past
`9.2e16` is exact where it used to be an overflow; whether a total fits its
type is decided once, at the end.

## 5. Casts

- To `decimal(p,s)`: from a decimal or an integer, rounded HALF_UP to `s` and
  held to `p` without passing through a rational; from a string or a double,
  through an exact rational, as before. A value that does not fit is
  `CAST_OVERFLOW` (null under `try_cast`).
- From a decimal: to an integer, truncated toward zero and range-checked; to a
  double, the nearest double; to a string, every digit at the scale; to a
  boolean, whether it is zero.

## 6. Sources and targets

- **Iceberg and Parquet reads.** An Arrow `Decimal128` cell is taken word for
  word (`Int128{Hi: HighBits(), Lo: LowBits()}`), no `big.Int`; a
  `Decimal256` is narrowed when it fits 38 digits. A table wider than 38 is
  refused when the read opens, as a wider than 18 table used to be.
  `TestASparkWrittenParquetDecimalReadsExactly` reads a file Spark 4.2.0
  wrote (`testdata/decimal/`), INT32, INT64 and FIXED_LEN_BYTE_ARRAY decimals
  and the 38-digit edges.
- **JDBC and every CDC driver** parse up to 38 digits, never through a float
  (a driver's own decimal type, such as ClickHouse's, through its text).
  Oracle and Snowflake `NUMBER(19..38, 0)`, which includes Snowflake's default
  integer and Oracle's `INTEGER`, become `decimal(p,0)` instead of text; a
  `NUMBER` up to 18 digits is still a `bigint`. SQL Server `money` is
  `decimal(19,4)`. Kafka Connect decimals are read from their bytes at 128
  bits.
- **Parquet and Iceberg writes.** A decimal is stored as Spark and Iceberg's
  Java writer store it: `INT32` up to 9 digits, `INT64` up to 18, and a
  `FIXED_LEN_BYTE_ARRAY` of the fewest bytes the precision needs past that
  (`parquet.WithStoreDecimalAsInteger`, `targets.decimalProps`). The Iceberg
  schema is `decimal(p,s)`; iceberg-go builds the manifest bounds from INT32
  and INT64 statistics as well as from fixed ones. Before, every decimal was a
  fixed array. `TestDecimalsAreWrittenAsSparkWritesThem` holds the physical
  types, and the engine differential reads every table artio-etl writes back
  through Spark.
- **Hashing.** `hash` and `xxhash64` follow the type, as Spark does: a decimal
  of declared precision up to 18 hashes as its unscaled long, a wider one as
  the bytes of `BigInteger.toByteArray()` of its unscaled value, so a
  `decimal(38,2)` holding `1.50` hashes differently from a `decimal(18,2)`
  holding it.

## 7. Performance budget: decimals of 18 digits or fewer

The rule was that `p <= 18` must not get slower. Every narrow operation keeps
an `int64` path: arithmetic (`decimal.arithNarrow`, and in the filter
evaluator `predicate.narrowDecimalArith`), comparisons (an exact `int64`
compare whenever the wider type fits 38 digits), the aggregates' running sums,
`abs`, `negative`, `round`, the casts, and the column storage, which allocates
no high words unless a wide value arrives.

`BenchmarkDecimal18*` (`internal/{predicate,aggregate,transforms,targets,frame}/decimal18_bench_test.go`)
were written for this change and run on `main` before it and on this branch
after, five runs each, median ns/op, same machine:

| benchmark (p <= 18) | main | decimal38 | change |
|---|---:|---:|---:|
| `Decimal18Filter/d_>_1000.50` | 133.7 µs | 129.1 µs | -3.4% |
| `Decimal18Filter/d_+_d2_>_100` | 6,293.4 µs | 6,362.7 µs | +1.1% |
| `Decimal18Filter/d_-_d2_<_0` | 6,277.8 µs | 6,374.9 µs | +1.5% |
| `Decimal18Filter/d_*_d2_>_50` | 6,254.0 µs | 6,335.2 µs | +1.3% |
| `Decimal18Filter/d_/_d2_>_10` | 74,586.2 µs | 9,650.1 µs | -87.1% |
| `Decimal18Filter/d_%_d2_=_0` | 6,114.6 µs | 6,304.1 µs | +3.1% |
| `Decimal18Aggregate/global` | 30,048.0 µs | 29,490.0 µs | -1.9% |
| `Decimal18Aggregate/grouped` | 579.2 µs | 568.4 µs | -1.9% |
| `Decimal18Functions/round` | 5,147.9 µs | 5,026.8 µs | -2.4% |
| `Decimal18Functions/abs` | 3,754.6 µs | 3,694.9 µs | -1.6% |
| `Decimal18Functions/floor` | 18,400.4 µs | 12,891.3 µs | -29.9% |
| `Decimal18Functions/cast_string` | 9,480.9 µs | 9,630.1 µs | +1.6% |
| `Decimal18Functions/cast_double` | 5,436.7 µs | 5,601.0 µs | +3.0% |
| `Decimal18Functions/cast_decimal_wider` | 118.6 µs | 120.7 µs | +1.8% |
| `Decimal18Functions/try_add` | 23,423.1 µs | 10,039.9 µs | -57.1% |
| `Decimal18Functions/try_multiply` | 18,481.6 µs | 10,046.3 µs | -45.6% |
| `Decimal18WriteParquet` | 9,269.8 µs | 5,189.9 µs | -44.0% |
| `Decimal18Column/append_at` | 588.4 µs | 621.7 µs | +5.7% |
| `Decimal18Column/key` | 3,185.5 µs | 3,258.7 µs | +2.3% |

Within noise (about 2% run to run) or faster almost everywhere; division is
7.7x faster (it went through `math/big` on every row before), the `try_`
arithmetic about 2x, the Parquet write 1.8x (INT64 instead of a fixed array).
Three are slower and say so: the frame's own `Append`+`At` loop (+6%: a cell
now carries its type's precision, one more store), `%` in a filter (+3%) and
the cast to double (+3%). Before the narrow fast paths existed the filter
arithmetic was 40% slower and the global aggregate 60%; those numbers are why
they exist.

## 8. Conformance

- **Scalar**: 97 new cases in `scripts/gen_cases.py` (the `wide_cases`
  section), every operand typed `decimal(19..38,s)`: casts in and out,
  `try_add`/`try_subtract`/`try_multiply`/`try_divide`/`mod`/`try_mod`/`pmod`/
  `div` including their overflow to null, `round`/`bround`/`floor`/`ceil`,
  `abs`/`negative`/`positive`/`sign`, `greatest`/`least`/`nullif`/
  `equal_null`, `format_number`, `to_char`, `to_number`, `typeof`, `hash` and
  `xxhash64`. Answers pinned from Spark 4.2.0 by
  `scripts/refresh_conformance.sh`. All agree; six are pinned as the
  `integer-width` class (`hash` and `CAST AS INT` answer `int` in Spark).
- **Aggregates**: five cases in `scripts/gen_agg_cases.py` (sum, avg, min, max,
  count, try_sum and try_avg over `decimal(38,10)`, `decimal(18,2)` totals past
  an `int64` on the vector path, and the overflow of `sum` past
  `decimal(38,0)`), all agreeing with Spark 4.2.0. The harness now takes
  decimal columns.
- **Engine differential**: two documents in `scripts/engine_diff_docs/` run
  through artio-etl and the PySpark engine, with Iceberg sources and targets:
  `wide_decimal_ledger` (`decimal(38,10)` through every `try_` operator,
  `round`, `bround`, casts, then grouped `sum`/`avg`/`min`/`max`) and
  `wide_decimal_keys` (a `decimal(38,0)` join key, a `decimal(30,4)` group
  key). Both match row for row.
- **Properties**: `TestInt128AgainstBig` and `TestArithAgainstBig` check
  200,000 generated operand pairs each against `math/big`, leaning on carries,
  powers of ten, the `int64` edges and the 38-digit edge; `FuzzInt128` drives
  add, multiply and divide with arbitrary words; the frame, aggregate and
  Iceberg round-trip properties now generate values across all 38 digits.

## 9. What is still different

Listed with workarounds in `docs/SPARK-DIFFERENCES.md`:

- An integer operand takes part by its value, not its declared type: an
  `INT`-sized `BIGINT` is `decimal(10,0)` here and `decimal(20,0)` in Spark,
  which changes the scale of a result whose type had to be adjusted.
- Spark negates a decimal through a 34-digit `MathContext`, so `negative` and
  `abs` of a value with more than 34 significant digits are rounded (or
  raise) there and exact here.
- A numeric literal of more than 38 digits is a double here and an error in
  Spark.
- A stored value wider than its column's declared precision raises in Spark
  and is carried here.
- `avg` rounds the exact quotient once; Spark rounds twice (to an intermediate
  scale, then to `s+4`), which can differ in a contrived tie.
- The conformance gate compares a decimal's scale, not its precision.
