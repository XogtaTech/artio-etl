# Where artio-etl differs from Spark

The reference is Spark 4.2 with ANSI mode on (its default) and the PySpark
engine in [`pyspark/`](../pyspark/), which reads the same pipeline document.
Every entry below was checked against the code at the commit that added this
page, not taken from older notes. Each says what differs, where the code
decides it, and what to do about it where something can be done.

How the two engines are kept in agreement, and the counts behind it, are in
the README's [Status](../README.md#status). In short: 254 scalar functions are
compared with answers Spark 4.2.0 produced (`testdata/conformance/`), the 16
window functions and the 41 aggregates have their own Spark oracles, and 20
whole documents plus 6 multi-batch merge scenarios run through both engines
(`scripts/engine_diff.py`). Where an answer is known to differ, the difference
is pinned in `testdata/conformance/known-divergences.json` or
`scripts/engine_diff_known.json`, and the gate fails when a pinned difference
disappears as well as when a new one appears.

## Differences in what a document means

### `_cdc_seq` stays in a cdc table

**What differs.** For a `cdc` load, artio-etl removes only the operation column,
and only from a hard-delete table (`internal/targets/cdcsink.go`, `applyOnce`).
The sequence column the load orders by, usually `_cdc_seq`
(`internal/cdcserve/cdc.go`), is written to the table. The PySpark cdc writer
writes only payload columns and drops both the operation and the sequence
(`pyspark/engine/src/etl_engine/targets/cdc.py`, `payload_columns`). Its tests
assert that.

**Workaround.** A reader that needs the same schema from both engines should
select the payload columns by name rather than `*`. The differential ignores
`_cdc_seq` for the two cdc scenarios (`scripts/engine_diff_known.json`, `merge`
→ `ignore_columns`). Changing either side would change the schema of tables
that already exist, so this is a documented design difference and not a defect.

### A cdc replace merge upserts; the PySpark writer is strict

**What differs.** The PySpark cdc writer fails on an insert for a key that
already exists and on an update for a key that is missing. artio-etl's replace
merge treats both as upserts. A valid change stream gives the same table either
way. An invalid one fails on Spark and is absorbed here.

**Workaround.** None needed for a well-formed log. If you depend on that
failure to detect a broken upstream, add a quality gate on the source block.

### Decimals: what is left after 38 digits

Decimals are carried to Spark's 38 digits, with Spark's result types for
`+ - * / %` under `allowPrecisionLoss` (its default), one HALF_UP rounding and
`NUMERIC_VALUE_OUT_OF_RANGE` on overflow (`docs/design/decimal38.md`). What
still differs:

- **An integer operand takes part by its value, not its declared type.**
  Spark treats an `INT` as `decimal(10,0)` and a `BIGINT` as `decimal(20,0)`.
  This engine has one integer width, so an integer that fits 32 bits is
  `decimal(10,0)` and a larger one `decimal(20,0)` (`decimal.IntPrecision`).
  The two only part when the result type needs more than 38 digits and is
  adjusted: `decimal(30,10) * CAST(3 AS BIGINT)` is `decimal(38,6)` in Spark
  and `decimal(38,7)` here, the same number with one more place.
- **Negating a decimal of more than 34 significant digits.** Spark 4.2.0
  negates (`-x`, `negative`, and `abs` of a negative) through a 34-digit
  `MathContext`: `negative` of a 37-digit `decimal(38,0)` answers the value
  rounded to 34 digits, and of 38 nines raises `NUMERIC_VALUE_OUT_OF_RANGE`.
  This engine negates exactly. The conformance cases stay within 34 digits.
- **A numeric literal of more than 38 digits** is
  `DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION` in Spark; here it reads as a
  double, as a literal with an exponent does in both.
- **A stored value wider than its column's declared precision** (a table
  whose writer did not check) raises in Spark when it is read; this engine
  carries the value it finds.
- **`avg` rounds once.** Spark computes a decimal `avg` as a quotient at an
  intermediate type and then casts it to `decimal(p+4,s+4)`, two HALF_UP
  roundings; this engine rounds the exact quotient once. They can differ only
  when the digits between the two scales are a run of 9s ending in a 5 or
  more; none of the 66 aggregate cases does.
- **Decimal precision is not compared by the conformance gate**, only the
  scale (`conform.DecimalPrecisionIsNotCompared`), although values now carry
  their type's precision.

**Workaround.** Cast an integer operand to the decimal type Spark would use
(`CAST(x AS DECIMAL(20,0))`) when a wide product or quotient must match a
`BIGINT` column's Spark answer to the last place.

## Differences in a function's answer

### Integers have one width

**What differs.** artio-etl has one 64-bit integer kind. Spark has `tinyint`,
`smallint`, `int` and `bigint`. The values are the same, but the result type
name differs: `abs(-5)` is `int` in Spark and `bigint` here. Arithmetic that
would overflow a 32-bit `INT` in Spark answers the larger exact number here.
`cast(x, 'int')` still range-checks to 32 bits and raises `CAST_OVERFLOW`
(`internal/transforms/spark_cast.go`). The conformance gate pins this
difference as the `integer-width` class (186 of the 269 entries in
`known-divergences.json`).

**Where the value differs as well: `hash` and `xxhash64` of an `INT`.** Spark
hashes an `INT` as 4 bytes and a `BIGINT` as 8. artio-etl hashes every integer
as 8 (`internal/transforms/spark_hash.go`). The same integer therefore hashes
differently when the Spark column is `INT`. Strings, dates, timestamps,
doubles, booleans and decimals hash identically: up to 18 digits of declared
precision as the unscaled long, wider ones as the bytes of the unscaled value,
as Spark does.

**Workaround.** On the Spark side, declare or cast integer key columns to
`BIGINT` before hashing, for bucketing or surrogate keys shared across the two
engines.

### No binary type

**What differs.** artio-etl has no binary kind. `binary`, `unbase64`, `unhex`,
`encode`, `to_binary` and `try_to_binary` return their bytes as a string. Spark
returns `binary`. That is 59 entries, class `binary-as-string`. Base64 and hex
renderings of the bytes are the same.

### One timestamp kind

**What differs.** artio-etl has one timestamp kind, an instant read in a pinned
UTC session. `make_timestamp_ntz` and the other `_ntz` forms give the same wall
clock as Spark, typed `timestamp` rather than `timestamp_ntz`. The `to_timestamp_ltz`
and `to_timestamp_ntz` names are registered and are covered by unit tests only.

### A null's type in two corner cases

`element_at` and `try_element_at` of a null container answer a null typed
`string`, where Spark types it as the element type. This is the
`null-result-type` class, 10 entries. A bare `NULL` literal has no type in
either engine, and the two choose different defaults (`untyped-null-literal`,
1 entry). A real column carries its type, so neither case changes a stored
value.

### `collect_set` order

**What differs.** artio-etl returns first-seen order. Spark returns the bucket
order of its hash set, which changes with partitioning and with the Spark
version. Neither engine promises an order, and the differential compares that
column as a set. `collect_list` matches Spark exactly.

### Regular expressions

`rlike` and the `regexp_*` family run on Go's regexp engine, extended to spell
most Java syntax. Java constructs that are not translated are refused as
`UNSUPPORTED_FILTER` rather than given a different meaning: inline flags
`(?m) (?d) (?u) (?U) (?x)`, class intersection, `\h \v \R \X \G \cX`, octal
escapes, `\p{Is…}`, `\p{In…}` and `\p{java…}`. Three differences remain:

- `\b` and `\B` treat non-ASCII letters as word characters, as JDK 17 does.
  JDK 19 and later treat only ASCII letters so.
- `\p{L}`-style categories follow Go's Unicode tables, not the JDK's.
- A pattern that backtracks without bound stops after 3 seconds with
  `REGEX_TIMEOUT`.

The list of refusals is in `docs/SUPPORTED.md`, which is generated from
`internal/envelope`.

### Floating-point rendering and summation order

Doubles are compared to 9 significant digits. Go prints the shortest
round-trip form, while Spark may pad. A floating-point aggregate taken after a
window block with `preserveOrder` off can differ in its last digit between
runs on machines with different core counts, because it adds the same values
in a different order. Spark has the same property. Exact types (integers and
decimals) are not affected.

### `sentences()` follows Unicode UAX #29

**What differs.** `sentences(str[, lang[, country]])` splits text into
sentences and each sentence into words by the rules of Unicode Standard Annex
#29, Unicode Text Segmentation (Unicode 17), through
`github.com/clipperhouse/uax29` (`internal/transforms/sentences_uax29.go`).
Spark uses the JVM's locale break iterators, whose rules are the JDK's own.
The two agree on ordinary prose, and on everything around it that Spark
decides itself: a null string is null, an empty string is `[]`, a string with
no words is `[[]]`, a null `lang` or `country` is ignored, the result is
`array<array<string>>`. `Mr.` before a capital ends a sentence under both;
`3.30`, `p.m`, `U.S.A`, `e.g`, `don't` and `www.example.com` are one word under
both. 44 of the 56 conformance cases agree. A word is a word-boundary segment
holding a letter or a decimal digit; whitespace and punctuation are dropped.

UAX #29 has no locales, so `lang` and `country` are accepted and do not change
the answer. Spark's answer did not change with the locales tried either (`en`,
`de`, `th`, an unknown one, an empty one).

Where the answers differ, each pinned with both values in
`testdata/conformance/known-divergences.json` (class `uax29-segmentation`):

| input | Spark | artio-etl (UAX #29) | why |
|---|---|---|---|
| `first line\nsecond line` | `[[first,line,second,line]]` | `[[first,line],[second,line]]` | a line feed ends a sentence (SB4); the JVM reads a lone one as a space |
| `Hi\n\nBye` | `[[Hi,Bye]]` | `[[Hi],[],[Bye]]` | as above; the blank line is an empty sentence |
| `baz-qux well-known` | `[[baz-qux,well-known]]` | `[[baz,qux,well,known]]` | a hyphen ends a word |
| `Wait—what? OK` | `[[Wait—what],[OK]]` | `[[Wait,what],[OK]]` | a dash ends a word |
| `The price is $3.50, isn't it? Yes.` | `[[The,price,is,isn't,it],[Yes]]` | `[[The,price,is,3.50,isn't,it],[Yes]]` | the JVM makes `$3.50` one word and drops it for not starting with a letter or digit; UAX #29 splits off `$` |
| `10% off` | `[[10%,off]]` | `[[10,off]]` | `%` is not part of a number |
| `_foo bar` | `[[foo,bar]]` | `[[_foo,bar]]` | `_` is ExtendNumLet and joins the word |
| `a;b:c` | `[[a,b,c]]` | `[[a,b:c]]` | `:` between letters is MidLetter (WB6/WB7) |
| `我们在这里。你好吗？` | `[[我们在这里],[你好吗]]` | `[[我,们,在,这,里],[你,好,吗]]` | each Han character is a word |
| `カタカナ ひらがな 漢字` | `[[カタカナ,ひらがな,漢字]]` | `[[カタカナ,ひ,ら,が,な,漢,字]]` | each Hiragana and Han character is a word; Katakana runs stay whole |
| `สวัสดีครับ ผม` | `[[สวัสดีครับ,ผม]]` | `[[ส,วั,ส,ดี,ค,รั,บ,ผ,ม]]` | Thai, Lao, Khmer and Myanmar need a word dictionary, which UAX #29 does not have |
| `नमस्ते दुनिया। कैसे हो?` | `[[नमस्ते,दुनिया।],[कैसे,हो]]` | `[[नमस्ते,दुनिया],[कैसे,हो]]` | the danda `।` is a sentence terminator (STerm) |

**What to do.** Where line feeds fall inside sentences, replace them with
spaces first (`replace(text, '\n', ' ')`). For CJK and South-East Asian text, or
where Spark's exact segmentation matters, run the document on the PySpark
engine, which calls Spark's own function. How this implementation was written
is recorded in `internal/transforms/CLEANROOM.md`.

## Listed as differences elsewhere, no longer true

Earlier documents, and an external review that read them, list three
differences that the code no longer has. They are recorded here so the old
statements can be recognised.

- **`cast` answering NULL where Spark ANSI raises.** This was true until
  2026-11-03 (`a956589`). `cast`, the named conversions (`int(x)`, `date(x)`
  and the rest) and `to_date`/`to_timestamp` without a format now raise
  `CAST_INVALID_INPUT` on malformed input and `CAST_OVERFLOW` on a value that
  does not fit. Only `try_cast` and the `try_` forms answer NULL
  (`internal/transforms/spark_cast.go`). `CAST` inside a filter raises in the
  same way (`internal/predicate/cast.go`). Checked with `cast('abc', 'int')`,
  `'date'`, `'decimal(5,2)'` and `'boolean'`, which all raise, and with
  `cast(2^40, 'int')`, which raises `CAST_OVERFLOW`. `docs/PARITY.md` §10
  records the old behaviour.
- **`overwriteFilter` placeholders needing a different spelling per engine.**
  artio-etl used to take only the quoted form (`business_date =
  '${business_date}'`) and refuse the bare one, which is the only form the
  PySpark engine takes. artio-etl now accepts both: a bare placeholder is
  rendered as a literal of the parameter's declared type (a `string`, `date`
  or `timestamp` value is quoted; an `int`, `bigint`, `decimal` or `boolean`
  value must be one; a parameter with no type may only be literals separated
  by commas), and a quoted one is substituted with its quotes and backslashes
  escaped, so it stays inside its string; a placeholder in a quoted name or a
  comment is refused (`guards.ExpandFilter`, for block filters and
  `overwriteFilter`, called from `internal/runner/document.go`). Write the bare form and the document runs on
  both engines; the filtered-overwrite scenario in `scripts/engine_diff.py`
  does, with no rewriting for either side.
- **Arithmetic transforms on a decimal being refused.** `try_add`,
  `try_subtract`, `try_multiply`, `try_divide`, `mod`, `pmod`, `div`, `round`,
  `bround`, `floor`, `ceil`, `abs`, `negative` and `positive` compute exactly
  on decimals and return a decimal at Spark's result scale (`div`, as in Spark,
  returns the integer quotient), up to 38 digits (`internal/transforms/spark_math.go`, `exact.go`). Functions
  whose result is a double, such as `sqrt`, `ln`, `cbrt` and `power`, convert
  the decimal to a double as Spark does (`AsApproximate`; the conformance
  cases feed each of them a decimal).

### A ceiling on the values `repeat`, `space`, `array_repeat`, `lpad` and `rpad` make

These functions make a value larger than their input, and their count or width
can come from a column. Spark allocates whatever a row asks for, up to its
2 GiB array limit. The Go engine holds every value one call produces for one
row to 16 MiB by default and stops the run with `VALUE_TOO_LARGE`, naming the
function, the size it would have made and the ceiling, before allocating it.
`artio-etl run --max-value-size 64MiB` sets another ceiling. `sequence` keeps
its own limit of a million elements.

## Not differences, but limits of the contract

These are things neither engine is asked to do differently. Each is refused
by name rather than answered.

- A window cannot declare a frame. Both engines use Spark's default frame.
- Window functions with no `orderBy` (other than the aggregates) are refused.
- Lambda syntax is not part of the contract. The higher-order functions take a
  function name instead (`array_transform(items, 'upper')`).
- `artio-etl run` refuses a cdc source (`CDC_REQUIRES_SERVE`). CDC runs under
  `artio-etl serve`. The PySpark engine refuses a `cdc` source too.
