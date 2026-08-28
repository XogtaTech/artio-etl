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

## Level 1 — unit, no databases

```bash
cd ~/Desktop/XogtaTech/snooketl
go test ./...
```

`internal/joins` encodes the guide's §3 answer key directly against the fixture
rows written out by hand. `internal/transforms` pins the null rules and the
cases the verification matrix checks — rounding a negative balance, unicode
length, a column argument to `datediff`.

## Level 2 — the live fixtures

Requires the e2e stack's containers (`src-postgres`, `src-mysql`) to be up.

```bash
~/Desktop/xogtatech-e2e/stack.sh status     # containers should be up
bash <<'SH'
SNOOK_ETL=./snook-etl
W=~/Desktop/xogtatech-e2e/live/work
for t in inner:3 left:5 right:5 full:7 semi:3 anti:2 cross:25 passthrough:3; do
  name="join_${t%%:*}"; want="${t##*:}"
  got=$("$SNOOK_ETL" run --file "$W/$name.pipeline.json" \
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
snook-etl run --file p.json --format jsonl --warehouse /tmp/go-out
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
| Decimal precision | The Go prototype holds `numeric` as float64. Anything relying on exact decimal arithmetic must stay on PySpark until a decimal type is added. |
| File layout | Spark writes many part files; the Go engine writes one. The committed table is what should be compared, not the directory. |

## What is not yet covered

The Go engine does not implement SCD2, CDC, quality gates, or governed-table
commits, so the assertions covering those are out of scope rather than passing.
Any gate should compare against the *subset* the engine claims, and the claim
should be explicit — a suite that silently skips is worse than one that fails.
