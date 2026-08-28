# Test pipelines

End-to-end documents that exercise this engine against a live Postgres
database, with expected outputs pinned in `expectations.json`. The answer key
for the joins comes from the manual testing guide §3 — inner 3, left 5, full
7, semi 3, anti 2 — which is the same fixture the PySpark engine's e2e suite
asserts against.

## Pipelines

| document | what it proves | expectation |
|---|---|---|
| `join_answer_key` | inner/left/full/anti/semi in one document | 3 / 5 / 7 / 2 / 3 rows |
| `window_dedup` | rank over a partition + passthrough filter keeps each customer's latest event | 2 rows |
| `quality_quarantine` | block-level notNull gate quarantines the null-email customer into a dead-letter table | 4 passing + 1 dead-letter |
| `aggregate_rollup` | groupBy with sum/avg/count and a HAVING clause | 3 regions |
| `guarded_load` | a parameter-gated target: runs when `run_mode=full`, is skipped otherwise | skipped unless full |

## Running

1. Seed a Postgres database:
   `psql -d finance -f fixtures.sql`
2. Copy `connections.template.json` to `connections.json` and point it at that
   database.
3. Build and run:

       go build -o ./snook-etl ./cmd/snook-etl
       python3 scripts/run_pipelines.py --snook-etl ./snook-etl \
           --connections testdata/pipelines/connections.json \
           --warehouse /tmp/pipeline-test-wh \
           --param run_mode=full

The runner validates each document first (a capability refusal there is a
finding, not a failure of the run), executes it, then compares every target's
row count — and the dead-letter count for the quality pipeline — against
`expectations.json`. Exit code is non-zero if anything disagrees.

`validate` and `plan` work without a database, so schema derivation, window
detection and capability checks can be verified offline:
`snook-etl plan --file <doc>` for any document here.

## Notes

- `fixtures.sql` drops and recreates its tables, so re-seeding is idempotent.
- The warehouse directory accumulates landed files; delete it between runs if
  you want a clean slate (overwrites stage-and-swap regardless).
- `window_dedup`'s dedup pattern — rank inside a partition, filter to rank 1 —
  is the single most common real-world window use, which is why it is the one
  this suite pins.
