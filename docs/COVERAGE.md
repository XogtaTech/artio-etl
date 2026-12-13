# Coverage against the real pipelines

Run against all 25 pipeline documents in `live/work` of the e2e fixture stack (`xogtatech-e2e`),
reading the live Postgres and MySQL fixtures. Regenerate with the script in
`docs/CONFORMANCE.md`.

**25 validate · 23 run · 2 refused.**

The refusals are the important column. This engine implements part of the
contract, and the part it does not implement is not inert — a `scd2` load mode
silently treated as an overwrite produces a table with the right row count and
the wrong contents, and it would pass a count-based comparison. So every
document is checked against the engine's actual capabilities *before a row is
read*, and anything unsupported stops the run with a typed error naming the
feature and its JSON pointer.

> **The rule: this engine may be incomplete, never quietly wrong.**

## Runs

| pipeline | result |
|---|---|
| `cross_engine_join` | 5 rows — Postgres joined to MySQL |
| `join_inner` / `left` / `right` / `full` | 3 / 5 / 5 / 7 — the answer key |
| `join_semi` / `anti` / `cross` / `passthrough` | 3 / 2 / 25 / 3 — the answer key |
| `mysql_table_read`, `pg_table_read` | 5 rows each |
| `pg_sql_read` | 4 rows — projection pushed into the database |
| `orphan_orders` | 2 rows — the null-key and missing-customer orders |
| `region_routing` | 5 rows |
| `step1_ingest` | 5 rows |
| `step2_enrich`, `step3_curate` | 5 / 4 rows — reading a **governed Iceberg table** the PySpark engine wrote |
| `transform_string` | 5 rows — **14 transforms, values verified against PySpark** |
| `transform_datetime`, `transform_value` | 5 rows each |

## Refusals, and what each one needs

| pipeline | refused because | what it would take |
|---|---|---|
| `customer_scd2` | load mode `scd2` | the merge itself is built (`internal/targets`, ADR 0002); what is missing is the wiring from the load spec |
| `orders_cdc` | load mode `cdc` | sequence ordering + a watermark; `pushparq upsert` already does the commit |

Both remaining refusals are the same underlying gap: row-level MERGE. Everything
else in the contract that these 25 documents exercise now runs.

Three features were built during the night to get here:

- **Iceberg sources**, through `iceberg-go`'s hadoop catalog — loading the table
  by catalog and name and resolving the current snapshot. Reading the directory
  instead would have been wrong rather than merely impolite: an overwritten
  Iceberg table keeps its superseded data files for time travel, so a listing
  returns every generation at once. This unlocked `step2_enrich` and
  `step3_curate`.
- **`when` guards**, on blocks, joins and targets. A false guard skips the node;
  a skipped target is absent from the output and from lineage.
- **Quality gates** with a mandatory dead-letter destination. Verified on
  `quality_gate`: 4 clean rows written, customer 4 rejected for a null email and
  landed carrying `_dq_failures=email_notNull`. Run twice, the dead-letter holds
  two rows while the target still holds four — rejected rows accumulate, the
  target does not.

## Differential verification

Running is not the same as being right. Two things have been checked
value-by-value against the PySpark engine on the same document:

**Transforms** — `transform_string`, all 14 outputs identical, including the
cases most likely to diverge:

| column | both engines |
|---|---|
| `t_replace_1arg` | `ada` — a one-argument `replace` removes the match |
| `t_lpad` | `....Ada Lovelace` |
| `t_rpad` | `US****` |
| `t_regexp` | `redacted@example.com` |
| `t_initcap` | `Us` |
| `t_concat` | `Ada Lovelace <ada@example.com>` |
| `t_length` | `12` |

**Grouping** — a rollup by region, identical in both engines, including
`count(email)` of 1 for EU where one customer's email is null while
`count(cust_id)` is 2.

| region | sum_balance | with_email | largest | customers |
|---|---|---|---|---|
| APAC | −17.25 | 1 | −17.25 | 1 |
| EU | 42000.50 | 1 | 42000.50 | 2 |
| US | 1349.00 | 2 | 1250.00 | 2 |

The one difference is type, not value: Spark carries `decimal(22,2)` where this
engine carries float64. Anything depending on exact decimal arithmetic must stay
on the PySpark engine until a decimal type exists here.

*(Superseded on 2026-09-08: the engine carries `decimal(p,s)` exactly, up to 18
significant digits. See `docs/SPARK-DIFFERENCES.md`.)*

## Still unverified

The join row counts match the answer key, but their *values* have not been
compared column-by-column against PySpark output — only the counts and the null
placement. That comparison is the level-3 check in `CONFORMANCE.md` and is the
next thing to automate.
