# engine · sources/

Reads source blocks into dataframes:

- **jdbc/odbc** — table mode (full table read) or sql mode (query pushdown to the source database). JDBC is the default path; **ODBC is used only where JDBC isn't supported**. Connection names are resolved to credentials via the engine's connection store — never from the JSON.
- **files** — Spark native readers for Avro/Parquet/ORC/CSV/fixed-width.
- **ebcdic** — mainframe files decoded via **Cobrix** using the copybook referenced in the block's `layout` (fetched from the repo by the fetcher).

Each reader returns the raw dataframe; keep/drop and transforms are applied downstream by the transforms stage.

## Modules

| Module | Imports Spark | Purpose |
|---|---:|---|
| `base.py` | no | reader protocol, closed `(kind, format)` dispatch, artifact and discovered-schema checks |
| `options.py` | no | audited reader-option allowlist per kind/format, plus value rendering |
| `sql.py` | no | read-only single-statement guard for `mode: "sql"` |
| `jdbc.py` | yes (read path only) | connection resolution and the JDBC read |

`options.py` and `sql.py` are shared with the semantic validator, so a pipeline
that passes `etl-engine validate` in CI carries exactly the options and the
statement the reader will use — the two cannot drift.

Option and SQL rules are enforced twice on purpose: once in the semantic stage,
so a pull request fails without a cluster, and once in `build_read_options`, so
an executor that skipped validation still cannot open a connection with an
unaudited option.
