# engine · sources/

Reads source blocks into dataframes:

- **jdbc/odbc** — table mode (full table read) or sql mode (query pushdown to the source database). JDBC is the default path; **ODBC is used only where JDBC isn't supported**. Connection names are resolved to credentials via the engine's connection store — never from the JSON.
- **files** — Spark native readers for Avro/Parquet/ORC/CSV/fixed-width.
- **ebcdic** — mainframe files decoded via **Cobrix** using the copybook referenced in the block's `layout` (fetched from the repo by the fetcher).

Each reader returns the raw dataframe; keep/drop and transforms are applied downstream by the transforms stage.
