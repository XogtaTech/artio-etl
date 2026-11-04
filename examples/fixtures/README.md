# examples · fixtures/

One directory per example pipeline, holding the dry-run fixture bundle
(blueprint §11). Files are keyed by source block name:

- `<block>.schema.json` — required. `{"columns": [{"name": ..., "type": ...}]}`,
  or `{"ddl": "..."}` for a Spark DDL string.
- `<block>.rows.json` — optional. An array of objects keyed by column name;
  missing keys read as null.

The schema is declared here rather than derived from the pipeline on purpose: a
fixture that copied the block's `columns` could never detect the drift a dry run
exists to catch.

Rows are deliberately tiny. An empty dataframe proves that names resolve and
that transforms, joins and filters analyze, but nothing value-dependent — so
SCD2 and CDC behaviour still needs golden tests with real rows.

Run one with:

```sh
etl-engine dry-run --file examples/customer_dim_load.pipeline.json \
  --fixtures examples/fixtures/customer_dim_load
```
