# examples/

Sample pipeline JSONs that validate against `schemas/pipeline.schema.json`. They serve three purposes:

1. **Documentation by example** — the fastest way to understand the metadata format.
2. **Golden test inputs** — engine tests interpret these and assert on the resulting plan/dataframes.
3. **UI fixtures** — the canvas should be able to load any example and re-render it faithfully (round-trip check).

- **customer_dim_load.pipeline.json** — a representative pipeline: JDBC SQL source with per-column keep/drop and a `lower()` transform, an EBCDIC/copybook mainframe source, a left join with a filter, and an SCD2 Iceberg target via Polaris.

When a schema change lands, update the examples in the same commit.
