# examples/

Sample pipeline JSONs that validate against `schemas/pipeline.schema.json`. They serve three purposes:

1. **Documentation by example** — the fastest way to understand the metadata format.
2. **Golden test inputs** — engine tests interpret these and assert on the resulting plan/dataframes.
3. **UI fixtures** — the canvas should be able to load any example and re-render it faithfully (round-trip check).

- **customer_dim_load.pipeline.json** — a representative pipeline: JDBC SQL source with per-column keep/drop and a `lower()` transform, an EBCDIC/copybook mainframe source, a left join with a filter, and an SCD2 Iceberg target via Polaris.
- **orders_cdc_load.pipeline.json** — JDBC CDC plus a CSV reference feed, joined and applied to governed targets.
- **zone_to_zone_load.pipeline.json** — reads a bronze Iceberg catalog table directly and writes a silver Delta catalog table, preserving table identity instead of returning to the original source.

When a schema change lands, update the examples in the same commit.

Generate a fixture skeleton for any example without connecting to its declared
sources:

```bash
etl-engine scaffold-fixtures \
	--file examples/customer_dim_load.pipeline.json \
	--output-dir /tmp/customer_dim_fixtures
```

Populate the generated `*.rows.json` files for value-dependent tests, or leave
them empty to validate schemas, transforms, joins, and target analysis locally.
