# engine · targets/

Writes dataframes to target tables (Iceberg or Delta) through a named catalog (Polaris / Unity Catalog). `targets` is an array — multi-target makes no difference: the engine loops the writers, and auto-caching covers any dataframe feeding several targets. Load modes:

- **append / overwrite** — direct writes.
- **scd2** — merge on `keys`; where any `trackedColumns` changed, close the current row (effective-to + current flag) and insert the new version; unchanged rows untouched. `effectiveFrom` drives version timestamps.
- **cdc** — change-capture apply. **Iceberg-first** (copy-on-write merge is fully supported); Delta stays append-basic per the design decision.

Catalog wiring (Polaris REST / Unity Catalog) is configured at the engine level, referenced by catalog name from the JSON.
