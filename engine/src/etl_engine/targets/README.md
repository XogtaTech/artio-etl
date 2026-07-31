# engine · targets/

Writes dataframes to target tables (Iceberg or Delta) through a named catalog (Polaris / Unity Catalog). `targets` is an array — multi-target makes no difference: the engine loops the writers, and auto-caching covers any dataframe feeding several targets. Load modes:

- **append / overwrite** — direct writes.
- **scd2** — merge on `keys`; where any `trackedColumns` changed, close the current row (effective-to + current flag) and insert the new version; unchanged rows untouched. `effectiveFrom` drives version timestamps.
- **cdc** — change-capture apply. **Iceberg-first** (copy-on-write merge is fully supported); Delta stays append-basic per the design decision.

Catalog wiring (Polaris REST / Unity Catalog) is configured at the engine level, referenced by catalog name from the JSON.

## `append.py`

Writes go through `df.writeTo(...)` (`DataFrameWriterV2`), so a commit is the
table format's transaction rather than a file rename. The identifier is built
from `catalog` + `table`, each part validated and backtick-quoted; a part that
cannot be quoted is refused instead of escaped.

Two deliberate refusals:

- **SCD2 and CDC are not handled here.** Degrading them to an append would look
  like a successful run and lose history.
- **Tables are not created implicitly** (`create_missing=False`). Targets name a
  governed catalog where DDL lives outside the pipeline, so a typo in `table`
  must fail rather than produce a new table. Dry runs and local development pass
  `create_missing=True`.

Testing against a real table format needs an Iceberg runtime built for the
installed Spark — set `ETL_ENGINE_ICEBERG_PACKAGE` to the matching Maven
coordinate. Those tests skip when it is unset; the write decisions themselves
are covered by fakes either way.
