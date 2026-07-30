# ui · panels/

Detail panels that open from canvas elements, styled per the house form conventions (small-caps labels, rounded inputs, grouped selects):

- **Column panel** (block expand): one row per column — `col | type | keep/drop checkbox | transform`. Names/types are read-only, resolved via the API's schema discovery; keep/drop and transform are editable. Transform picker is a grouped select fed by `schemas/transform-registry.json`; argument inputs enforce the registry's per-argument constraints (type, allowed values, ranges) at design time.
- **Source panel**: connection picker, table/SQL mode toggle, file path + layout (copybook / file layout / extracted).
- **Join panel**: join type, join-using keys, filters.
- **Target panel**: opens when a block is marked as a target load — **any dataframe block can be one**, not just terminal blocks. Asks for: load type (append/overwrite/SCD2/CDC), keys, tracked dimensions, effective-date field, and destination (format Iceberg/Delta, catalog, table). Each marked block becomes an entry in the JSON's `targets` array.
