# engine/

**The PySpark interpreter** (Spark 4.2). A single generic application launched as a **Raaga job**: Raaga fires it on schedule/calendar/event with the pipeline name, git ref, and run parameters (from the job's additional metadata). It fetches the pipeline JSON from Bitbucket and executes it. No per-pipeline code exists anywhere.

Run lifecycle (spec §6):

1. **fetch** — pull JSON from Bitbucket at ref, record commit SHA
2. **validate** — against `schemas/pipeline.schema.json`, hard-fail on violation; check all declared parameters have Raaga-supplied values and substitute `${name}` references
3. **plan** — build the dataframe DAG, topo-order it, auto-mark any dataframe referenced more than once for caching
4. **execute** — read sources → keep/drop → transforms → joins → write targets (array; append / overwrite / SCD2 merge / CDC apply per target)
5. **manifest** — emit the run record

**Dry-run mode**: the same lifecycle runs locally on a Spark driver with cloud elements simulated — local catalog/temp paths for target locations, stubbed event emitters, schema-correct empty dataframes for sources. Validates column resolution, SQL parsing, join keys, transforms, and target schemas without infrastructure or data; used as the CI gate on pipeline PRs.

Layout:

- `src/etl_engine/` — package root; `main.py` is the entrypoint (`python -m etl_engine.main --pipeline <name> --ref <git-ref>`)
  - `fetcher/` — Bitbucket fetch + schema validation
  - `interpreter/` — JSON → execution plan (DAG building, cache detection)
  - `sources/` — JDBC/ODBC readers, file readers, Cobrix/EBCDIC
  - `transforms/` — registered Spark SQL function application
  - `targets/` — Iceberg/Delta writers: append, overwrite, SCD2 merge, CDC apply; Polaris & Unity Catalog wiring
  - `metadata/` — schema discovery jobs (the on-demand driver the API service launches)
- `tests/` — golden-file tests: example JSON in → expected plan/dataframe out
