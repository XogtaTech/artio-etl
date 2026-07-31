# engine/

**The PySpark interpreter** (Spark 4.2). A single generic application launched as a **Raaga job**: Raaga fires it on schedule/calendar/event with the pipeline name, git ref, and run parameters (from the job's additional metadata). It fetches the pipeline JSON from Bitbucket and executes it. No per-pipeline code exists anywhere.

Run lifecycle (spec §6):

1. **fetch** — pull JSON from Bitbucket at ref, record commit SHA
2. **validate** — against `schemas/pipeline.schema.json`, hard-fail on violation; check all declared parameters have Raaga-supplied values and substitute `${name}` references
3. **plan** — build the dataframe DAG, topo-order it, auto-mark any dataframe referenced more than once for caching
4. **execute** — read sources → keep/drop → transforms → joins → write targets (array; append / overwrite / SCD2 merge / CDC apply per target)
5. **manifest** — emit the run record

**Dry-run mode**: the same lifecycle runs locally on a Spark driver with cloud elements simulated — local catalog/temp paths for target locations, stubbed event emitters, schema-correct empty dataframes for sources. Validates column resolution, SQL parsing, join keys, transforms, and target schemas without infrastructure or data; used as the CI gate on pipeline PRs.

## Local development

Spark 4.2 needs Python 3.10+ and a JDK. `spark-submit` finds a JDK on its own,
but a session started from Python does not, so `JAVA_HOME` must be exported:

```bash
python3.14 -m venv .venv
.venv/bin/python -m pip install "pyspark==4.2.*" "jsonschema>=4" pytest
export JAVA_HOME=$(/opt/homebrew/bin/brew --prefix openjdk@21)/libexec/openjdk.jdk/Contents/Home
```

Run the checks from the repository root:

```bash
.venv/bin/python -m pytest              # no Spark needed
JAVA_HOME=... .venv/bin/python -m pytest -k live   # also exercises a real session
```

Most tests run without Spark: the transform registry is generated from a
committed catalog snapshot (`schemas/fixtures/registry/spark-catalog.json`), so
the golden check needs no JVM. Regenerate the registry and that snapshot after a
Spark upgrade or an overlay change:

```bash
JAVA_HOME=... PYTHONPATH=engine/src .venv/bin/python -m etl_engine.registry.generate
```

`test_golden_registry_is_reproducible` fails if the committed registry is stale.

Layout:

- `src/etl_engine/` — package root; `main.py` is the entrypoint (`python -m etl_engine.main --pipeline <name> --ref <git-ref>`)
  - `fetcher/` — Bitbucket fetch + schema validation
  - `interpreter/` — JSON → execution plan (DAG building, cache detection)
  - `sources/` — JDBC/ODBC readers, file readers, Cobrix/EBCDIC
  - `transforms/` — registered Spark SQL function application
  - `targets/` — Iceberg/Delta writers: append, overwrite, SCD2 merge, CDC apply; Polaris & Unity Catalog wiring
  - `metadata/` — schema discovery jobs (the on-demand driver the API service launches)
- `tests/` — golden-file tests: example JSON in → expected plan/dataframe out
