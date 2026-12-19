# engine/

**The PySpark interpreter** (Spark 3.3.2 through 4.2; see ../README.md, Supported platforms). A single generic application launched as a **Artio Orchestra job**: Artio Orchestra fires it on schedule/calendar/event with the pipeline name, git ref, and run parameters (from the job's additional metadata). It fetches the pipeline JSON from Bitbucket and executes it. No per-pipeline code exists anywhere.

Run lifecycle (spec §6):

1. **fetch** — pull JSON from Bitbucket at ref, record commit SHA
2. **validate** — against `schemas/pipeline.schema.json`, hard-fail on violation; check all declared parameters have Artio Orchestra-supplied values and substitute `${name}` references
3. **plan** — build the dataframe DAG, topo-order it, auto-mark any dataframe referenced more than once for caching
4. **execute** — read sources → keep/drop → transforms → joins → write targets (array; append / overwrite / SCD2 merge / CDC apply per target)
5. **manifest** — emit the run record

**Dry-run mode**: the same lifecycle runs locally on a Spark driver with cloud elements simulated — local catalog/temp paths for target locations, stubbed event emitters, schema-correct empty dataframes for sources. Validates column resolution, SQL parsing, join keys, transforms, and target schemas without infrastructure or data; used as the CI gate on pipeline PRs.

## Local development

Spark 4.2 needs Python 3.10+ and a JDK (the engine runs on Python 3.11+ with Spark 3.3.2+):

```bash
python3.14 -m venv .venv
.venv/bin/python -m pip install "pyspark==4.2.*" "jsonschema>=4" pytest
```

Run the checks from the repository root:

```bash
.venv/bin/python -m pytest
```

`etl_engine.spark_env` finds a JDK (`JAVA_HOME`, `/usr/libexec/java_home`,
Homebrew, `/usr/lib/jvm`) and pins `PYSPARK_PYTHON` to the running interpreter —
Spark otherwise launches workers with whatever `python3` is first on `PATH`,
which on macOS is the system 3.9 and fails inside PySpark. The tests and the
dry-run CLI both use it, so a local session starts the same way either side.
Tests that need a session skip cleanly when no JDK is installed.

Tests that need a real table format are opt-in. No released Iceberg runtime
targets Spark 4.2 yet, but apache/iceberg main at ea73769 contains the compatibility
work. Build its pinned, CI-passing revision outside the repository and load the
shaded runtime before Spark starts:

```bash
JAVA_HOME=/path/to/jdk-21 setup/build-iceberg-spark42.sh /tmp/iceberg-runtime
ETL_ENGINE_ICEBERG_JAR=/tmp/iceberg-runtime/iceberg-spark-runtime-4.2_2.13-fd0d03b.jar \
  .venv/bin/python -m pytest engine/tests/test_targets_append.py engine/tests/test_targets_registry.py
```

The script pins apache/iceberg commit `ea73769d120dc3819d8cfa2253b6dba4bb394886`,
refuses anything else, and writes provenance (commit and the built JAR's
sha256) beside the artifact. The JAR is an unreleased internal build, not an Apache
release. Use `ETL_ENGINE_ICEBERG_PACKAGE` instead once a compatible release is
available; package and local-JAR modes are mutually exclusive.

Dry-run an example against its fixture bundle:

```bash
PYTHONPATH=pyspark/engine/src pyspark/.venv/bin/python -m etl_engine.cli dry-run \
  --file examples/customer_dim_load.pipeline.json \
  --fixtures examples/fixtures/customer_dim_load
```

Scaffold a new fixture bundle directly from a validated pipeline, then add tiny
representative rows or keep the generated empty row files for analysis-only
checks:

```bash
PYTHONPATH=pyspark/engine/src pyspark/.venv/bin/python -m etl_engine.cli scaffold-fixtures \
  --file pipelines/customer.json \
  --output-dir fixtures/customer

PYTHONPATH=pyspark/engine/src pyspark/.venv/bin/python -m etl_engine.cli dry-run \
  --file pipelines/customer.json \
  --fixtures fixtures/customer \
  --master 'local[2]'
```

The scaffold command needs neither Spark nor a network connection. It writes a
schema and empty rows file for every source block and refuses to overwrite
fixtures unless `--force` is explicit. `dry-run` then uses local Spark and the
same validator, planner, transforms, joins, and target analysis as a real run;
source connections and target writes are replaced by fixtures and analysis.

### Post-run skew diagnosis

Enable an uncompressed Spark event log for a run, then analyze it after Spark
has closed the log:

```bash
etl-engine run --file pipelines/customer.json \
  --conf spark.eventLog.enabled=true \
  --conf spark.eventLog.compress=false \
  --conf spark.eventLog.dir=file:///var/log/etl-engine/spark-events \
  --manifest-dir /var/run/etl-engine/manifests

etl-engine skew-report \
  --event-log /var/log/etl-engine/spark-events/eventlog_v2_<application-id>
```

`skew-report --json` emits the contract in `schemas/skew-report.schema.json`.
The analyzer considers only successful task attempts and only stages with at
least four tasks. It flags a slow task at three times the median with at least a
one-second gap, or a shuffle reader at three times the median and at least 64
MiB. Findings include the measured max/median distributions and remediation
hints for partition keys, dominant-key salting, adaptive skew splitting, UDFs,
and external I/O. It is diagnostic: adding executors is not presented as a cure
for uneven partitions.

Most tests run without Spark: the curated-tier registry (the overlay allowlist
applied to Spark's catalog) is generated from a committed catalog snapshot
(`schemas/fixtures/registry/spark-catalog.json`) and pinned as a golden,
`engine/tests/golden/curated-registry.json`, so the check needs no JVM. It is
**not** a shipped registry: the engine reads `schemas/transform-registry.spark.json`
plus the contract's aggregates (`etl_engine.repository.load_default_registry`),
and `schemas/transform-registry.json` is generated from the Go engine. Regenerate
the golden and the snapshot after a Spark upgrade or an overlay change:

```bash
JAVA_HOME=... PYTHONPATH=pyspark/engine/src pyspark/.venv/bin/python -m etl_engine.registry.generate
```

`test_golden_registry_is_reproducible` fails if the golden is stale.

## Commands

### Bounded backfills

`run` can execute an operator-bounded backfill without introducing a separate
execution path. The pipeline must declare two `timestamp` parameters and use
them to constrain its source query to an inclusive start and exclusive end.
Every backfill requires a pricing environment and cost ceiling; validation,
planning, allocation, and cost gating finish before Spark starts.

```bash
etl-engine run --file pipeline.json \
  --parameters-file normal-parameters.json \
  --backfill-start 2026-08-01T00:00:00Z \
  --backfill-end 2026-08-02T00:00:00Z \
  --backfill-start-parameter window_start \
  --backfill-end-parameter window_end \
  --backfill-max-hours 48 \
  --backfill-pricing-file pricing.json \
  --backfill-environment emr-prod \
  --backfill-max-cost 100
```

The engine rejects partial, reversed, offset-free, or oversized intervals and
refuses backfill parameters duplicated in `--parameters-file`. It prints a
stable `backfill-<sha256>` identity derived from the pipeline, resolved commit,
and normalized UTC window. Replaying that identity supplies the same bounds;
CDC targets remain idempotent through sequence deduplication and post-commit
watermarks. Pipelines using append targets must provide their own natural-key
deduplication and should not be described as replay-safe.

The estimate uses the normal source hints/history allocator and therefore
reports its confidence. It is preventive, not a guarantee of the final cloud
bill. Backfills require `--allocate auto` so the estimate cannot be bypassed.

```sh
etl-engine validate --file pipelines/customer.json
etl-engine plan     --file pipelines/customer.json --json
etl-engine scaffold-fixtures --file pipelines/customer.json --output-dir fixtures/customer
etl-engine dry-run  --file pipelines/customer.json --fixtures fixtures/customer
etl-engine skew-report --event-log spark-events/eventlog_v2_<application-id>
etl-engine lineage  --file pipelines/customer.json --connections-file connections.json
etl-engine run      --pipeline pipelines/customer.json --ref main \
                    --parameters-file /run/artio-orchestra/parameters.json \
                    --connections-file /run/secrets/connections.json \
                    --manifest-dir /var/run/etl-engine/manifests \
                    --artio-orchestra-context /run/artio-orchestra/context.json \
                    --evidence-out /var/run/etl-engine/handoff/evidence.json
```

`validate` and `plan` need neither Spark nor network access, which is what lets
them run on every pull request. `run` takes either `--file` (a working copy;
the manifest records `local` as the commit) or `--pipeline` + `--ref`, which
resolves the ref to a SHA once and reads everything at that SHA.

Connections are supplied as a JSON document — `{"connections": {"<name>": {"url":
..., "driver": ..., "properties": {...}}}}` — and belong in a mounted secret.
A pipeline names a connection and never describes one, which is why the
repository holds no credentials.

## Manual Artio Orchestra scheduling and governance

Register `etl-engine run` manually as a Artio Orchestra shell or container job. Artio Orchestra is
the only scheduler: it owns the schedule, dependencies, retry policy, execution
identity, and parameters, while the engine performs exactly one run and exits.
No automatic job registration is required. Mount a non-secret execution context
alongside parameters:

```json
{
  "tenant_id": "xogta",
  "project_id": "finance",
  "dataset_id": "gold.customer_dim",
  "correlation_id": "019-run-correlation",
  "causation_id": "019-dispatch-message",
  "trace_id": "trace-01",
  "environment_id": "onprem-prod",
  "identity_audit_handle": "sha256:identity-audit-record",
  "component_version": "0.1.0",
  "definition_version": "git:abc123",
  "retention_class": "audit-7y",
  "classification": "INTERNAL"
}
```

`--artio-orchestra-context` writes a transport-neutral bundle on both success and failure.
It contains an API-ready run-manifest artifact, a successful dataset version, a
`TRANSFORM` evidence event, and OpenLineage 2.0.2 `START` plus
`COMPLETE`/`FAIL` RunEvents. If `--evidence-out` is omitted, the bundle is
written as `<runId>.artio-orchestra-evidence.json` in `--manifest-dir` (or the working
directory). Context files must not contain endpoint credentials or source
secrets.

A trusted-side handoff registers `artifacts`, `dataset_versions`, and
`evidence_events` with the corresponding Artio Orchestra project governance APIs, then
posts each `openlineage_events` item to
`/projects/{project_id}/governance/openlineage`. This file boundary supports an
isolated execution zone that cannot expose source endpoints or call cloud APIs.

For an OCDS-governed dataset, register its OCDS publication profile and mapping
artifacts in Artio Orchestra before scheduling the job. The engine records transformation
and lineage evidence; it does not claim that arbitrary target rows form a valid
OCDS release or record package.

SCD2 and CDC apply their batch one of two ways (ADR 0004), chosen with
`--merge-strategy`: `merge` issues one `MERGE INTO` — atomic, scales with the
batch, and needs a format with row-level writes — while `rewrite` computes the
table's new state and replaces it, which runs on any format Spark can write and
scales with the table. `--conf KEY=VALUE` passes Spark settings a deployment
needs and a pipeline has no business knowing (a local Hive metastore, executor
sizing, an S3 endpoint).

`lineage` emits OpenLineage. Column-level lineage is **derived, not inferred**:
a declarative pipeline already states where every column comes from, so tracing
an output field back to its source field is a graph walk, available before a run
rather than reconstructed from a query plan afterwards. It needs neither Spark
nor an execution, so it gates a pull request the way `validate` does. A run publishes START and
COMPLETE/FAIL events built from the manifest, to `--lineage-dir`, to
`--lineage-graphql URL`, or both.

Two kinds of duplication are handled deliberately:

- **When.** With `--lineage-state FILE` (and the default
  `--lineage-when new-version`) a run publishes only when the lineage graph
  *changed* — the first production run, and every run after a modification.
  The judgement is a fingerprint of the graph, not of the document: editing a
  description or dragging a canvas node moves no edge and wakes no consumer.
- **What.** The GraphQL emitter sends normalised **edges** with deterministic
  IDs — `hash(job, source field, target field, dependency, transformation)` — so
  a re-send is an upsert rather than a duplicate. A join key reaching an output
  from two inputs is two edges, correctly, however often it is sent. Changing a
  transform is a *different* edge, because overwriting one with the other would
  lose exactly the change anyone would want to see.

Collectors that speak OpenLineage take the events unmodified — the integration
is a URL, not a translation layer:

```sh
--lineage-url http://marquez:5000/api/v1/lineage
--lineage-url http://datahub-gms:8080/openapi/openlineage/api/v1/lineage
```

`--lineage-graphql` is for a house graph store instead, where the mutation name
is whatever that store calls it.

The token comes from `ETL_ENGINE_LINEAGE_TOKEN`, never a flag: a credential on a
command line lands in shell history and process listings. Delivery failure is
reported and never fatal — a collector being down is not a data problem.

`--allocate auto` (the default) sizes the run before the session starts, from
the plan's shape on a first run and from the pipeline's own manifests after
that: how many sources can be read in parallel, how many joins imply a shuffle,
what will be cached, whether an SCD2/CDC target reads the table as well as the
batch, and what recent runs actually took. `--cluster-budget FILE` is a ceiling,
never a target. Every number is printed with the reason it was chosen, and an
explicit `--conf` always wins — an operator overriding the allocator has a
reason it cannot see.

Where more executors would not help, it says so rather than adding them: a JDBC
source without `partitionColumn`/`numPartitions` is read through one connection
however large the cluster is.

Layout:

- `src/etl_engine/` — package root; `main.py` is the entrypoint (`python -m etl_engine.main <command>`)
  - `fetcher/` — Bitbucket fetch + schema validation
  - `interpreter/` — JSON → execution plan (DAG building, cache detection)
  - `sources/` — JDBC/ODBC readers, catalog-table readers for Iceberg/Delta, file readers, Cobrix/EBCDIC
  - `transforms/` — registered Spark SQL function application
  - `targets/` — Iceberg/Delta writers: append, overwrite, SCD2 merge, CDC apply; Polaris & Unity Catalog wiring
  - `metadata/` — schema discovery jobs (the on-demand driver the API service launches)
- `tests/` — golden-file tests: example JSON in → expected plan/dataframe out
