# pyspark/ — the PySpark engine

The reference engine for the pipeline document: a generic **PySpark** interpreter
(Spark 3.3.2 through 4.2) that reads the same JSON document `artio-etl` runs, with no
per-pipeline code. It was a separate repository (`etl-engine`) until
commit `0203da0`, brought in here as a subtree so that **one repository holds one
schema and the same document runs on both engines**. The README at the
repository root has the picture ("Two engines, one document").

```
 UI (design)  ──save──▶  Bitbucket (JSON, source of truth)  ──fetch──▶  Engine (execute)
                                                                        artio-etl  |  pyspark/engine
```

## Supported platforms

The floor is what Cloudera Runtime 7.1.9 (CDP Private Cloud Base) ships; CI runs
the engine's tests, with the Iceberg Spark runtime, on each row:

| Spark | Python | Java | Iceberg runtime | Cloudera Runtime 7.1.9 |
|---|---|---|---|---|
| 3.3.2 | 3.11 | 17 | 1.3.0 | SP2 to CHF3 |
| 3.5 | 3.11 | 17 | 1.4 | SP2 CHF4 and later |
| 4.2 | 3.12 | 17 | source build (nightly `live` job) | (newest supported) |

On Spark 3.3 and 3.5 a document may use only the functions that Spark has:
`median` and `any_value` arrive in 3.4 and `listagg` in 4.0, and a document
naming one fails analysis there. `etl_engine/compat.py` supplies the newer
calls the engine itself makes (`call_function`, `array_compact`,
`timestamp_add`/`timestamp_diff`, `Column.try_cast`), and builds local rows
(dry-run fixtures, CDC key sets) on the JVM where Spark 3.3's cloudpickle cannot
ship a Python 3.11 function. The engine has no Python UDFs. Python older than
3.11, Java older than 17 and Spark 2.4 are not supported.

## Repository map

| Area | What it is |
|---|---|
| [`engine/`](engine/) | PySpark interpreter: fetch, validate, plan, execute (`src/etl_engine`, `tests`) |
| [`setup/`](setup/) | Spark 4.2 and Iceberg build scripts, `doctor.py`, installer, Docker (see its README for what is and is not ported) |
| [`../docs/pyspark/`](../docs/pyspark/) | The engine's design documents: SPEC, IMPLEMENTATION_BLUEPRINT, COST_CONTROLS, ADRs 0001-0008 |
| [`../schemas/`](../schemas/) | **The** pipeline schema and registries, shared with `artio-etl` and the UI. There is no copy under `pyspark/` |
| [`../examples/`](../examples/) | The sample documents and their dry-run fixtures, shared likewise |
| [`../scripts/engine_diff.py`](../scripts/engine_diff.py) | Runs a document through both engines and compares the tables row for row |

`ui/` and `services/` that came in with the subtree were older copies of the
repository's own and were deleted; the history is in git.

## What it reads

* **Schema:** `schemas/pipeline.schema.json`, versions **1.0 to 1.11**. Versions
  compare as numbers (`1.11` is newer than `1.10`, which is newer than `1.9`). `etl_engine/repository.py`
  is the one place that knows where the schema and registries are
  (`ETL_ENGINE_SCHEMAS` overrides the directory for a container).
* **Registry:** `schemas/transform-registry.spark.json` (Spark's own function
  catalog) plus the contract's aggregate vocabulary from
  `schemas/transform-registry.json` and the dozen functions the contract lists that
  Spark runs and the catalog harvest omitted (`load_default_registry`). The
  other registry, `transform-registry.json`, is generated from the Go engine's
  function table and is what the editor offers; a document that passes it runs on
  both engines. A document that uses a Spark function outside it runs here only.
  What this engine leaves out on purpose (nondeterministic and session-dependent
  functions, anything that takes a lambda) is explained in ADR 0002.

## Contract 1.6 to 1.11

| Version | Feature | Here |
|---|---|---|
| 1.6 | scd2 `deletedFlag`, `deletes: none` | implemented: the column is written `false` on every version; cdc `deleteMode: soft` sets `is_deleted` |
| 1.6 | scd2 `deletes: operation` | implemented: closes the open version at the delete's `effectiveFrom`, sets `deletedFlag`, opens nothing (the differential compares it with artio-etl) |
| 1.6 | scd2 `deletes: absence` | **refused** `SCD2_DELETES_UNSUPPORTED` |
| 1.6 | `transform.window` (ranking, navigation, ntile, sum/avg/count/min/max OVER) | implemented, Spark's null ordering and default frames |
| 1.7 | block `generator` (explode, posexplode, inline, `_outer`) | implemented; generated columns last, `as`, `dropInput`, filters on a generated column after the expansion |
| 1.7 | block `filters`, `limit` | implemented; the limit counts generated rows when there is a generator |
| 1.7 | aggregate `args`, `distinct`, the 13 new aggregates | implemented |
| 1.7 | aggregate `withinGroup` | **refused** `WITHIN_GROUP_UNSUPPORTED` |
| 1.7 | overwrite `overwriteFilter` | implemented (`DataFrameWriterV2.overwrite`) |
| 1.8 | target `guarantees` | implemented: `replayable`, `no-delete-files` from the load; `exact-numbers` from the schema, before the first write |
| 1.9 | `cdc` source | **refused** `CDC_REQUIRES_SERVE`: a cdc block runs under `artio-etl serve`, not on Spark |
| 1.10 | target `maintenance` | **refused** `MAINTENANCE_NEEDS_CDC` (or with its stream, `CDC_REQUIRES_SERVE`); maintain Iceberg tables with Iceberg's procedures |
| 1.11 | block `preserveOrder` | accepted, no effect: Spark does not keep input order through a window in either setting |

A generator and a window function in one block are refused on both engines
(`GENERATOR_WITH_WINDOW`).

## Key decisions

- Every canvas block is a named dataframe; any dataframe used more than once is cached.
- Design metadata is JSON, validated on both sides against the shared schema.
- Schema discovery is backend-driven: Cobrix for copybooks/EBCDIC, JDBC/ODBC, via an on-demand Spark driver.
- Targets: Iceberg/Delta; CDC Iceberg-first; Polaris and Unity Catalog; SCD2 merge built in.
- No secrets in pipeline JSON: connections are named references resolved by the engine.
- Artio Orchestra orchestrates: run parameters arrive as additional metadata (`${name}`).

Start with [`../docs/pyspark/SPEC.md`](../docs/pyspark/SPEC.md); implement from
[`../docs/pyspark/IMPLEMENTATION_BLUEPRINT.md`](../docs/pyspark/IMPLEMENTATION_BLUEPRINT.md).

## Local development

The tests run from this directory. The environment is a dedicated venv with the
Homebrew (or any local) Spark on `PYTHONPATH` rather than a pip-installed
`pyspark`, so the engine is tested against the Spark you actually run:

```sh
python3 -m venv pyspark/.venv
pyspark/.venv/bin/pip install pytest jsonschema requests
# make the local Spark importable: a .pth in the venv's site-packages
P=/opt/homebrew/opt/apache-spark/libexec/python
printf '%s\n%s\n' "$P" "$(ls $P/lib/py4j-*-src.zip | head -1)" \
  > pyspark/.venv/lib/python3*/site-packages/local-spark.pth
export JAVA_HOME=/opt/homebrew/opt/openjdk@17
cd pyspark && .venv/bin/python -m pytest
```

(`pip install pyspark==4.2.*` works too.) `ci/check.sh` runs these tests and the
differential run when the venv and a JDK are present.

### Governance bindings

`xogtatech-governance-bindings==1.1.0` (the Artio Orchestra evidence file, `--artio-orchestra-context`)
is a private package that is on no index and was on no machine this was
integrated on. It is an optional extra (`pip install .[governance]`); without it
the engine runs everything else, `etl_engine.governance` raises
`GovernanceUnavailable` naming the package when evidence is asked for, and
`engine/tests/test_governance.py` skips with that reason. Nothing stands in for
its types: the evidence file is Artio Orchestra's contract, not ours to guess.

## Differential testing

```sh
pyspark/.venv/bin/python scripts/engine_diff.py
```

runs 20 documents (16 generated shapes and the 4 shared `examples/`) through
`artio-etl run` and through this engine and compares the output tables row for
row; with the Iceberg Spark 4.2 runtime it also runs 6 multi-batch merge
scenarios. See the script's docstring and
`scripts/engine_diff_known.json` for what is compared and what is listed.


## Iceberg runtime for Spark 4.2

No Iceberg release carries a Spark 4.2 module yet. `setup/build-iceberg-spark42.sh DIR`
builds it from the pinned apache/iceberg main commit (JDK 17 or 21; about 15 minutes) and
records the commit and the jar's sha256 beside it. Put or build the jar in `pyspark/.jars/` (git-ignored), or point
`ETL_ENGINE_ICEBERG_JAR` at it: the session then loads it with the Iceberg SQL extensions
and the catalogs file's hadoop catalogs. `scripts/engine_diff.py` and the pyspark step of
`ci/check.sh` use it from either place; without it the differential falls back to
Parquet stand-ins and skips the merge scenarios.
