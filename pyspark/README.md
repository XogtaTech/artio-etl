# pyspark/ — the PySpark engine

The reference engine for the pipeline document: a generic **PySpark** interpreter
(Spark 3.5.4 through 4.2) that reads the same JSON document `artio-etl` runs, with no
per-pipeline code. It was a separate repository (`etl-engine`) until
commit `0203da0`, brought in here as a subtree so that **one repository holds one
schema and the same document runs on both engines**. The README at the
repository root has the picture ("Two engines, one document").

```
 UI (design)  ──save──▶  Bitbucket (JSON, source of truth)  ──fetch──▶  Engine (execute)
                                                                        artio-etl  |  pyspark/engine
```

## Supported platforms

The floor is the Spark of Cloudera Base on premises 7.3.1 SP3 (build
7.3.1.500 or later); CI runs the engine's tests, with the Iceberg Spark
runtime, on each row:

| Spark | Python | Java | Iceberg runtime | Cloudera Base on premises |
|---|---|---|---|---|
| 3.5.4 | 3.11 | 17 | 1.5.2 | 7.3.1 SP3 (the floor) |
| 3.5.8 | 3.11 | 17 | 1.10.1 | 7.3.5.0 |
| 4.2 | 3.12 | 17 | source build (nightly `live` job) | (newest supported) |

On Spark 3.5 a document may use only the functions Spark 3.5 has: `listagg`
arrives in 4.0, and a document naming it fails analysis there.
`etl_engine/compat.py` supplies the three PySpark 4.0 calls the engine makes
(`timestamp_add`, `timestamp_diff`, `Column.try_cast`) from the same Catalyst
expressions on 3.5. The engine has no Python UDFs.

Not supported: Spark 3.4 and older, which is every Spark of CDP 7.1.9 and of
7.3.1 before SP3; upgrade the cluster to 7.3.1 SP3 or later. Python other than
3.11 on the cluster, Java other than 17, and Spark 2 are not supported.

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

## Contract 1.6 to 1.13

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
| 1.12 | column `reveal` | implemented: see [Authorised reads](#authorised-reads-reveal) |
| 1.13 | target `deliver` | **refused** `DELIVERY_REQUIRES_GO_ENGINE`: deliveries to a database, file or Kafka topic run on the Go engine (`artio-etl run`, [docs/DELIVER.md](../docs/DELIVER.md)) |

A generator and a window function in one block are refused on both engines
(`GENERATOR_WITH_WINDOW`).

## Authorised reads (reveal)

A column whose value was protected on the way out (a card number tokenised by
Artio Custody, an identity sealed by Artio Keyring) can be read back in clear by
a pipeline that holds a grant for it. The grant, the purpose check and the audit
are the vault's; the design is
[artio-ingest ADR 0004](https://github.com/xogtatech/artio-ingest/blob/main/docs/adr/0004-the-reverse-path.md).

```json
{ "name": "card_number", "type": "string", "keep": true,
  "reveal": { "protection": "vault-token", "purpose": "chargeback", "class": "pci" } }
{ "name": "email", "type": "string", "keep": true,
  "reveal": { "protection": "encrypt", "purpose": "chargeback", "class": "pii",
              "subjectColumn": "customer_id", "subjectType": "customer" } }
```

- **Where.** The column is replaced right after the block is read, before its
  transforms, joins and targets, so everything downstream sees the clear value,
  as on the Go engine. A block `filters` entry that names a revealed column is
  refused (`REVEAL_INVALID`): it runs at the source, on the protected value.
- **What is sent.** `purpose`, `class`, `column` (default `<source table>.<name>`,
  or `<block>.<name>` when the source has no table), the run id as `query_id`,
  and the values. For `encrypt`, each value goes with its subject,
  `<subjectType>:<subjectColumn value>`, the form the extract sealed it under.
  Nulls and empty strings are not sent and stay as they are; values are
  deduplicated per batch.
- **Environment, not document.** `ARTIO_VAULT_URI` (Custody's gateway),
  `ARTIO_KEYRING_URI`, and `ARTIO_REVEAL_TOKEN_FILE`, the workload identity
  token the vault grants against, read for every request. Optional:
  `ARTIO_REVEAL_CA_FILE`, `ARTIO_REVEAL_CLIENT_CERT`/`_KEY` for mutual TLS,
  `ARTIO_REVEAL_BATCH` (values per request, 4,096), `ARTIO_REVEAL_TIMEOUT`
  (seconds, 60). Requests in flight are Spark's tasks, one per partition. A
  vault is reached over `https://`, certificate and name verified. Plain
  `http://` is refused, except to a loopback address (`localhost`,
  `127.0.0.0/8`, `::1`, named literally) with `ARTIO_ALLOW_LOOPBACK_HTTP=1`
  for a development or test vault on the same host, which prints a warning.
  Nothing permits `http://` to any other host.
- **Proxies.** The jar applies the estate's one proxy rule (artio-ingest's
  `docs/PROXY.md`, and every case of `testdata/proxy-conformance.json` for the
  JVM) to its own client, through a `ProxySelector`: `HTTPS_PROXY` (or
  `https_proxy`, or `spark.artio.reveal.httpsProxy`), `HTTP_PROXY` (or
  `http_proxy`) and `NO_PROXY` (or `no_proxy`, or `spark.artio.reveal.noProxy`).
  They are read on the driver, carried in the plan and applied on each
  executor, so an executor needs none of the variables. The JVM's system
  properties are not changed, so no other client in the JVM is affected. An
  explicit `-Dhttps.proxyHost` or `-Dhttp.proxyHost` given to the JVM wins
  over the variables (the JVM's own selector and `http.nonProxyHosts` decide,
  the always-direct destinations stay direct), and each `-D` value that
  disagrees with a variable is warned. `NO_PROXY` takes names (`.name` and
  `*.name` for subdomains only), addresses, CIDR ranges of any length and
  `:port`. Loopback, link-local and metadata addresses and the in-cluster
  Kubernetes API are always direct. A malformed value, a malformed `NO_PROXY`
  entry, both spellings set to different values, or a proxy scheme other than
  `http` (in either variable) is refused naming the variable. A missing port is
  80. The proxy is warned once per JVM on stderr. TLS is end to end through the
  proxy's `CONNECT` tunnel and verified against the vault's name. The JDK client sends no proxy credentials
  taken from a URL: the user and password of `HTTPS_PROXY` are dropped (never
  logged or carried in the plan), so a proxy that requires them answers 407
  and the reveal fails closed; give such a JVM its credentials through the
  JDK's own proxy authentication.
- **Fails closed.** A refusal (401, 403, 410, 422) fails the run with
  `REVEAL_REFUSED`. A vault that cannot be reached, another error status
  or an answer of the wrong length fails it with `REVEAL_FAILED`. These are
  the Go engine's codes. The message names the status and the vault's
  reason, never a value.
  429, 502, 503, 504 and connection errors are retried, at most four attempts
  inside 90 seconds. A protected value is never written as though it were clear.
- **Egress.** Every target on this engine is a lake table, and a table may
  receive a revealed column, or any column computed from one, only when its
  catalog's entry in the catalogs file says `"egress": "permitted"` (a quality
  gate's dead letter is held to its own catalog). Anything else, an entry that
  says nothing, a catalog the file does not hold, or no `--catalogs-file`, is
  protected, and `validate` and `run` refuse the document with
  `EGRESS_REFUSED` before a Spark session is built, so before any vault is
  asked. `--egress protected` (or `ARTIO_EGRESS=protected`) holds every table
  to protected; it can only tighten. A protected table is refused, too, when a
  revealed column decides which rows it receives, how many or in what order
  (a filter, `having`, a join key, a grouping key, a `distinct` aggregate, a
  window's partition or order, a generator, a quality rule that is not
  `warn`, a `rowCount` guard on a node one of those decided), naming the
  column and the position. The rule, the message and the shared case
  list are the Go engine's ([docs/REVEAL.md](../docs/REVEAL.md#egress)).
  `egress` is not passed to Spark as a catalog setting.
- **Dry runs reveal nothing.** A dry run calls no vault; the column keeps its
  protected fixture value.
- **On the JVM.** The reveal runs in the Artio reveal jar (`jvm/reveal`,
  `artio-reveal-spark_<scala>.jar`), not in Python. An extension lifts each
  reveal out of its projection at analysis. A batching operator then sends a
  partition's values, `ARTIO_REVEAL_BATCH` at a time, through the jar's HTTP
  client. No Python worker is involved, and no value is
  serialised to Python on the way. A task Spark retries is a second request,
  and the vault's audit shows it. So is the sampling pass Spark makes for an
  `ORDER BY` over the revealed rows.

The engine loads the jar and the extension into every session it builds. It
uses `ETL_ENGINE_REVEAL_JAR`, or else the jar `jvm/reveal/build.sh` wrote for
the installed Spark's Scala (`ci/check.sh` builds it before the tests). A
document that reveals on a session without the jar fails with
`REVEAL_FAILED`.

### The jar

```sh
jvm/reveal/build.sh "$SPARK_HOME/jars"     # -> jvm/reveal/target/artio-reveal-spark_<scala>.jar
```

It compiles with the Scala compiler the Spark distribution already carries, so
nothing is downloaded. There are two builds:
- **Scala 2.12, for Spark 3.5.** Scala 2.12 writes Java 8 class files, as
  every Spark 3 jar does, and they run on Java 17.
- **Scala 2.13, for Spark 4.** Written as Java 17 class files.

The jar uses only Spark, its Scala, the JDK's HTTP client and the Jackson that
Spark ships.

**The platform floor** is Cloudera Base 7.3.1 SP3: Spark 3.5.4, Python 3.11
and JDK 17. Older Spark lines are not supported; upgrade to the floor. The
`pyspark-floor` CI job builds the Scala 2.12 jar for its Spark and runs the
engine's reveal tests through it. The `reveal-floor` job builds the jar
against Spark 3.5.4 and runs it on 3.5.4 and 3.5.8 (the newest, 7.3.5) under
Python 3.11 and Java 17. It runs `tests/test_reveal_floor.py` against a fake
vault, then `ci/reveal-e2e.sh` end to end against Artio Custody and Artio
Keyring built from source.

### From Spark SQL

```sql
artio_detokenize(token, purpose, column)               -- class is pci
artio_decrypt(value, subject, purpose, column, class)  -- subject is '<type>:<id>'
```

Purpose, column and class are constant strings: they are what the vault's
grant is checked against. A session gets the functions in one of two ways:

- **Configured** (cluster, `spark-submit`, a Databricks cluster's Spark
  config):
  ```
  spark.jars            .../artio-reveal-spark_2.12.jar
  spark.sql.extensions  com.xogtatech.artio.reveal.RevealExtensions
  spark.artio.reveal.custodyUri  https://custody-gateway.example
  spark.artio.reveal.keyringUri  https://keyring.example
  spark.artio.reveal.tokenFile   /var/run/secrets/artio/token
  ```
  Then `spark-sql`, a notebook or a BI connection calls the functions by name.
- **At run time**, on a session whose classpath has the jar:
  ```python
  from etl_engine.reveal.spark import register
  register(spark)   # or register(spark, custody_uri=..., keyring_uri=..., token_file=...)
  spark.sql("""
    SELECT txn_id,
           artio_detokenize(card_number, 'chargeback', 'raw.card_txn.card_number') AS pan,
           artio_decrypt(email, concat('customer:', customer_id), 'chargeback',
                         'raw.customer.email', 'pii') AS email
    FROM raw.card_txn
  """)
  ```
  Without the extension, Spark folds a projection over inline local data
  (`VALUES`, a small local DataFrame) before the run-time hook sees it, so
  such a query reveals one value per request. Configure the extension for
  production.

Settings come from `register`'s arguments, else the Spark conf
(`spark.artio.reveal.custodyUri`, `.keyringUri`, `.tokenFile`, `.queryId`,
`.batch`, `.timeout`, `.caFile`, `.clientCert`, `.clientKey`,
`.allowLoopbackHttp`), else the environment above. They are read where the plan
is made and travel inside it. The query id recorded on the vault's audit
defaults to the Spark application id. The token is read on the executor for
every request, so its path must resolve there: local mode, or a token the
platform projects onto every node. No vault credential goes in the notebook.

The functions are per session and are never in the transform registry: the
generator refuses every `artio_` name, so a pipeline document cannot call a
vault except through `reveal`, which the egress rule above covers. Where the
result of Spark SQL a user runs in their own session is written is outside
Artio's boundary, and Artio does not check it; the vault's grant and audit
apply to every value the functions reveal.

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

### Governance evidence

The Artio Orchestra evidence file (`--artio-orchestra-context`,
`--governance-evidence`) is written with types defined in this repository
(`etl_engine/governance_contract.py`): the context the Orchestra agent writes
and the 1.x bundle Orchestra's importer reads. No package from an index is
involved, and `engine/tests/test_governance_optional.py` checks that a module
named `xogtatech_governance` on the path is never imported.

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
