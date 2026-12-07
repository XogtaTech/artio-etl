# Artio ETL Engine

`artio-etl` — a second execution engine for the xogtatech pipeline contract, in
pure Go, with no JVM.

It is **not** a replacement for the PySpark engine (which lives in this
repository, in [`pyspark/`](pyspark/)). Both read the same pipeline document; they differ only in how they execute it. The
PySpark engine remains the reference implementation, and it owns
governed-table writes and CDC at cluster scale; this engine follows change
logs on one box (see [Change data capture](#change-data-capture)).

Where the two have diverged, this file says so rather than implying parity.
Quality gates and SCD2 are implemented here, and the historized merge below
goes further than the other engine in one respect: it soft-deletes, where
`cdc.py` always hard-deletes.

## Why a second engine

The PySpark engine pays a fixed cost before it reads a single row: a JVM, a
Spark session, and — on a cluster — container allocation. Measured on this
machine, locally, with no cluster involved:

| | cost before any row is read |
|---|---|
| `validate` (no Spark) | 0.12 s |
| PySpark session + first action | **3.88 s** |
| Go engine, whole run against live Postgres | **0.021 s** |

For the batch sizes much of this platform actually moves, that fixed cost is the
run. This engine exists to find out how much of the contract can be executed
without paying it.

## What works today

Verified against the live e2e fixtures (`~/Desktop/xogtatech-e2e`), reading the
same pipeline documents the PySpark engine runs:

- **All eight join types**, reproducing the answer key in the manual testing
  guide §3 — inner 3, left 5, right 5, full 7, semi 3, anti 2, cross 25,
  passthrough 3.
- **SQL null semantics**: a null key never matches, which is why an inner join
  drops the null-customer order and an anti join keeps it. Outer joins pad with
  typed nulls.
- **Transforms**: **328 functions** (312 scalar, `transforms.Names()`, and 16
  window functions, `transforms.WindowNames()`) — string, math, datetime,
  hash (bit-exact keyed hashing), bitwise, conditional, JSON extraction and
  rendering (`to_json` over structs, arrays and maps) and Avro codecs. 270 of
  them are checked against Spark by a differential harness rather than
  against a reading of the docs: 254 scalar functions in
  `testdata/conformance/cases.json`, and the 16 window functions against
  `internal/transforms/testdata/window_spark_oracle.json`. The other 58 —
  the array, map and higher-order forms, the Avro and JSON codecs, the clock
  and UUID functions and a few aliases — are covered by unit tests only.
  Nulls propagate, arguments are tagged literal or column, and function calls
  are usable inside filter expressions. See `docs/PARITY.md`.
- **Sources**: native connections to Postgres, MySQL, ClickHouse, Trino/Presto,
  SQL Server / Azure Synapse / Fabric, Oracle, Snowflake and Databricks — each dialect's
  own URL scheme (`clickhouse://`, `snowflake://`, …), with a leading `jdbc:`
  stripped for documents written against the other engine. The projection is
  pushed into the database; partitioned reads split one table across
  connections on Postgres. An EBCDIC file is a source too: `kind: file` with a
  copybook `layout` is decoded in process through `artio-decode` (fixed, RDW
  and BDW framing; the code page and framing come from `source.options` under
  Cobrix's names), so a mainframe document runs in one stage with no
  intermediate Parquet. A record that does not decode fails the run naming its
  number; the document cannot ask to skip it (`on_record_error` is refused, as
  the PySpark engine refuses it), but `artio-etl run --skip-bad-records N`
  (and/or `--skip-bad-fraction F`) drops and counts up to that many, as
  `skippedRecords` on the result. The connection is a directory (`file://` URL or path).
- **Targets**: landed CSV/JSONL files plus a run manifest.
- **Casting**: `cast(x, 'type')` and `try_cast`, over string, boolean/bool,
  int/integer, bigint/long, double, float, decimal, date and timestamp.
  **This engine's `cast` answers null on input it cannot read; it has no
  raising mode.** Spark 4 runs ANSI on by default, where `cast('abc' as int)`
  is an error and only `try_cast` tolerates it — so the two are the same
  function here, and a document written either way runs the same.
  `docs/PARITY.md` §10.
- **Aggregation**: `groupBy`/`aggregates`/`having` (ADR 0008) with 41
  aggregate functions including median, mode, first/last, any_value,
  max_by/min_by, count_if, listagg, try_sum/try_avg, corr/covar, bit and
  boolean families, skewness/kurtosis, approx_count_distinct, the collectors
  and `percentile_approx`, plus `DISTINCT` (`distinct: true`) — swept against
  Spark 4.2 (`docs/PARITY.md` §8). `sum` of an integer column is an exact
  integer and raises ARITHMETIC_OVERFLOW past int64, as Spark does in ANSI mode.
  `percentile_approx` is a port of Spark's `QuantileSummaries`, the
  Greenwald-Khanna sketch, rather than an exact quantile: at the default
  accuracy of 10000 it answers exactly for ordinary column sizes, and at low
  accuracies it agrees with Spark value for value where a differently-merging
  sketch would not. Aggregates may now carry arguments, which is what that
  percentage and accuracy ride on.
  `collect_list` matches Spark exactly, nulls dropped and duplicates kept in
  input order, and a group whose every value was null collects `[]` rather than
  NULL. **`collect_set` diverges in element order, deliberately.** Spark
  collects into an `OpenHashSet` and returns bucket order — `[500,3,71,12]`
  comes back as `[3,500,71,12]`, which is neither sorted nor insertion order
  and moves with partitioning and Spark version. This engine returns first-seen
  order, because a rerun of the same input that produces a different file is a
  rerun no diff can be read against. Neither engine promises an order, so the
  conformance harness compares that column as the set it is.
- **Window functions**: `row_number`, `rank`, `dense_rank`, `percent_rank`,
  `cume_dist`, `ntile`, `lag`, `lead`, `nth_value`, `first_value`, `last_value`
  over declared partition/order clauses, and the aggregates `sum`, `avg`,
  `count`, `min`, `max`. `first_value`, `last_value` and `nth_value` take an
  optional `ignoreNulls`.
  **The value family and the aggregates answer over Spark's default frame**:
  with an `orderBy`, `range between unbounded preceding and current row` (so
  `last_value` is the last peer's value, and a running `sum` gives tied rows
  one shared total); the aggregates with no `orderBy` answer over the whole
  partition. The contract cannot declare another frame. The other window
  functions require an `orderBy`, because without one "first" means whatever
  order the rows happened to arrive in. `docs/PARITY.md` §9. Checked against
  Spark by `scripts/spark_window_eval.py` (2,160 case-answers).
- **Plan rewriting**, following Catalyst where it is provable: conjunct
  splitting routes each part of a compound filter to the scan that owns its
  columns; a filter on a join key infers its twin on the far side; and a null
  equi-join key, which can match nothing, becomes an `IS NOT NULL` pushed into
  the sources whose unmatched rows cannot reach the output. Which sides those
  are is **not** the set a filter may push to — for a left join it is the
  opposite one — so it is its own table, measured against Spark 4.2 per join
  type. `docs/PARITY.md` §13.
- **Filter simplification**: NOT driven to the leaves, so a negated filter
  reaches the source's `WHERE` instead of being evaluated after the transfer;
  and unsatisfiable conjunctions reported without reading a row. Safe under
  three-valued logic for two reasons, both measured: De Morgan and operator
  negation answer UNKNOWN on both sides for a null, and a filter keeps a row
  only on TRUE, so FALSE and UNKNOWN are the same to it. `docs/PARITY.md` §14.
- **Contract versions 1.0 through 1.7**, all read. What the engine cannot
  honour is refused by feature and by name rather than by version — an scd2
  load stops the run naming scd2 — which is why reading the whole ladder is
  safe. `limit` and aggregate arguments declare 1.7. `docs/PARITY.md` §16.
- **`limit` on a block**, pushed into the source read — a trailing `LIMIT` for
  six dialects, `TOP (n)` for SQL Server — and enforced over the batch stream
  as well, so the cap holds for Iceberg and for `mode: "sql"`, whose query is
  never rewritten. A limited read is never partitioned: N readers each capped
  at the limit would return N times it. `docs/PARITY.md` §15.
- **`when` guards** on blocks, joins and targets; a skipped target leaves no
  lineage edge.
- **Quality gates**: six column rule kinds, row predicates, tolerance, and a
  dead-letter that appends, as landed files or, declared `format: iceberg`
  with a `catalog`, as an Iceberg table created from the rejected rows'
  schema with the `_dq_*` evidence columns.
- **Iceberg catalogs**: `hadoop`, `rest`, `glue`, `biglake` and `hive`, each carrying its own
  properties, so a warehouse on `s3://`, `gs://` or `abfss://` is reachable —
  a hadoop catalog is local-filesystem only by construction. REST covers
  Polaris, BigLake, Unity Catalog and any other Iceberg REST catalog, and `polaris`
  and `unity` are accepted as aliases of `rest` (they open exactly as `rest`;
  which name maps to which protocol is `artio-catalog`'s, shared with the
  loader rather than copied from it). A Databricks Unity
  Catalog managed table is written as well as read: `unity` opens with the
  client's `schema.name-mapping.default` write turned off, because Unity
  refuses any request carrying that property — on table creation and on
  commit alike — and the files the client writes carry the table's Iceberg
  field ids anyway, which is what names their columns instead. The data files
  follow the table's `write.data.path` where it declares one, which for a
  managed table is not the directory its location names.
  **Microsoft Fabric / OneLake** needs no kind of its own: its table API is a
  spec Iceberg REST catalog at
  `https://onelake.table.fabric.microsoft.com/iceberg`, opened as `rest` with
  the Entra OAuth properties Unity already uses — `rest.authorization-url` at
  the tenant's `/oauth2/v2.0/token`, a client credential, and
  `scope: https://storage.azure.com/.default`. Its `warehouse` is
  `<workspaceID>/<dataItemID>` (or the friendly `MyWorkspace/MyItem.Lakehouse`),
  which goes to `/v1/config` and comes back as the prefix for every later call.
  Files live under `abfss://…@onelake.dfs.fabric.microsoft.com/…`, which the
  ADLS file layer already reaches.
  It is **read-only, and says so itself**: the `endpoints` list its
  `/v1/config` returns carries only `GET` and `HEAD`, and Fabric's own
  documentation states metadata writes are not supported. Declaring such a
  catalog `readwrite` is refused when it is opened rather than at the first
  commit, quoting the list back. The tables are Delta
  underneath with Iceberg metadata generated from them — every table it hands
  back carries an `XTABLE_METADATA` property naming `sourceTableFormat: DELTA`
  — so this is the UniForm case exactly, and `access` stays `read`.
  `hive` is a Hive Metastore over Thrift — the one catalog here that is not a
  cloud service, and the one a bank is most likely to already run. The
  metastore records where a table's metadata lives and nothing more, so the
  warehouse can be any filesystem the engine can reach, **`hdfs://` included**:
  the fork carries an HDFS FileIO that upstream does not have, since a
  metastore's warehouse is usually not an object store at all. It speaks to a
  cluster with simple authentication; Kerberos and encryption zones are not
  wired up. `deploy/hive-test` brings a metastore up and the live tests write
  a table through it, over a local warehouse and over HDFS.
  `biglake` is
  Google's Iceberg REST endpoint, opened with a refreshing Google token (a
  service-account key, or Application Default Credentials where an identity is
  attached — a pod under Workload Identity), the billing project and the GCS
  key. A Glue catalog's properties seed the AWS SDK's environment, so a
  catalog file that names region and keys by reference works without the
  environment carrying them.
  Sources are read through the catalog rather than by path, so an overwritten
  table returns the current snapshot instead of every generation at once; the
  namespace is asked before it is created, so a principal allowed to use a
  database but not to make one works.
  A catalog **declares** whether this engine may write through it, defaulting
  to read-only: a Databricks UniForm or Snowflake-managed table accepts data
  files while the metadata that decides the table's contents ignores them, and
  there is no reliable signal to detect that (ADR 0001).
- **Iceberg writes from a document** — `load` with `mode: append`,
  `overwrite` (optionally scoped by `overwriteFilter`, so an overwrite owns
  only the rows its filter names), and `scd2`. Writes stream the frame in
  batches of a million rows, so memory follows `--memory` rather than the
  size of the day; the namespace is checked before it is created; and a
  version deleted by absence ends at the snapshot instant in the column's own
  kind. A container image (`Dockerfile`, amd64 by default) runs the engine as
  a job pod.
- **Parquet output**, verified readable by Spark with nulls intact, and
  written with the page index (column and offset indexes; pages stay 1 MiB,
  which costs nothing, because this writer's row groups are about 32 MiB of
  batch data (32K rows of a 52-column row) and already prune at that grain;
  a table sets the size with `write.parquet.row-group-size-bytes`, a run with
  `ARTIO_PQ_ROW_GROUP_BYTES` (docs/RIVALS.md, "Row groups": 128 MiB is 8%
  smaller and faster for DuckDB, slower for this engine's reader and 1.5 GB
  more resident); a table that wants finer pages sets
  `write.parquet.page-size-bytes`, a run sets `ARTIO_PQ_PAGE_SIZE`, and
  `ARTIO_PQ_PAGE_INDEX=0` writes no index). The fast Iceberg reader uses the index to read only the
  pages an integer filter can reach, seeking by byte range through the
  offset index (`ARTIO_PQ_PAGE_PRUNE=0` turns it off, `ARTIO_PQ_STATS=1`
  prints row groups and pages skipped and bytes read per scan).
- **Nested types end to end**: lists, structs and maps stored child-column
  style, read from Iceberg/Parquet container columns, navigated by ~20
  container functions and by filter expressions, declared in documents as
  `array<string>` / `map<string,bigint>` / `struct<...>`, landed back as
  native Parquet containers (JSON text in CSV, native structures in JSONL).
- **Test pipelines** (`testdata/pipelines/`): five documents with pinned
  expectations and a one-command runner against a seeded Postgres database.
- **UI**: a block-canvas pipeline designer (`ui/`) whose function catalog is
  generated from this engine's own registry. It validates against
  `schemas/pipeline.schema.json` — the same file the engine reads, not a copy —
  so it cannot author a document the engine would reject. Block filters, run
  parameters and an overwrite's filter are editable in the inspector, and a
  directory-backed control plane (judged by this engine at every save) holds
  what the editor authors outside production.
- **Metrics**: each run pushes last-run gauges (outcome, duration, rows read
  and written, rows skipped, what a merge did) to a Prometheus Pushgateway
  (`--metrics-push`, default `$ARTIO_PUSHGATEWAY`), the same shape artio-run
  uses, so ingestion and aggregation share one dashboard folder;
  `artio-etl metrics --manifest <file>` replays a manifest for a gateway that
  was away.
- **Exact decimals**: a `decimal(p,s)` or `numeric(p,s)` column is carried as
  an unscaled `int64` at the column's scale — the representation Parquet,
  Iceberg and Arrow all use — and never through `float64`. Summing ten million
  pennies as floats lands 1.37 cents out, and lands there identically in every
  cloud, so three clouds agreeing on the total is not evidence that it is
  right. `sum` and `min`/`max` are exact; `avg` divides to four more decimal
  places rounded half-up, matching Spark, because division cannot be exact and
  the rounding should be declared rather than discovered.

  Two things are refused rather than approximated. A decimal wider than 18
  significant digits does not fit an `int64`, so `decimal(38,2)` is rejected at
  the point the column is read, naming the limit. And a bare `decimal` with no
  precision and scale is rejected too: Postgres allows an unconstrained
  `numeric` and there is no scale to choose for it, so choosing one silently is
  how a column of pennies becomes a column of tenths. A value arriving with
  more precision than its column declares reads as null rather than being
  quietly rounded to fit.

  Reading from Iceberg is exact too, which is the boundary that matters: an
  Iceberg `decimal(p,s)` becomes a decimal rather than a double on both read
  paths — the projected read and the scan a merge or a history read uses — and
  a table whose decimal is wider than 18 digits is refused rather than silently
  read as a float. Declaring a column at a scale the table does not store
  rescales it exactly, or yields a null: a declaration the data will not fit is
  a contract error, not a rounding instruction.

  A decimal join key matches on the number rather than on how it was written,
  so a rate stored as `1.0000` on one side and `1.00` on the other is one key. `internal/targets` covers the write, so the
  Iceberg-to-ETL-to-Iceberg loop the platform runs on is exact end to end and
  the committed table declares a real Iceberg decimal.

  A decimal join gives the same answer whichever way it executes — resident,
  spilled to disk, or across several workers — and that is asserted rather than
  reasoned about: changing a memory budget is an operational decision, and if
  it changes a total then a business decision has been made that nobody made.
  The first version of that test failed, which is the point of having written
  it.

  A decimal's precision and scale are unexported on `frame.Field`, so no other
  package can build one in a struct literal and `frame.DecimalField` cannot be
  called without them. That is the compiler enforcing what review had been
  catching one site at a time: the same mistake — rebuilding a field from its
  `Kind` and dropping the rest of the type — was made in five places, and each
  one rendered a decimal column as its unscaled integer with nothing to say so.
  A `Field{Kind: KindDecimal}` literal still compiles inside the package, so
  building a column from one panics naming `DecimalField`, which turns the
  remaining case from a wrong figure into a stack trace.

  Arithmetic *transforms* on a decimal — multiply, divide, the scalar function
  library — are not implemented and refuse rather than falling back to float.
  That boundary is deliberate: exact or an error, never a plausible number.
- **Live throughput**: `--progress-addr` makes the engine serve what is
  flowing through each block and join *while the run executes* —
  `GET /progress` as server-sent events, `/progress.json` for one snapshot.
  Rows and bytes per node, each node's own rate, and which have finished. The
  engine serves it itself, so a run on a laptop or in a pod with no control
  plane reachable is watchable, which is when it matters most. The UI's canvas
  overlays it on the nodes already on screen: `Watch a run`, paste the address
  the engine printed.

  The read is counted at the source rather than at the node it becomes,
  because a block feeding several joins has to be collected first and by the
  time there is a node to hang a counter on the whole read is over. Snapshots
  are sampled on a timer, not pushed per batch, so the cost of being watched
  follows the tick rate rather than the volume.
- **Run manifests**: `--manifest-dir` writes two files per run. `<runId>.json`
  is the manifest `schemas/run-manifest.schema.json` defines — the same shape
  the PySpark engine emits, so one control-plane API serves both. Beside it,
  `<runId>.detail.json` carries what that schema has no room for and this
  engine reports anyway: quality violations, SCD2 merge accounting, rows read
  per source, the records a source skipped (`skippedRecords`: block, count,
  first record, reason), and the joins that spilled. Run ids are UUIDv7, so a directory
  of them lists in the order the runs happened.
- **CLI**: `validate`, `plan`, `lineage` (one document, or `--dir` for the
  whole estate as one graph), `run`, `metrics` — the same verbs as
  the PySpark engine, plus the metrics replay — and, for change data capture,
  `serve`, `stream`, `replay` and `cdc status` (below), and `maintain` (compaction and
  snapshot expiry on an Iceberg table).

As of August 2026, against the 25 real pipeline documents in the e2e suite:
**25 validated, 23 ran**; the two that did not were `customer_scd2` and
`orders_cdc`.

## Change data capture

`artio-etl serve` keeps an Iceberg table equal to a source by reading its
change log. Nine drivers: Postgres (logical replication), MySQL (the binary
log), Oracle (LogMiner) and MongoDB (change streams) read the database's own
log; SQL Server (built-in CDC tables), a change table (DB2 SQL Replication, a
Teradata journal, a trigger-maintained audit table), Snowflake (change
tracking) and Databricks (the Delta change data feed) are polled; Kafka reads a
topic of Debezium or plain JSON records. A snapshot, then every change after it
with no gap and no duplicate; the offset is committed in the same Iceberg
commit as the rows, so a restart, including `kill -9`, resumes from the table.

```bash
./artio-etl serve    orders.cdc.json --connections-file c.json --catalogs-file k.json
./artio-etl replay   orders.cdc.json --from 0/16B3748 ...
./artio-etl cdc status orders.cdc.json --catalogs-file k.json   # offset, driver, lagUnit
```

Postgres, MySQL, Oracle, MongoDB and Kafka have been run against live servers,
and the change-table driver against Postgres 16. **SQL Server (no arm64 image),
Snowflake (no account) and Databricks (no workspace) have never been run
live**, and DB2 and Teradata themselves have not been run through the change-table
driver; `docs/CDC.md` says scenario by scenario, driver by driver, what was
verified and what was not. That page also holds the exactly-once mechanism and
its caveats, the setup commands per driver, operations and the error catalogue.

DB2 and Teradata connections (`db2://`, `teradata://`, `odbc://`) need the ODBC
build flavour, `go build -tags odbcsql ./cmd/artio-etl` (CGO, unixODBC and the
database's ODBC driver); the default build stays pure Go and CGO-free and
refuses those schemes by name.

## What a target asks for

Everything else a target declares is an instruction — this load mode, this
merge strategy, this catalog. A guarantee is the other direction: a property
the author needs the table to have, which the planner answers before anything
opens.

```json
{ "block": "gold_balances", "table": "gold.balances", "format": "iceberg",
  "load": { "mode": "overwrite", "overwriteFilter": "business_date = '${business_date}'" },
  "guarantees": ["exact-numbers", "replayable", "no-delete-files"] }
```

| Guarantee | What it refuses |
|---|---|
| `exact-numbers` | a float column reaching the table, by name |
| `replayable` | a load whose second run is not the first run's answer — an append |
| `no-delete-files` | a merge-on-read strategy, whose delete files need format version 3 |

Each is a failure this platform actually had. The engine grew an exact decimal
type so that money is money, and nothing stopped a pipeline pointing a double
at the money table. Reruns are ordinary — a lost response, an operator
retrying a failed day — and an append is not the same table afterwards. Delete
files strand a table in the cloud that wrote it, because Unity Catalog refuses
the whole table rather than the snapshot carrying them.

The answer is a refusal or nothing. The planner does not switch a load mode to
make a guarantee true: an author who asked for a replayable target and got a
silently different load would have neither what they asked for nor what they
wrote. And a guarantee this engine does not know is refused when the document
is parsed, not ignored — a misspelled guarantee that quietly does nothing is
worse than none, because the document then says the table is protected and
nothing checks it.

Guarantees are `version: "1.8"` and opt-in; a pipeline that asks for none
behaves exactly as before.

## What is deliberately not here

- **Governed-table commits from landed files.** `pushparq` commits landed
  Parquet into Iceberg and Delta without a JVM, and for plain output that
  remains its job. This engine commits through the catalog itself — the
  historized merge cannot be done from landed files alone, and the append and
  overwrite paths share its writer — but a load that wants pushparq's
  batch/compaction behaviour keeps using it.
- **Lambda syntax.** Still absent, and still deliberately: a lambda this
  engine invented would fork the document contract from the PySpark engine,
  which cannot honour it, and cross-engine portability is the promise. What
  has landed is phase B of that plan — `array_transform`, `array_filter` and
  `array_aggregate`, which take a **function name** where Spark takes a
  lambda:

      array_transform(items, 'upper')
      array_filter(entries, 'isnotnull')
      array_aggregate(amounts, 'try_add', 0)

  No new grammar, and every built-in is callable. Phase A (named expression
  UDFs) and phase C (external code) are still ahead; a Spark-routed document
  carrying a real lambda remains a typed refusal naming the feature.
  See `docs/ROADMAP.md` and `docs/PARITY.md` §12.
- **Direct MPP writes.** Reads go over native connections; writes land in
  Iceberg through the catalog, or columnar files plus a manifest for
  `pushparq` to commit. Writing *into* a warehouse's own engine (INSERT into
  Snowflake, Databricks SQL) would duplicate a connector that already exists.

## Connections

The connections file carries each dialect's own URL scheme — no JDBC shim
needed, though a leading `jdbc:` is stripped for documents written against the
other engine:

```json
{
  "connections": {
    "finance_pg":  {"url": "postgres://u:p@db.internal:5432/finance"},
    "mysql_ops":   {"url": "mysql://db.internal:3306/ops"},
    "ch_olap":     {"url": "clickhouse://ch.internal:9000/analytics",
                    "properties": {"user": "etl", "password": "..."}},
    "trino_lake":  {"url": "trino://etl@q.internal:8080/iceberg/analytics"},
    "synapse":     {"url": "sqlserver://wh.internal?database=synapse",
                    "properties": {"user": "etl", "password": "..."}},
    "snowflake":   {"url": "snowflake://acct.snowflakecomputing.com/finance/public?warehouse=ETL",
                    "properties": {"user": "etl", "password": "..."}},
    "databricks":  {"url": "databricks://dbc-abc.cloud.databricks.com:443?httpPath=/sql/1.0/warehouses/abc",
                    "properties": {"token": "dapipat"}}
  }
}
```

A Trino connection names its user (in the URL or `properties.user`; Trino
refuses a statement without one) and its catalog and schema in the path or
as `?catalog=`/`?schema=`; a password is sent only over https
(`properties.ssl: "true"`, or port 443), and one given over http is refused
rather than dropped. Other properties pass to the Trino driver as its own
parameters (`source`, `SSLCertPath`, `session_properties`, …). Columns are
read as the scalar types the document declares; an array, map or row
declared `string` lands as JSON text, and declared as an array or map it is
refused. ClickHouse and Trino reads have run live (docs/ROADMAP.md).

## Catalogs

Iceberg tables are reached through a catalogs file, passed with
`--catalogs-file`. `properties` is handed to the catalog untouched and carries
both its auth and its object-store configuration, because `iceberg-go` reads
both from one map:

```json
{
  "lake":   {"kind": "rest",
             "access": "readwrite",
             "warehouse": "s3://lake/warehouse",
             "properties": {"uri": "https://polaris.internal/api/catalog",
                            "credential": "client:secret",
                            "s3.region": "eu-west-1"}},
  "glue_eu": {"kind": "glue",
              "warehouse": "s3://eu-lake/warehouse",
              "properties": {"glue.region": "eu-west-1"}},
  "local":  {"kind": "hadoop", "warehouse": "/var/lake"}
}
```

`access` is `read` (the default) or `readwrite`, and is **declared, never
detected**. Some platforms accept a write and ignore it: a Databricks UniForm
table publishes Iceberg metadata beside a Delta log that remains the source of
truth, and a Snowflake-managed table keeps its metadata in Snowflake. Both let
an outside writer put files in object storage and report success while the
metadata that decides the table's contents ignores them — the right row count,
the wrong contents. There is no reliable negative signal to probe for, so the
only trustworthy source is a person saying so.

One signal does exist, and is used for the little it is worth: a REST catalog
publishes its capabilities in `/v1/config`, so a catalog declared `readwrite`
that lists only read endpoints is refused when it is opened. That refuses a
write the catalog had already refused — it never grants one, and it says
nothing about the UniForm case above, which is the one that hurts.

Reading works everywhere. Writing is for catalogs you own: Glue, Polaris or
another spec REST catalog, or a self-managed Iceberg table that BigQuery or
Snowflake reads as external. Databricks stays readable over the
`databricks://` connection above, which involves no catalog at all.

Partitioned reads (splitting one table across connections) are Postgres-only;
every other dialect streams over a single connection, which is the default
anyway because splitting gives up the order rows arrive in.

## Usage

```bash
go build ./cmd/artio-etl

W=~/Desktop/xogtatech-e2e/live/work
./artio-etl validate --file $W/join_inner.pipeline.json
./artio-etl plan     --file $W/join_inner.pipeline.json
./artio-etl lineage  --file $W/join_inner.pipeline.json
./artio-etl lineage  --dir  $W          # every document, as one graph
./artio-etl run      --file $W/join_inner.pipeline.json \
                     --connections-file $W/connections.json \
                     --warehouse ./warehouse --format jsonl

# An Iceberg source needs its catalogs file; a `parameter` guard needs its
# parameters, which are supplied per run rather than written into the document.
./artio-etl run      --file $W/guarded_load.pipeline.json \
                     --connections-file $W/connections.json \
                     --catalogs-file $W/catalogs.json \
                     --param load_mode=full --param min_balance=100 \
                     --warehouse ./warehouse

# A run may be given a ceiling it must not exceed. It spills rather than
# breaking it, and says so in the result.
./artio-etl run --memory 4GiB --spill-dir /var/tmp/artio-etl \
                --file $W/join_inner.pipeline.json \
                --connections-file $W/connections.json --warehouse ./warehouse

# Iceberg writes (append, overwrite with a filter, scd2) go through the
# catalog; a spilled history merge streams both sides partitioned by key.
./artio-etl run --memory 4GiB --file scd2.pipeline.json \
                --catalogs-file catalogs.json --warehouse ./warehouse

# Replay a finished run's gauges to a Pushgateway that was away.
./artio-etl metrics --manifest runs/last.json --metrics-push http://pushgateway:9091
```

`run` prints a JSON result carrying per-node row counts, what was written, and a
typed error when it fails. Write it to a file with `--manifest-dir`, or resolve
and compute without writing anything with `--dry-run`. `docs/MEMORY.md` covers
`--memory`, spilling and the throughput flags (`--shard-size`,
`--source-readers`, `--target-writers`, `--join-workers`).

Point `--warehouse` somewhere of your own. The Go engine never writes into the
shared lake that the e2e stack asserts against.

On a Linux host that runs pipelines back to back in one process, set transparent
huge pages on (`/sys/kernel/mm/transparent_hugepage/enabled` at `always`). The
engine collects at its phase boundaries so that a run's resident set stays near
what it holds; after each collection the runtime returns the freed pages, and
the next phase faults them back in, which with 4 KB pages costs the second and
later runs in a process 1.5 to 2x on the window shapes at 50M rows (docs/RIVALS.md,
sixteenth round). With huge pages the same build runs every rep at the first
rep's time. A process that runs one pipeline, as `artio-etl run` does, is not
affected either way.

## Against DuckDB and Polars

Spark is the incumbent; DuckDB and Polars are what a single box already runs.
`docs/RIVALS.md` measures this engine against both on the same join
`cmd/joinbench` and the Spark scripts define, and records the gap honestly.
It was six to twelve times on the operator at 20M rows; after the join was
rebuilt the way theirs are (index-vector probe, one gather per column, flat
hash table, output allocated once) it is 1.3 times DuckDB at the same memory
and level with both at 1M rows. The grouped aggregate followed the same
afternoon, from a hundred and sixty times slower than DuckDB to level, and a
tuning pass that evening put the join and both aggregate shapes ahead of
DuckDB at equal or lower memory, with Polars still ahead on two of the
three. The streaming join a pipeline actually runs, writing Parquet, went
from 5.3 seconds to 0.52 on 20M rows the same day with four part files
written at once (`--target-writers 4`), which is ahead of DuckDB's COPY as a
whole process and twice its operator time. Five daily shapes run end to
end through the runner against DuckDB over the same files
(`internal/runner/gaps_test.go`): copy is level, the rest within two to
five times, down from four to thirty-five, and the harness found a
pushdown bug on its first run. The
eight function-heavy shapes at 5M rows then went from 6 to 44 times DuckDB
to 0.97 to 2.2 times by the third measurement (a column kernel per function, a
parallel projection, compiled LIKE, a vectorised window and aggregates, a
parallel row-group Iceberg scan), and by the seventh measurement (5M rows, four engines, 2026-11-05) the Go engine is
faster than DuckDB on scalar_wide, scalar_extra, aggregate_wide, explode_agg and
everything, level on postgres_ingest and within 1.3 times on the other five
(filter_heavy the furthest at 1.30), with peak memory below DuckDB's on the wide-output
shapes and above it on the small-output ones; the Iceberg scd2 phases are 16 and 2.4
times faster than Spark. A fourth wave the same afternoon (column-parallel Parquet
encoding, a carried-record window partition, fused predicate kernels, arithmetic and
CASE kernels, a faster reader ramp) put the Go engine ahead of DuckDB on every shared
query shape it re-measured and level on filter_heavy (89 against 90 ms), and an eleventh
the same evening ahead of or level with Polars on five of the seven shapes Polars runs,
behind on the quality gate (the Go zstd encoder against the C library's, kept by
decision: one static binary) and the join roll-up (a pipeline-fusion gap, recorded);
a twelfth the next morning, after the remaining engine items, ahead of or level with
Polars on seven of nine and with the EBCDIC single stage at 557 ms, 7.3x Spark's Cobrix
stage; the tenth to twelfth measurements in `docs/RIVALS.md` have the tables and the memory
findings. The
single-box target the roadmap should be read against, and what remains, is
written there.

## Two engines, one document

[`pyspark/`](pyspark/) is the PySpark engine, brought in from its own repository
(a subtree of `etl-engine`, commit `0203da0`) so that one repository holds one
schema. Both engines validate against `schemas/pipeline.schema.json` at version
1.11 and run the same document:

```bash
pyspark/.venv/bin/python scripts/engine_diff.py
```

writes the five daily shapes and the eight function-heavy shapes of
`internal/runner/gaps_*_test.go` (plus two for generators and aggregates over a
window) as documents over a 100,000-row generated lake, adds the shared
`examples/`, runs each through `artio-etl run` and through the PySpark engine,
and compares the output tables row for row after sorting, floats to 1e-9. A
document either matches or is listed, with its exact divergence, in
`scripts/engine_diff_known.json`; the run fails on one that is not listed and on
a listed one that has gone. The PySpark side reads an Iceberg table through its
Parquet data files and captures its target instead of committing it (no Iceberg
runtime exists for Spark 4.2 on a dev machine); everything between is the engine.

What each engine does with a feature the other has: the PySpark engine
refuses a `cdc` source (`CDC_REQUIRES_SERVE`), target `maintenance`, and scd2
deletes by event or absence, by name and with this engine's codes; it implements
the rest of versions 1.6 to 1.10 natively, and accepts a block's `preserveOrder`
(1.11) with no effect, since Spark keeps no input order through a window. Its table is in
[`pyspark/README.md`](pyspark/README.md). Its registry is Spark's own catalog;
`schemas/transform-registry.json`, generated from this engine's function table,
is what the editor offers. The engine's design documents are in
[`docs/pyspark/`](docs/pyspark/).

## Checks

```bash
ci/check.sh
```

gofmt, vet, build and `go test -race` over every module in the repository,
plus what the repository has beyond Go: the PySpark engine's tests and the
differential run against it, when `pyspark/.venv` and a JDK are present (skipped
with a message otherwise). It prints, on success, the list of
things it does not cover — the live databases, the cloud accounts, the
fuzzers beyond their seed corpus. A gate that quietly covers less than the
reader assumes is how a guarantee turns back into a habit.

### What CI runs

- Every push and pull request (`.github/workflows/ci.yml`): `ci/check.sh`
  with `ARTIO_CHECK_SHORT=1` — gofmt, vet (the `odbcsql` flavour too), build,
  `go test -race -short`, the performance floors, the PySpark engine's tests
  and the engine differential on Spark 4.2 (without the Iceberg Spark 4.2
  runtime, so the real-Iceberg cases and the six merge scenarios skip), and
  the UI's tests and build. No database is reached.
- Nightly and on demand (`.github/workflows/live.yml`, one job each), every
  `TestLive*` in the named files, under `-race` (bar the compaction-race
  test, which is timed and runs without it), against a container
  `ci/live.sh` starts; a test that skips fails the job:

  | job | server | suites |
  |---|---|---|
  | postgres | PostgreSQL 16, `wal_level=logical` | `cdc_live_test.go`, `cdc_changetable_live_test.go`, `cdc_maintenance_live_test.go` |
  | mysql | MySQL 8.4, ROW / FULL / GTID | `cdc_mysql_live_test.go` |
  | mongodb | MongoDB 7, one-member replica set | `internal/cdc/mongo/live_test.go`, the oplog roll-over included |
  | kafka | Redpanda v26.2.8 | `internal/cdc/kafka/live_test.go` |
  | sqlserver | SQL Server 2022 with the Agent | `cdc_mssql_live_test.go`, `cdc_mssql_more_live_test.go` |
  | oracle | Oracle Database 23ai Free (`gvenzl/oracle-free:23-slim`), archive and supplemental logging | `cdc_oracle_live_test.go`, `internal/cdc/oracle/live_test.go` |
  | clickhouse | ClickHouse 26.9 | `batch_clickhouse_live_test.go` |
  | trino | Trino 484, plain and https with a password file | `batch_trino_live_test.go`, in UTC and Asia/Kolkata |
  | pyspark | Spark 4.2 with the Iceberg Spark 4.2 runtime built from the pinned commit | `pyspark/` tests and `scripts/engine_diff.py --require-iceberg` |

  `sh ci/live.sh <job>` runs one on an amd64 machine with Docker.

Not run in CI: the throughput benches (`*_BENCH`), the scale tests `-short`
skips, Snowflake and Databricks CDC (no accounts), the Glue, BigLake and
Unity catalogs, the Hive Metastore suites (`ARTIO_HIVE_TEST_URI`), DB2 and
Teradata (no images to run), Kubernetes, and the UI end to end in a browser.

## Testing

```bash
go test ./...          # the engine
cd ui && npx vitest run # the designer, against the same schema
```

The join tests encode the guide's answer key directly, against the fixture rows
by hand. The Iceberg tests build real tables — a real catalog, a real snapshot,
real Parquet — in a temp warehouse rather than stubbing the format, so the merge
paths are exercised without needing the live lake. `docs/CONFORMANCE.md`
explains how to re-run the whole set against the live databases.

The UI validates against `schemas/pipeline.schema.json`, the same file the
engine reads, so the designer cannot emit a document the engine would reject.

## Layout

| package | what it holds |
|---|---|
| `internal/contract` | the pipeline document, parsed and validated with typed errors and JSON pointers |
| `internal/frame` | the materialised dataframe, and the null rules every operator obeys |
| `internal/joins` | the eight join types as hash joins |
| `internal/transforms` | the curated function registry |
| `internal/predicate` | the small closed grammar a passthrough filter is written in |
| `internal/sources` | JDBC reads with the projection pushed down, Iceberg catalogs (hadoop, rest — also as polaris and unity — glue, biglake, hive) and their access declaration |
| `internal/targets` | landed files, and the Iceberg writer: append, overwrite (optionally filtered), and the scd2 history merge — close-and-insert, soft deletes, both encodings, streaming |
| `internal/aggregate` | grouping and the 41 registered aggregates |
| `internal/guards` | `when` conditions, and why an unresolvable one errors |
| `internal/quality` | rules, tolerance, and the dead-letter's evidence columns |
| `internal/runner` | eager execution, and the capability check that refuses what it cannot honour |
| `internal/memory` | the `--memory` ceiling, and the spill directory joins and merges write through |
| `internal/observe` | the run's last-run gauges, and the Pushgateway push |
| `pyspark/` | the PySpark engine, which reads the same schema; see "Two engines, one document" |
| `cmd/difflake` | writes small Iceberg tables from JSON, for the differential run's example inputs |

Decisions with reasoning behind them are in `docs/adr/`: catalog access and
cloud writes (0001), how a merge is encoded and why history survives compaction
(0002), and how an `scd2` load declares the way deletions arrive (0003).

## Connection credentials

A committed connections file should hold `urlRef` (and `propertiesRef` for
individual driver properties) rather than `url`: a credential reference —
`env:NAME`, `file:/path`, `vault:<mount>/data/<path>#<key>`,
`awssm:<name>#<key>`, `azkv:<vault>/<secret>` — that the engine resolves at
run time against the backends the environment configures. See
`artio/artio-secrets/README.md`.

## Licence

**Business Source License 1.1**, converting to Apache-2.0 four years after each version's first public release. You may
read, modify and run it anywhere for development, testing and evaluation.
Production use is free for an organization that, with its affiliates, has
fewer than 50 employees and less than US$50 million in annual revenue; any
other production deployment needs a commercial licence from Xogta Technologies
Limited, and no one may offer it as a hosted service under the grant. See
[LICENSE](LICENSE).
