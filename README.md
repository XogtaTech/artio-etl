# Artio ETL Engine

`artio-etl` runs pipeline documents (blocks, joins, transforms, quality gates
and targets, written against `schemas/pipeline.schema.json`) on one machine.
It is a single static Go binary with no JVM. It is the second engine for that
contract. The first, the PySpark engine in [`pyspark/`](pyspark/), reads the
same documents and remains the reference for what Spark means; the two are
kept in agreement by a differential harness.

It reads Postgres, MySQL, ClickHouse, Trino/Presto, SQL Server (with Azure
Synapse and Fabric), Oracle, Snowflake and Databricks over native drivers, as
well as Iceberg tables and EBCDIC mainframe files. It writes Iceberg tables
(append, filtered overwrite, scd2) and Parquet, CSV or JSONL files, and keeps
an Iceberg table in step with a database's change log (`artio-etl serve`).

**One machine, measured against the engines already native there.** On one
leased 48-thread server over 50 million rows, it was fastest of the three
against DuckDB and Polars on wide scalar transforms, windows, aggregates, a
filter, the whole-pipeline shape and Postgres ingest, and all 26 results
matched row for row ([docs/COMPARISON-20261113-LINUX-2.md](docs/COMPARISON-20261113-LINUX-2.md)).
A million-group aggregate runs in CI on every push and peaks near 3 GB. Its
answers agree with Spark 4.2 in 2,099 conformance cases and 22 whole documents
run through both engines ([Function counts](#function-counts-and-what-each-one-measures)).

**Pilots, commercial licences and questions:** contact@xogtatech.com. Part of
the [Artio data platform](https://github.com/xogtatech/artio).

## Status

**v1.7.4** (2026-12-22). Licensed under BSL 1.1 ([Licence](#licence)).

- **Engine.** Eight join types with SQL null semantics; scalar, window and
  aggregate functions ([counts](#function-counts-and-what-each-one-measures)); nested types (list, struct, map); exact
  decimals up to 38 digits with Spark's result types; quality gates with a
  dead-letter; `when` guards; run parameters; a memory ceiling that spills to
  disk rather than exceed it; contract versions 1.0 to 1.13.
- **Sources.** Eight database dialects over each one's own URL scheme;
  Iceberg through `hadoop`, `rest` (Polaris, Unity, Fabric/OneLake read-only),
  `glue`, `biglake`, `hive` and `sql` (the installed estate's SQLite catalog)
  catalogs; EBCDIC files decoded in process with a
  copybook; DB2 and Teradata through ODBC in a separate build
  (`-tags odbcsql`).
- **Targets.** Iceberg append, overwrite (optionally scoped by
  `overwriteFilter`) and scd2; Parquet, CSV and JSONL files with a run
  manifest. A catalog is read-only unless declared `readwrite`.
- **Change data capture.** Nine drivers under `artio-etl serve`, each with an
  exactly-once restart. Which have run against a live server is in
  [Change data capture](#change-data-capture).
- **Authorised reads.** A column's `reveal` (contract 1.12) turns a Custody
  vault token or a Keyring envelope back into the clear value where it is
  read, on both engines. The vault checks a grant against the job's workload
  identity, and a refusal fails the run. Spark SQL gets `artio_detokenize` and
  `artio_decrypt` from the Artio reveal jar (`jvm/reveal`). They are JVM
  functions that run on Spark 3.5 and 4, with no Python worker
  ([docs/REVEAL.md](docs/REVEAL.md),
  [pyspark/README.md](pyspark/README.md#authorised-reads-reveal)).
- **Egress of clear values.** A revealed column, and every column computed
  from it, reaches only a destination the environment states is on premises:
  a delivery whose connections entry says `"egress": "permitted"` or a local
  directory on the run host, or a lake table whose catalogs entry says
  `"egress": "permitted"`. `validate` and `run` refuse anything else
  (`EGRESS_REFUSED`) on both engines, before the vault is asked for anything,
  naming each revealed column; `--egress protected` only tightens. It is the
  rule Artio Run applies to a reverse contract
  ([docs/REVEAL.md](docs/REVEAL.md#egress)).
- **Change streams under a memory budget.** With `serve --memory`, a source
  transaction larger than its share is spilled to disk and applied in one Iceberg
  commit: 1.43 million changes in one Postgres or MySQL transaction held 0.39 GB
  under `--memory 512MiB`, where they held 3.2 GB before
  ([docs/CDC.md](docs/CDC.md#memory)).
- **Deliveries.** A target's `deliver` (contract 1.13) sends a block's rows
  to an existing database table (Postgres, SQL Server, Oracle, DB2), a CSV,
  fixed-width or Parquet file on a local directory or an SFTP server, or a
  Kafka topic. Each delivery is staged and committed only once every target
  and gate has succeeded, so a failed run, a vault refusal part-way through
  included, leaves nothing at the destination. With `reveal`, this is the
  reverse pipeline: protected lake data delivered as clear values on-premises
  ([docs/DELIVER.md](docs/DELIVER.md)).
- **CI.** `ci/check.sh` on every push, and the live database suites nightly
  ([What CI runs](#what-ci-runs)).

## What it does not do

The main exclusions are below. The full boundary, generated from the code that
enforces it, is [`docs/SUPPORTED.md`](docs/SUPPORTED.md); every known
difference from Spark is in
[`docs/SPARK-DIFFERENCES.md`](docs/SPARK-DIFFERENCES.md).

- **One machine.** A run is one process. It uses every core and spills joins
  and merges to disk under `--memory`. There is no cluster mode.
- **Differences from Spark.** One integer width, no binary type and
  `_cdc_seq` in a cdc table, among others; each is listed in
  [`docs/SPARK-DIFFERENCES.md`](docs/SPARK-DIFFERENCES.md).
- **Not every Spark function.** 282 of Spark's 410 scalar functions are
  implemented. A function this engine does not have is refused at plan time
  by name.
- **CDC runs only under `serve`.** `artio-etl run` refuses a cdc source
  (`CDC_REQUIRES_SERVE`).
- **Snowflake and Databricks CDC have not yet run against a live service.**
  Both are covered by unit tests over a fake driver; their live suites exist
  but have not been run, and are not in CI. Databricks itself is not new to
  the engine: on AKS it built the platform demo's silver and gold through
  Unity Catalog's Iceberg REST endpoint ([below](#what-ci-runs)).
- **Partitioned reads are Postgres-only.** Every other dialect streams over
  one connection.
- **Writes need a catalog you own.** A catalog is read-only unless declared
  `readwrite`, and some platforms (Databricks UniForm, Snowflake-managed
  tables, Fabric) must stay read-only ([Catalogs](#catalogs)).
- **Not built.** Lambda syntax, direct writes into a warehouse's own engine,
  a window frame other than Spark's default; the
  reasons are in
  [What is deliberately not here](#what-is-deliberately-not-here).

## Forked dependencies

| Dependency | Upstream base | Why it is forked | Exit condition |
|---|---|---|---|
| `github.com/xogtatech/artio-ingest/third_party/iceberg-go` (pinned in `go.mod` at its release tag `third_party/iceberg-go/v0.8.0-artio.3`: Kerberos, `rest.SetProxy`, and the refusal of `/v1/config` overrides that move the token endpoint or turn off TLS verification) | apache/iceberg-go v0.8.0 (Apache-2.0) | Unity Catalog refuses the name-mapping property, and v0.8.0's opt-out (`WithoutAutoNameMapping`) does not reach the by-path appends and replaces or the deletes this engine commits with, so the fork's switch turns it off for a `unity` catalog; and upstream hides a REST catalog's endpoint list, which this engine reads to refuse a read-only catalog (Fabric OneLake) declared `readwrite` when it is opened rather than at the first commit; and upstream has no HDFS FileIO and reaches a Hive Metastore without SASL only, so the fork's HDFS FileIO and its Kerberos support (SASL to the metastore, Kerberos HDFS, HA nameservices, encryption zones) are what a kerberised CDP cluster needs | A release that lets the name mapping be turned off on those paths, exposes the endpoint list, and reaches a kerberised Hive Metastore and HDFS. Not yet proposed upstream; drafts are in the fork's [UPSTREAM-PROPOSALS.md](https://github.com/xogtatech/artio-ingest/blob/main/third_party/iceberg-go/UPSTREAM-PROPOSALS.md) |

The fork lives in artio-ingest, which owns it:
[PATCHES.md](https://github.com/xogtatech/artio-ingest/blob/main/third_party/iceberg-go/PATCHES.md)
lists every change with its upstream status and how to re-sync. This
repository carries no fork of its own; moving the pin is
`go get github.com/xogtatech/artio-ingest/third_party/iceberg-go@<commit>`.

## Supported platforms

The on-premises floor is **Cloudera Base on premises 7.3.1 SP3** (build
7.3.1.500 or later), and both engines are tested up to **7.3.5.0**, the newest
release. Cloudera's binaries are not public, so CI proves the floor against
the Apache releases of the same versions, in containers.

| Component | 7.3.1 SP3 (7.3.1.500+) | 7.3.5.0 |
|---|---|---|
| Hadoop | 3.1.1 | 3.4.2 |
| Hive | 3.1.3000 | 3.1.3000 |
| Spark 3 | 3.5.4 | 3.5.8 |
| Impala | 4.4.0 | 4.5.0 |
| Iceberg | 1.5.2 | 1.10.1 |
| Parquet | 1.12.3 | 1.16.0 |
| ORC | 1.8.3 | 2.0.3 |
| Kafka | 3.4.1 | 3.9.2 |
| ZooKeeper | 3.8.1 | 3.8.5 |

**The Go engine** (`artio-etl`) is a static binary with no JVM or Python. On a
Cloudera cluster it reads and writes Iceberg tables through the Hive Metastore
(`"kind": "hive"`), at `file:`, `hdfs:` or object-store locations. Tables it
creates are Iceberg format version 2; their data files are zstd unless the
table's `write.parquet.compression-codec` says otherwise, and plain Parquet
targets are Snappy. [tests/cdp-compat](tests/cdp-compat/run.sh) runs in CI:
Spark 3.5.4 with Iceberg 1.5.2 writes a format v2 source table (day and
bucket partitions, then a merge-on-read update that leaves a position
delete); artio-etl reads it and writes an append and an SCD2 history through
a Hive Metastore; Spark answers the checks in `read.sql`, Hive 3.1.3 with
Iceberg 1.5.2's handler reads every row back, and Impala 4.4.1 answers
`read.sql` through the Iceberg tables. A second cell runs 7.3.5's Spark 3.5.8
with Iceberg 1.10.1 and Impala 4.5.0.

**The PySpark engine** (`pyspark/`) runs on Spark 3.5.4 and 3.5.8 with Python
3.11 and JDK 17; see [pyspark/README.md](pyspark/README.md#supported-platforms).

Both engines run on **JDK 17** and **Python 3.11** only, as 7.3.1 SP3 does.

**Not supported: CDP 7.1.9 (every service pack) and 7.3.1 before SP3.** CDP
7.1.9 ships Impala 4.0, which refuses a Parquet file whose footer records
format version 2, and both ship Spark 3.4 or older. The engines do not write
down to them: upgrade the cluster to **7.3.1 SP3 (7.3.1.500)** or later.
Nothing Cloudera has deprecated is supported either: not Spark 2, not RHEL
7.9, not PostgreSQL below 14.

Known limits:

- **Read timestamps in Hive through the Iceberg table.** A plain
  (non-Iceberg) Hive 3.1 table over the data files cannot read their
  timestamp columns: Hive 3.1's Parquet reader takes only INT96 timestamps
  (HIVE-21215, fixed in Hive 4, which no Cloudera release ships). Through the
  Iceberg table Hive reads them, as Spark and Impala do either way.

**Kerberos.** A `hive` catalog on a kerberised cluster names the client
configuration a CDP gateway host carries and a keytab, in its `properties`
(the fork of iceberg-go reads them; artio-ingest's README, *Supported
platforms*, *Kerberos*, lists every setting read and refused):

```json
{"cdp": {"kind": "hive", "access": "readwrite",
         "warehouse": "hdfs://nameservice1/warehouse/tablespace/external/hive",
         "properties": {"uri": "thrift://hms1.example.com:9083",
                        "hadoop.conf-dir": "/etc/hive/conf",
                        "kerberos.principal": "artio@EXAMPLE.COM",
                        "kerberos.keytab": "/etc/security/keytabs/artio.keytab",
                        "kerberos.krb5-conf": "/etc/krb5.conf"}}}
```

`hadoop.conf-dir` holds `core-site.xml`, `hdfs-site.xml` and `hive-site.xml`.
The metastore is then reached over Kerberos SASL at the protection
`hadoop.rpc.protection` allows, up to `privacy`, and HDFS with Kerberos at
`privacy` RPC and data transfer protection, through an HA nameservice
(`hdfs://nameservice1`) and into transparent encryption zones, the data keys
decrypted by the KMS over SPNEGO. The login is pure Go, from the keytab; a
login the KDC refuses says why (a keytab whose key is not the principal's, a
principal the KDC does not know). [tests/kerberos-cdp](tests/kerberos-cdp/etl.sh)
runs in CI against Hadoop 3.1.4 and 3.4.2 and Hive 3.1.3 on Java 17 at `privacy`, two
NameNodes in HA and the warehouse an encryption zone: artio-load commits a
table, artio-etl reads it and writes one back, Spark 3.5.4 with Iceberg 1.5.2
(keytab login, Java 17) reads every value of it, every file artio-etl wrote
is checked to be encrypted on disk, and a wrong keytab is refused.

## Install

```bash
go install github.com/xogtatech/artio-etl/cmd/artio-etl@v1.7.4
```

This needs Go 1.26.3 or later (the `go` line in go.mod, set by the
iceberg-go fork's own floor); an older `go` downloads a toolchain itself.
Builds in this repository use go1.26.12, the `toolchain` line.
From a checkout:

```bash
go build ./cmd/artio-etl                       # pure Go, no CGO
go build -tags odbcsql ./cmd/artio-etl         # adds db2://, teradata://, odbc:// (CGO, unixODBC)
docker build -t artio-etl .                    # the engine as a job image (amd64 by default)
```

The PySpark engine has its own setup: `pyspark/setup/install.sh`, described in
[`pyspark/README.md`](pyspark/README.md).

## Change data capture

`artio-etl serve` keeps an Iceberg table equal to a source by reading its
change log: a snapshot, then every change after it, with no gap and no
duplicate. The offset is committed in the same Iceberg commit as the rows, so
a restart, including after `kill -9`, resumes from the table itself.

```bash
artio-etl serve      orders.cdc.json --connections-file c.json --catalogs-file k.json
artio-etl replay     orders.cdc.json --from 0/16B3748 ...
artio-etl cdc status orders.cdc.json --catalogs-file k.json   # offset, driver, lagUnit
```

| driver | reads | run against a live server |
|---|---|---|
| `postgres` | logical replication (pgoutput) | nightly, PostgreSQL 16 |
| `mysql` | the binary log (ROW, FULL images, GTID) | nightly, MySQL 8.4 |
| `oracle` | LogMiner | nightly, Oracle Database 23ai Free |
| `mongodb` | change streams | nightly, MongoDB 7, oplog roll-over included |
| `sqlserver` | built-in CDC change tables | nightly, SQL Server 2022 with the Agent. The first live run found and fixed a defect: a NULL minimum LSN on a new capture instance meant a stream never delivered a change |
| `changetable` | a table of changes filled by something else (DB2 SQL Replication, a Teradata journal, an audit trigger) | nightly, on PostgreSQL 16 with trigger-maintained change tables. DB2 and Teradata themselves have not been run |
| `kafka` | Debezium or plain JSON topics | nightly, Redpanda |
| `snowflake` | change tracking (`CHANGES`) | **not yet run live**: unit tests over a fake driver |
| `databricks` | the Delta change data feed | **not yet run live**: unit tests over a fake driver |

"Nightly" means `.github/workflows/live.yml`, where a test that skips fails
the job. [`docs/CDC.md`](docs/CDC.md) covers each driver scenario by scenario:
setup, ordering, the exactly-once mechanism and its caveats, operations, the
error catalogue and throughput.

## Two engines, one document

Both engines validate against `schemas/pipeline.schema.json` (contract 1.11)
and run the same document.

```bash
pyspark/.venv/bin/python scripts/engine_diff.py
```

This runs each document of the differential corpus through `artio-etl run` and
through the PySpark engine and compares the output tables row for row. A
document either matches or is listed, with its exact divergence, in
`scripts/engine_diff_known.json`. The run fails on a divergence that is not
listed, and on a listed one that has gone. With the Iceberg Spark 4.2 runtime
(`pyspark/setup/build-iceberg-spark42.sh`) it also runs the merge scenarios;
without it they are skipped, and the run says so.

What each engine does with a feature the other has is in
[`pyspark/README.md`](pyspark/README.md). The PySpark engine's design
documents are in [`docs/pyspark/`](docs/pyspark/).

## What a target asks for

Everything else a target declares is an instruction — this load mode, this
merge strategy, this catalog. A guarantee is the other direction: a property
the author needs the table to have, which the planner answers before anything
opens.

```json
{ "block": "gold_balances", "table": "gold.balances", "format": "iceberg",
  "load": { "mode": "overwrite", "overwriteFilter": "business_date = ${business_date}" },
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
refused. ClickHouse and Trino reads run live nightly ([What CI runs](#what-ci-runs)).

**Read strictly.** The connections file and the catalogs file are Artio's own
configuration, shared with Artio Run, and any key outside their schema is
refused before anything runs, naming the entry and the key
(`connections entry "events": unknown key "egres"`). The schema is
artio-ingest's
[docs/CONFIG-FILES.md](https://github.com/xogtatech/artio-ingest/blob/main/docs/CONFIG-FILES.md);
this repository keeps its data, `testdata/config/config-keys.json`, which the
tests and `ci/check.sh` compare with artio-ingest's copy.

- A connections file has one top-level key, `connections`. An entry takes
  `url`, `urlRef`, `driver`, `properties`, `propertiesRef`, `basePath` and
  `egress` (`protected` or `permitted`; absent or empty is not stated).
- For the drivers Artio implements itself, the properties (in `properties`
  and `propertiesRef`) are a closed list; the driver is matched trimmed and
  lower-cased. `kafka`: `brokers`, `tls`, `tls_ca`, `sasl_mechanism`,
  `username`, `password`, `transaction_timeout`, `delivery_timeout`. `file`:
  `file_mode`. `sftp`: `user`, `password`, `private_key`,
  `private_key_passphrase`, `known_hosts`, `file_mode`. Any other driver, or
  none, takes its own client settings as given.
- A kafka cdc source reads the SASL user from `username`, as a kafka delivery
  does, so one `driver: "kafka"` entry serves both; `user` is read only from
  an entry that states no driver.
- A catalogs file maps a catalog's name to its entry: `kind`, `warehouse`,
  `access` (`read`, the default, or `readwrite`), `properties`,
  `propertiesRef`, `egress`, and `landing` and `also`, which belong to Artio
  Run and are accepted and ignored here. Properties pass through to the
  catalog, except `rest.tls.skip-verify` (below), which is accepted only in
  `properties`: it is a setting, not a secret, and the run must see it to
  record it.
- A file that cannot be read or parsed, or that is not an object, is an
  error; it is never taken for an empty file.

The PySpark engine reads the same connections file with the same lists and
refuses the same way (`MALFORMED_CONNECTIONS`, naming the file and the key).
It does not resolve secret references, so an entry with `urlRef` or
`propertiesRef` is refused there rather than run without the value; give it
in `url` or `properties` (the file is a mounted secret), or run the pipeline
on artio-etl. `basePath`, when given, is a file source's base, as here. Its
catalogs file is a different, Spark-options format, read strictly by that
engine.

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

A REST catalog's `rest.tls.skip-verify` is `true` or `false` (any case);
anything else is refused (`UNSUPPORTED_CATALOG`) before anything is read.
`true`, not verifying the catalog server's certificate, is the customer's
choice for its own catalog: it is allowed, recorded in the run's result
(`transport`, and `catalogs` on `serve`'s `/metrics`) and warned on stderr.
It comes only from the catalogs file: a catalog server's `/v1/config` that
sets it `true` is refused when the catalog is opened, as is one that moves
`oauth2-server-uri` or `uri` to another scheme or host than the entry names.
A REST catalog whose `uri` or token endpoint is plain `http://` while the
entry carries a `credential`, `token` or `header.Authorization` is refused
(`UNSUPPORTED_CATALOG`): the credential is Artio's and would cross the
network in the clear. A literal loopback address is accepted with
`ARTIO_ALLOW_LOOPBACK_HTTP=1`, for a development or test catalog on this
host. The catalog client follows the process's proxy rule
(`HTTPS_PROXY`/`NO_PROXY`, as every other HTTP client here).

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
W=./pipelines        # your documents, connections.json and catalogs.json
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

Point `--warehouse` at a directory of your own.

On a Linux host that runs pipelines back to back in one process, set transparent
huge pages on (`/sys/kernel/mm/transparent_hugepage/enabled` at `always`). The
engine collects at its phase boundaries so that a run's resident set stays near
what it holds; after each collection the runtime returns the freed pages, and
the next phase faults them back in, which with 4 KB pages costs the second and
later runs in a process 1.5 to 2x on the window shapes at 50M rows (docs/RIVALS.md,
sixteenth round). With huge pages the same build runs every rep at the first
rep's time. A process that runs one pipeline, as `artio-etl run` does, is not
affected either way.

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

`ci/check.sh` needs network access to the Go module proxy (the modules
`go.mod` pins, and the toolchain it names if the local Go is older); for an
air-gapped run, fill the module cache first and run it with `GOPROXY=off`.
It also fetches artio-ingest's `docs/config-keys.json` from
raw.githubusercontent.com (at `ARTIO_INGEST_CONFIG_KEYS_REF`, default
`main`) to compare with its copy, and fails if it cannot.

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
  | sqlserver | SQL Server 2022 with the Agent | `cdc_mssql_live_test.go`, `cdc_mssql_bench_test.go` |
  | oracle | Oracle Database 23ai Free (`gvenzl/oracle-free:23-slim`), archive and supplemental logging | `cdc_oracle_live_test.go`, `internal/cdc/oracle/live_test.go` |
  | clickhouse | ClickHouse 26.9 | `batch_clickhouse_live_test.go` |
  | trino | Trino 484, plain and https with a password file | `batch_trino_live_test.go`, in UTC and Asia/Kolkata |
  | pyspark | Spark 4.2 with the Iceberg Spark 4.2 runtime built from the pinned commit | `pyspark/` tests and `scripts/engine_diff.py --require-iceberg` |

  `sh ci/live.sh <job>` runs one on an amd64 machine with Docker.

Not run in CI: the throughput benches (`*_BENCH`), the scale tests `-short`
skips, Snowflake and Databricks CDC, the Glue, BigLake and Unity catalogs,
the Hive Metastore suites (`ARTIO_HIVE_TEST_URI`), DB2 and Teradata (no
images to run), Kubernetes, and the UI end to end in a browser.

The cloud catalogs ran live outside CI, in artio-ingest's platform demo
(`deploy/platform-demo/GUIDE.md` sections 8 to 10, `GUIDE-previous.md`
section 5k): this engine, in a pod, built the bank's silver and gold with
Glue on EKS, BigLake on GKE, and Unity Catalog and Apache Polaris on AKS,
the same pipelines with only the catalog's name changed, and the customer
dimension's history continuous across all of them.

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
| `internal/sources` | JDBC reads with the projection pushed down, Iceberg catalogs (hadoop, rest — also as polaris and unity — glue, biglake, hive, sql) and their access declaration |
| `internal/targets` | landed files, and the Iceberg writer: append, overwrite (optionally filtered), and the scd2 history merge — close-and-insert, soft deletes, both encodings, streaming |
| `internal/aggregate` | grouping and the 41 registered aggregates |
| `internal/guards` | `when` conditions, and why an unresolvable one errors |
| `internal/quality` | rules, tolerance, and the dead-letter's evidence columns |
| `internal/runner` | a batch run: wires the planned nodes, joins and targets, quality gates and dead letters |
| `internal/plan` | what is decided before a row is read: streaming or materialised, schemas, pushdown, and the capability check that refuses what it cannot honour |
| `internal/execute` | what runs a node: projection, filters, parallel pools, generators, streamed aggregates, window execution |
| `internal/window` | window function evaluation |
| `internal/cdcserve` | the resident CDC mode (`serve`, `replay`, `cdc status`) |
| `internal/memory` | the `--memory` ceiling, and the spill directory joins and merges write through |
| `internal/observe` | the run's last-run gauges, and the Pushgateway push |
| `pyspark/` | the PySpark engine, which reads the same schema; see "Two engines, one document" |
| `cmd/difflake` | writes small Iceberg tables from JSON, for the differential run's example inputs |

`docs/ARCHITECTURE.md` has the package map and the dependency rule, which
`internal/archcheck` enforces.

Decisions with reasoning behind them are in `docs/adr/`: catalog access and
cloud writes (0001), how a merge is encoded and why history survives compaction
(0002), and how an `scd2` load declares the way deletions arrive (0003).

## Connection credentials

A committed connections file should hold `urlRef` (and `propertiesRef` for
individual driver properties) rather than `url`: a credential reference —
`env:NAME`, `file:/path`, `vault:<mount>/data/<path>#<key>`,
`awssm:<name>#<key>`, `azkv:<vault>/<secret>` — that the engine resolves at
run time against the backends the environment configures. See the
[artio-secrets README](https://github.com/xogtatech/artio-ingest/tree/main/artio-secrets).

`env:NAME` is read from the owner-only file (mode 0400 or 0600) that
`NAME_FILE` names. The plain variable `NAME` is refused, with an error that
names `NAME_FILE`, unless the run is given `-allow-env-secrets` or
`ARTIO_ALLOW_ENV_SECRETS=1` is set; opted in, each variable used is warned
about once. The backends' own secrets (`VAULT_TOKEN`, `VAULT_SECRET_ID`,
`AWS_SECRET_ACCESS_KEY`, `AZURE_CLIENT_SECRET`) follow the same rule.
`-require-secret-files` is accepted and is the default. A variable a library
reads for itself (`PGPASSWORD`, the cloud SDKs' own) is outside the rule.

## Documentation

| page | what it holds |
|---|---|
| [`docs/SUPPORTED.md`](docs/SUPPORTED.md) | the supported contract, generated from the code that enforces it |
| [`docs/SPARK-DIFFERENCES.md`](docs/SPARK-DIFFERENCES.md) | every known difference from Spark, with workarounds |
| [`docs/CDC.md`](docs/CDC.md) | change data capture: drivers, setup, exactly-once, verification matrix |
| [`docs/PARITY.md`](docs/PARITY.md) | function-by-function parity with Spark, and the decisions behind it |
| [`docs/CONFORMANCE.md`](docs/CONFORMANCE.md) | how the two engines are kept in agreement |
| [`docs/MEMORY.md`](docs/MEMORY.md) | `--memory`, spilling and the throughput flags |
| [`docs/RIVALS.md`](docs/RIVALS.md) | measurements against DuckDB, Polars and Spark |
| [`docs/ROADMAP.md`](docs/ROADMAP.md) | what is planned |
| [`docs/adr/`](docs/adr/) | architecture decisions |
| [`docs/history/README-history.md`](docs/history/README-history.md) | the dated narrative this README used to carry |
| [`SECURITY.md`](SECURITY.md) | reporting a vulnerability |

## Function counts, and what each one measures

These are the only function counts this repository states. Every other page
quotes them from here. Each is derived from the code or from a committed test
file, not from a list kept by hand.

| count | what it measures | where it comes from |
|---:|---|---|
| **410** | Functions in Spark 4.2's catalogue: the reference list, not something this engine implements | `schemas/transform-registry.spark.json` |
| **312** | Scalar functions this engine implements | `transforms.Names()`; `go test ./internal/transforms -run TestDumpNames` with `DUMP_TRANSFORMS=<file>` |
| **282** | Of those 312, the ones Spark's catalogue lists under the same name, so 282 of Spark's 410. The other 30 are spellings the catalogue lists differently or not at all (`mod`, `div`, `like`, `try_cast`, `now`, `uuid`, `sha256` and their kin) | `scripts/coverage_transforms.py` |
| **254** | Scalar functions that are **conformance-tested**: differential against answers a real Spark 4.2.0 produced, in 2,099 cases. 235 of them are in Spark's catalogue under the same name; the other 19 are aliases and SQL forms | `testdata/conformance/cases.json`, `spark.golden.json`; the gate is `internal/conform` |
| **58** | Scalar functions with unit tests only: the array, map and higher-order forms, the Avro and JSON codecs, the clock and UUID functions and a few aliases. That is 312 − 254 | as above |
| **16** | Window functions, all differential against Spark 4.2.0: 180 cases over 12 datasets, 2,160 answers | `transforms.WindowNames()`; `internal/transforms/testdata/window_spark_oracle.json` |
| **41** | Aggregates (with their Spark aliases), each swept against Spark 4.2. CI checks that every one has a case in the sweep; the sweep itself (`cmd/aggconform` against `scripts/spark_agg_eval.py`) is run by hand | `aggregate.Supported`; `scripts/gen_agg_cases.py`; `docs/PARITY.md` §8 |
| **22 + 6** | Whole documents run through **both engines** and compared row for row: 16 generated shapes, the 4 `examples/` and 2 wide-decimal documents (`scripts/engine_diff_docs/`), plus 6 multi-batch merge scenarios (scd2, cdc hard and soft, append, overwrite, filtered overwrite) compared after every batch. All match | `scripts/engine_diff.py`; `scripts/engine_diff_known.json` |
| **328** | What the UI's function picker offers: 312 scalar plus 16 window | `schemas/transform-registry.json` |

Of Spark's 410, this engine therefore covers 291: the 282 scalar functions
and 9 of Spark's window functions, which live in the window engine. Of the
answers that differ from Spark, 269 are pinned in
`testdata/conformance/known-divergences.json`. All of them are differences of
type, not value, except `hash` over an `INT` column and 12 `sentences()`
cases, where Unicode UAX #29 and the JVM's break rules segment text
differently and both answers are pinned. They are described in
[`docs/SPARK-DIFFERENCES.md`](docs/SPARK-DIFFERENCES.md), which lists every
known difference from Spark. `docs/PARITY.md` has the per-function detail.

## Platform releases

This repository keeps its own semver releases. Artio is also released as one
platform, tagged on [artio](https://github.com/xogtatech/artio): `v1.0.0`
for GA, `v1.0.0.100` for its first service pack, `v1.0.0.101` for that
service pack's first cumulative hotfix. Every artifact of one platform drop
carries `<this repository's version>.<platform>.<service pack>-<build>`, the
way Cloudera Runtime's hadoop-common `3.1.1.7.3.1.700-158` does: v1.5.1 in Artio 1.0.0 GA, build 1, is `1.5.1.1.0.0.0-1`, and v1.7.4 in its first service pack is `1.7.4.1.0.0.100-<build>`.
`artio-etl -version` prints it (stamped at link time into
`internal/version.Version`). Go module tags and the PySpark package keep
plain semver.
The build number and every part's release are in the umbrella's
`platform.json`; `scripts/platform.py` there prints each full version.

## Licence

**Business Source License 1.1**, converting to Apache-2.0 four years after each version's first public release. You may
read, modify and run it anywhere for development, testing and evaluation.
Production use is free for an organization that, with its affiliates, has
fewer than 50 employees and less than US$50 million in annual revenue; any
other production deployment needs a commercial licence from Xogta Technologies
Limited, and no one may offer it as a hosted service under the grant. See
[LICENSE](LICENSE).

Some functions are ports of third-party code — Apache Spark (Apache-2.0) and
ReproBLAS (BSD) — so that their answers match bit for bit. [NOTICE](NOTICE)
lists each one by file, and
[THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) carries the licence text
those sources require.
