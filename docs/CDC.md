# Change data capture

`artio-etl serve` reads a database's change log, or a Kafka topic that carries
one, and keeps an Iceberg table equal to the source: a snapshot of what is
there, then every change after it, with no gap and no duplicate, and a restart
at any instant (including `kill -9`) resumes from the table itself.

Nine drivers ship: `postgres`, `mysql`, `oracle` and `mongodb` (read from the
database's own log), `sqlserver`, `changetable`, `snowflake` and `databricks`
(polled: the database keeps the changes in a table or a feed and the driver
reads them on an interval) and `kafka` (a transport that carries a log someone
else wrote). This page says what each guarantees, how to set each up, and, in
the [verification matrix](#verification-matrix), which claims have been run
against a real server and which have not.

**Three drivers have not been run against a live system of their own kind.**
`snowflake` and `databricks`: their live suites are written and have not
been run. `changetable`: it is proved on Postgres 16, with triggers
filling the change tables in the layouts it reads, but DB2 and Teradata
themselves were not run (no arm64 images), so the `db2-sqlrep` preset is
checked against a hand-written fixture and not against ASN Capture. For
snowflake and databricks "unit" in the matrix is all the evidence there is:
tests over a fake `database/sql` driver, which prove what the driver does with
an answer and the SQL text it sends, not that the server sends that answer.
`sqlserver` has run: its live suite passed against SQL Server 2022 (CU27-GDR,
16.0.4315.2, Developer Edition on Linux) on an x86-64 host, after the first run
found and fixed a defect that made a stream started right after
`sp_cdc_enable_table` never deliver a change (see the SQL Server section).

Every driver except `snowflake` and `databricks` now runs its live suite
nightly in `.github/workflows/live.yml` (`ci/live.sh`), where a test that
skips fails the job: `postgres` and `changetable` (both on PostgreSQL 16),
`mysql`, `mongodb` (the oplog roll-over included), `kafka` (Redpanda),
`sqlserver` (SQL Server 2022 with the Agent) and `oracle` (23ai Free).

Contents: [What CDC is here](#what-cdc-is-here) ·
[Declaring it](#declaring-it) · [Exactly-once](#exactly-once) ·
[Ordering](#ordering-per-driver) · [Drivers](#drivers) ·
[Operations](#operations) · [Maintenance](#maintenance) · [Error catalogue](#error-catalogue) ·
[Verification matrix](#verification-matrix) · [Throughput](#throughput) ·
[Not built](#not-built)

## What CDC is here

A `cdc` source is a block whose rows are *changes*: each one an insert, update
or delete of a row of one table (a collection, a topic), in the order the
source committed them. The block's columns are the projection of the changed
row, transforms included, so whatever a batch run would do to a column,
including a tokenizing transform the host supplies, happens to every change on
its way to the target. The block feeds one thing: a merge into an Iceberg
table. A join or an aggregate over it is refused by name (`CDC_STREAM_JOIN`),
as is a batch block in the same document (`CDC_MIXED_DOCUMENT`), because a
stream runs until stopped and a join needs both sides at one instant.

A document with a cdc block runs under `serve`, never `run`
(`CDC_REQUIRES_SERVE`). It needs contract version 1.9.

Each change also offers three columns to the projection and the target:

| column | meaning |
|---|---|
| `_cdc_op` | `I`, `U` or `D` |
| `_cdc_seq` | the change's log position as one number. It never decreases along the changes of one key, which is all a sequence column needs. Postgres (LSN), MySQL (transactions executed, or binlog file and position), Oracle (the commit SCN), MongoDB (cluster time and increment) and SQL Server (the commit LSN packed into 63 bits) are one total order of the table; the polled drivers use their own mark (a change table's sequence, a Delta table version, a timestamp for Snowflake); **Kafka's is the record's offset inside its partition**, ordered only within a partition, which is where one key lives. |
| `_cdc_ts` | the source transaction's commit time (Kafka: the Debezium source timestamp, else the envelope's, else the record's) |

## Declaring it

The common shape, then one source block per driver. Fields that belong to a
driver are refused (by the Go validation and by `schemas/pipeline.schema.json`
alike) on every other driver.

```json
{ "version": "1.9",
  "pipeline": { "name": "orders_cdc",
    "blocks": [ { "name": "orders",
      "source": { "kind": "cdc", "connection": "pg", "driver": "postgres",
                  "table": "public.orders", "publication": "artio_pub", "slot": "artio_orders" },
      "columns": [ { "name": "id", "type": "bigint", "keep": true },
                   { "name": "customer", "type": "string", "keep": true,
                     "transform": { "fn": "upper" } },
                   { "name": "amount", "type": "bigint", "keep": true } ] } ],
    "joins": [],
    "targets": [ { "block": "orders", "format": "iceberg", "catalog": "lake", "table": "cdc.orders",
      "load": { "mode": "cdc", "keys": ["id"], "operationColumn": "_cdc_op", "sequenceColumn": "_cdc_seq",
                "operations": { "insert": ["I"], "update": ["U"], "delete": ["D"] },
                "deleteMode": "hard" } } ] } }
```

`load.mode` is `cdc` (the current row of each key; `deleteMode` hard or soft)
or `scd2` (every version, deletes closing the open one; `deletes.detectedBy`
must be `operation`). Anything else is `CDC_TARGET`, as is `quality` on a cdc
target: a change stream has no whole dataset for it to apply to, and a rule
that would not be applied is not accepted.

The names the merge reads (`keys`, `trackedColumns`, `operationColumn`,
`sequenceColumn`, `deletes.operationColumn`) are checked against what the block
projects: the columns it marks `keep` (by output name, compared exactly as the
merge finds them), or every column it declares when it marks none, and the
change columns (`_cdc_*`) the merge asks for. One it does not project is
refused by `validate`, and by `serve` and `replay` before a catalog, connection
or secret is resolved, with `COLUMN_NOT_FOUND` and the message a batch node's
filter gets: the pointer, the target that names it, the column, and the block
that reads it but does not keep it when one does. No value is in it.

Fields every cdc source takes:

| field | meaning |
|---|---|
| `snapshot` | `initial` (default): read the existing rows when the target holds no committed offset. `never`: start at `startAt`, or at the log's current end. `when-needed`: initial, and read them again when the log no longer holds the offset the target committed. |
| `startAt` | where a `snapshot: never` stream begins; exactly one of `lsn`, `timestamp` (RFC 3339), and per driver `gtid`/`binlog` (mysql) or `position` (kafka). With any snapshot mode other than `never` it is refused, except Kafka's `position`, since a topic is its own history. |
| `onNewColumn` | `add` (default): a column added to the source mid-stream reaches the target as a nullable column. `ignore`: the projection stays as declared. |

One source block per driver:

```json
{ "kind": "cdc", "connection": "pg",  "driver": "postgres",
  "table": "public.orders", "publication": "artio_pub", "slot": "artio_orders" }

{ "kind": "cdc", "connection": "my",  "driver": "mysql",
  "table": "shop.orders", "serverId": 4711 }

{ "kind": "cdc", "connection": "ms",  "driver": "sqlserver",
  "table": "dbo.orders", "captureInstance": "dbo_orders", "pollInterval": "500ms" }

{ "kind": "cdc", "connection": "mg",  "driver": "mongodb",
  "table": "shop.orders", "fullDocument": "whenAvailable" }

{ "kind": "cdc", "connection": "ora", "driver": "oracle",
  "table": "APP.ORDERS", "pdb": "FREEPDB1", "pollInterval": "1s", "heartbeatInterval": "1m" }

{ "kind": "cdc", "connection": "ct",  "driver": "changetable", "layout": "db2-sqlrep",
  "table": "SHOP.ORDERS", "pollInterval": "1s" }

{ "kind": "cdc", "connection": "sf",  "driver": "snowflake",
  "table": "SHOP.ORDERS", "pollInterval": "10s" }

{ "kind": "cdc", "connection": "dbx", "driver": "databricks",
  "table": "main.shop.orders", "pollInterval": "10s" }

{ "kind": "cdc", "connection": "rp",  "driver": "kafka",
  "topic": "shop.public.orders", "format": "debezium", "onBadRecord": "fail",
  "consumerGroup": "artio-orders", "snapshot": "never", "startAt": { "position": "earliest" } }
```

Driver fields and who may carry them:

| field | driver | default |
|---|---|---|
| `publication`, `slot` | postgres (both required) | none |
| `serverId` | mysql | derived from block and table, stable across restarts |
| `captureInstance`, `pollInterval` | sqlserver | the table's only (else newest) instance; `1s`, at least `50ms` |
| `pollInterval` | oracle (`1s`, at least `50ms`), changetable (`1s`), snowflake and databricks (`10s`, at least `1s`: each poll is a billed warehouse query) | per driver |
| `pdb`, `heartbeatInterval` | oracle: the pluggable database that holds the table; how often an idle stream commits the SCN it has mined to (at least `1s`, `0` for never) | none; `1m` |
| `changeTable`, `layout`, `opColumn`, `seqColumn`, `txColumn`, `orderColumn`, `tsColumn`, `beforePrefix`, `beforeRow`, `baseTable`, `ops` | changetable (see its section) | per layout |
| `fullDocument` | mongodb: `updateLookup`, `whenAvailable`, `required` | `updateLookup` |
| `topic`, `format`, `onBadRecord`, `consumerGroup` | kafka (`topic` required; `format` `debezium` or `json`; `onBadRecord` `fail` or `skip`; `consumerGroup` optional) | `debezium`, `fail`, none |
| `startAt.gtid`, `startAt.binlog` | mysql | |
| `startAt.position` | kafka: `earliest`, `latest` | `earliest` |

**How a field reaches its driver.** The contract's typed fields are the
user-facing shape and are validated first. The runner copies the ones that are
set into `cdc.Config.Options`, a `map[string]string` keyed by the contract's
own field names (`startAt.gtid` and so on), and a driver reads the keys it
knows through accessors that return `CDC_OPTION_MISSING` or
`CDC_OPTION_INVALID` naming the driver and the option. A map and not a struct
per driver, so the core, the runner and the nine drivers share no type beyond
the map: a driver builds and tests without the contract package, and a new
driver's option is added by naming it, not by growing a type every other driver
is compiled against. Only `publication` and `slot` stay as `Config` fields, and
only Postgres reads them.

**Columns on a source that cannot be introspected.** A MongoDB collection and
a Kafka topic have no schema, so each column the block projects declares its
type; one that does not is refused before anything connects
(`CDC_COLUMN_TYPE_REQUIRED`). Postgres, MySQL and SQL Server read the table's
own types, and a declared type wins over the database's, as on a table read.

**Refused on a cdc block**, by name (`CDC_UNSUPPORTED_BLOCK`): `filters`,
`limit`, `generator`, `when`, `quality`, and a window function in a transform.
A change stream has no whole dataset for them to apply to.

## Exactly-once

The mechanism, in the order things happen:

1. **The offset is inside the Iceberg commit.** A batch's merged rows and the
   offset the batch ends at are written in one Iceberg commit, which is atomic:
   the table holds the batch and its offset, or neither. The offset is a
   table property (which survives a commit that makes no snapshot, and is what
   a restart reads) and is also in every snapshot's summary under
   `artio.cdc.<block>.offset`.
2. **Watermark properties shared with artio-load.** Every snapshot summary
   also carries `artio-load.watermark-column = cdc:<driver>` and
   `artio-load.watermark-value = <the offset's text>`, the properties the rest
   of the estate already reads as a source watermark (artio-load's
   `LatestWatermark`: newest snapshot first, value opaque). artio-run and
   artio-load see a CDC position the way they see a SQL watermark.
3. **Resume from the table.** On start the runner reads the offset from the
   table, never from a side file or from the source's own bookkeeping. If the
   source can still serve it, the stream resumes there. If the log no longer
   holds it, the run stops with `CDC_POSITION_UNAVAILABLE`, unless the block
   says `snapshot: when-needed`, which reads the table again.
4. **Ack after commit.** Only once the commit has succeeded does the runner
   call the connector's `Ack`. Where the source holds the log for the
   consumer (a Postgres slot) the ack lets it recycle the WAL; where it keeps
   the log on its own clock (MySQL binary logs, the MongoDB oplog, SQL
   Server's cleanup job, Kafka retention) the ack only advances what the
   connector resumes from after a reconnect, and a Kafka `consumerGroup`, if
   named, is told for observability. The source's position can therefore lag
   the table but never lead it.
5. **Per-key collapse.** A batch is cut only between source transactions and is
   reduced to the final state of each key before it is merged (last write wins,
   a delete that is last stays a delete, an update that moves a row to a new
   key is the old key's delete and the new key's insert). Two rows with one
   key never reach the merge together.

A crash at any point leaves the stream at or behind the table. A batch the
source sends again, because its own position lagged, is dropped when the
committed offset already covers it.

**The snapshot** is the same idea. It is written as appends while the table
carries `artio.cdc.<block>.snapshot = in-progress` and no offset; the offset
is committed last, with `complete`. A restart in the middle starts the
snapshot again from an empty table. A table that already holds rows and has no
offset is refused (`CDC_TARGET_NOT_EMPTY`), since the rows are not this
stream's to overwrite.

### Caveats

- **Historized (scd2) targets see one version per key per batch.** Two
  changes of one key inside one batch are one version, so the history is as
  fine as the batch window (`--batch-rows`, `--batch-interval`; default 10,000
  changes or 1 second). A truncate into a historized target is refused
  (`CDC_TRUNCATE_UNSUPPORTED`). Replaying into one is refused
  (`CDC_REPLAY_HISTORIZED`).
- **Replay window.** After a crash the source may send again what the table
  already holds; that is dropped by the covered-offset check and costs nothing
  but time. A deliberate `replay --from` is different: it re-applies old
  changes over a newer state, so for the keys changed since that position the
  target moves *back* in time and converges forward again as the replay
  catches up. A reader of the table in that window sees older state than it
  saw before. Replay into a `cdc` (replace) target only.
- **A large transaction is one commit, whatever its size.** A batch never
  splits a source transaction. With `--memory` one that is too large for its share
  goes to disk and is applied from there, still in one Iceberg commit (see
  [Memory](#memory)); without it, it is held in memory until it is merged. No
  driver streams the changes of a transaction that has not yet committed.
- **The SQL Server snapshot overlaps the stream.** Its starting position is
  the capture job's high-water mark read before the snapshot, so changes
  between the mark and the snapshot are in both and applied twice. A `cdc`
  target absorbs that (idempotent); what it does to an scd2 target has not
  been run.
- **Kafka's boundaries are records, not transactions.** A batch may hold part
  of what the source database committed as one transaction.

## Ordering per driver

Within one connector (one table, collection or topic of one block):

| driver | guarantee |
|---|---|
| postgres | transactions in commit order (the slot's order), statements in order inside a transaction. A batch never holds part of a transaction. |
| mysql | transactions in binary log order, statements in order inside a transaction; a batch never holds part of one. The offset is the executed GTID set (without GTIDs, a file and position: a weaker guarantee, because a position names a place in one server's log). |
| oracle | transactions in commit-SCN order (`COMMITTED_DATA_ONLY`), statements in redo order inside a transaction; a batch never holds part of a transaction, and transactions that committed at one SCN are one group. A rolled-back transaction never appears. |
| sqlserver | transactions in commit-LSN order, rows within a transaction in `__$seqval` order; a batch never holds part of a transaction. Latency is bounded below by the capture job's own latency (5 s by default) plus `pollInterval`. |
| mongodb | oplog order by cluster time; the events of one multi-document transaction share a cluster time and arrive together. The offset is a resume token. |
| changetable | rows in the change table's sequence order (an integer, a timestamp or a binary value; a transaction's rows share the transaction column); a batch never splits a transaction group. Only as good as the capture that fills the table: a sequence assigned before commit lets a slow transaction commit a row below the mark. |
| snowflake | per key only. `CHANGES` exposes no transaction boundaries and no per-row commit time, so a batch ends on a poll boundary and `_cdc_ts` is the poll's timestamp. |
| databricks | per Delta commit version: the rows of one `_commit_version` are one transaction and a batch never splits one; update pre and post images are paired by key. |
| kafka | per partition, offset order; across partitions, none. The target equals the source per key only when each key's changes are in one partition, which holds when the producer keys records by primary key (Debezium does). A producer that spreads one key over partitions can have a later change overtaken by an earlier one, and the connector cannot detect it. Reads are read-committed. |

What a reader of the target can observe is the source's state as of a
transaction boundary (Kafka: a record boundary), never the middle of one.

## Drivers

The sections are in one order: the log-based drivers (postgres, mysql, oracle,
mongodb), the polled ones (sqlserver, changetable, snowflake, databricks), then
the transport (kafka). Each section: prerequisites, the setup commands, what is refused and the code it
is refused with, type mapping, the snapshot, known limits. Every refusal names
the statement that fixes it where there is one.

### Postgres

**Prerequisites.** Postgres (tested on 16) with `wal_level=logical`, a free
replication slot and walsender, a login with `REPLICATION` and `SELECT` on the
table, and a primary key (or a replica identity that gives the target's merge
keys).

```sql
-- postgresql.conf (restart): wal_level = logical, max_replication_slots >= 1, max_wal_senders >= 1
CREATE ROLE artio LOGIN REPLICATION PASSWORD '...';
GRANT SELECT ON public.orders TO artio;
CREATE PUBLICATION artio_pub FOR TABLE public.orders;   -- created for you if the login may
-- only when the table has no primary key, or the merge key is not it:
ALTER TABLE public.orders REPLICA IDENTITY FULL;
```

**Refusals.** `CDC_PUBLICATION` (does not publish every insert, update and
delete), `CDC_NOT_PUBLISHED` (the table is not in the publication; the message
has the `ALTER PUBLICATION`), `CDC_SLOT_ACTIVE` (another process holds the
slot), `CDC_REPLICA_IDENTITY` (an update or delete would not carry the merge
keys; the message has the `ALTER TABLE`), `CDC_TOAST_UNCHANGED` (an update left
out an unchanged out-of-line value; fixed by `REPLICA IDENTITY FULL`),
`CDC_TYPE_CHANGED`, `CDC_KEY_DROPPED`, `CDC_POSITION_UNAVAILABLE` (the slot is
gone or lost its WAL to `max_slot_wal_keep_size`), `CDC_TRUNCATE_UNSUPPORTED`
for a historized target.

**Type mapping** (a declared column type wins). integers → `bigint`; floats →
`double`; `numeric(p,s)` → exact `decimal(p,s)` when it fits the engine's
decimal, else `string` with every digit; `bool`, `date`, `timestamp`,
`timestamptz` (as UTC) to their kinds; everything else (`json`, `uuid`,
arrays, ranges, ...) → `string`, its text form. A value that does not parse as
its declared type reads as null, as a table read treats one.

**Snapshot.** The slot is created with `EXPORT_SNAPSHOT`; the table is read in a
`REPEATABLE READ` transaction at that exported snapshot, and the stream starts
at the slot's consistent point. Rows plus changes after it are the table's whole
history, with no gap and no overlap.

**Known limits.** pgoutput only; one slot per stream, and an unconsumed slot
holds WAL on the server, so a stopped stream that is never restarted must have
its slot dropped (`SELECT pg_drop_replication_slot('artio_orders')`); in-progress
transactions are not streamed; DDL is not replicated by pgoutput, so a
changed column shows up as a changed relation message (an added column flows,
a type change is refused).

### MySQL

**Prerequisites.** MySQL 8.4 (the version this was tested on), InnoDB, row
logging with full images, GTIDs recommended.

```sql
-- my.cnf: log_bin, server_id (non-zero), binlog_format=ROW, binlog_row_image=FULL,
--         gtid_mode=ON, enforce_gtid_consistency=ON, binlog_row_metadata=FULL (recommended)
CREATE USER 'artio'@'%' IDENTIFIED BY '...';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'artio'@'%';
GRANT SELECT, LOCK TABLES ON shop.* TO 'artio'@'%';
```

The connector registers as a replica with `serverId` (default: derived from the
block and table, so a restart replaces its own registration). The server's own
id is never reused.

**TLS.** The connection URL's `tls=` (or `ssl-mode=`) value, in any case:

| Value | Connection |
|---|---|
| absent, `false`, `disable`, `disabled` | no TLS |
| `true`, `required`, `verify_ca`, `verify_identity` | TLS, the server's certificate and name verified |
| `skip-verify`, `preferred` | TLS without verifying the server: allowed, because the server is the customer's, but recorded and warned |

Any other value is refused (`CDC_OPTION_INVALID`), naming it: a typo never
turns verification off. Each block's report on `/metrics` carries
`transport` (`tls`: `off`, `verified` or `unverified`, with a note), and an
unverified connection logs a warning when the block starts.

**Refusals.** `CDC_BINLOG_DISABLED`, `CDC_BINLOG_FORMAT` (not ROW; the message has
`SET GLOBAL binlog_format = 'ROW'`), `CDC_ROW_IMAGE` (`binlog_row_image` not
FULL, or `binlog_row_value_options` PARTIAL_JSON; the message has the `SET
GLOBAL`), `CDC_ENGINE` (not InnoDB), `CDC_GENERATED_COLUMN` (a VIRTUAL generated
column the binlog does not carry), `CDC_PRIVILEGE` (the message has the
`GRANT`s), `CDC_SNAPSHOT_LOCK` (a writer's transaction kept the brief table lock
from being taken for 60 s), `CDC_TYPE_CHANGED`, `CDC_KEY_DROPPED`,
`CDC_TABLE_DROPPED`, `CDC_TABLE_RENAMED`, `CDC_DDL_UNSUPPORTED` (a DDL the
connector cannot follow without `binlog_row_metadata=FULL`), `CDC_CHARSET`,
`CDC_VALUE_OUT_OF_RANGE`, `CDC_POSITION_UNAVAILABLE` (binary logs purged).

**Type mapping.** `TINYINT`..`BIGINT`, `YEAR`, `BIT(n<=63)` → `bigint`
(`BIGINT UNSIGNED` above 2^63-1 is refused, not wrapped: declare the column
`string`, `double` or `decimal(20,0)`); `DECIMAL(p<=38,s)` → `decimal`, wider →
`string`; `FLOAT`, `DOUBLE` → `double`; `DATE` (`0000-00-00` is null);
`DATETIME` (wall clock carried as UTC) and `TIMESTAMP` (the instant) →
`timestamp`; `TIME` → `string` `[-]HH:MM:SS[.ffffff]`; `CHAR`, `VARCHAR`,
`TEXT`, `ENUM`, `SET` → `string` (utf8mb4, utf8mb3, ascii as is, latin1
converted, any other charset refused); `JSON` → compact JSON text; binary
types → raw bytes as `string`.

**Snapshot.** A consistent-snapshot transaction at the GTID set read under a
brief `LOCK TABLES ... READ` on that one table (writers wait for a few
milliseconds), then the stream from that set. Without GTIDs the position is a
file and offset, which is a weaker guarantee.

**Known limits.** One table per connector. Without
`binlog_row_metadata=FULL`, column names come from `information_schema` and
the table's DDL is followed by parsing it; the parser handles the common
`ALTER`s and refuses the rest. `serverId` collides if two engines pick the
same one.

### Oracle

**Run against Oracle Free 23ai** (`gvenzl/oracle-free:23-slim`, a container
database with the pluggable database `FREEPDB1`, in ARCHIVELOG mode); 19c and 21c
are what the mechanism was written for and have not been run. The wire library is
[go-ora](https://github.com/sijms/go-ora) (pure Go: no Oracle client, no
GoldenGate, no triggers, no change table).

**How it reads.** LogMiner, driven with SQL. Oracle 19c removed
`CONTINUOUS_MINE`, so LogMiner does not follow the log by itself: each *cycle*
the connector names the redo logs that cover the SCNs it has not read
(`V$ARCHIVED_LOG` for what is archived and still on disk, `V$LOG`/`V$LOGFILE`
for what is not archived yet; `DBMS_LOGMNR.ADD_LOGFILE`), starts a session over
the range (`DBMS_LOGMNR.START_LOGMNR` with `DICT_FROM_ONLINE_CATALOG`,
`COMMITTED_DATA_ONLY`, `NO_ROWID_IN_STMT`, `NO_SQL_DELIMITER`), reads
`V$LOGMNR_CONTENTS` filtered to the one table (`SEG_OWNER`, `TABLE_NAME` and the
pluggable database's `SRC_CON_ID`; insert, update, delete and DDL), ends the
session and waits `pollInterval` (default 1 s). `COMMITTED_DATA_ONLY` is what makes
a transaction arrive whole and in commit order, and never a rolled-back one
(a `ROLLBACK TO SAVEPOINT` inside a committed transaction is applied as Oracle
logged it: the statements and their undo, in order). The values come from
`SQL_REDO`, the SQL text LogMiner rebuilds; `internal/cdc/oracle/redo.go` parses
it (quoted identifiers, `''`, `TO_DATE`, `TO_TIMESTAMP`, `TO_TIMESTAMP_TZ`,
`HEXTORAW`, `UNISTR` with surrogate pairs, `EMPTY_CLOB`, `||`, statements Oracle
splits over several rows at 4000 bytes). An update's new row is its **before
image** (the `where` clause, which carries every column when the table logs
every column) with the `set` list laid over it.

**Offsets.** The commit SCN of the last transaction handed over:
`oracle:2149537`. Lag is a difference of SCNs, unit `scn` (Oracle advances the SCN
with every commit and on its own clock: an order, not a size). Transactions that
committed at the same SCN are one group, so a batch is never cut between them
(a restart skips what is at or below the offset). `_cdc_seq` is the commit SCN.
A transaction that **began before the stream's position and had not committed**
would lose its early statements across a restart, because LogMiner only returns
what it reads; the stream therefore reads each cycle from just before the
oldest transaction that holds a lock on the table (`V$TRANSACTION` joined to
`V$LOCKED_OBJECT`), and while one is open the offset carries that floor:
`oracle:2193217@2193106`. The order of the reads matters: the SCN, then the open
transactions, then the SCN the cycle ends at; reading the transactions after the end
SCN leaves a window, one round trip wide, in which a transaction commits and is cleaned
up while being neither listed nor before the end (the burst test below lost 8 of 1,600
transactions that way before the order was fixed). Compare and Covers look at the commit SCN alone; a
resumed stream starts mining at the floor and drops what is at or below the
commit SCN. A very long transaction is re-mined every cycle until it commits,
which costs the database; it is not buffered in the engine.

**What a cycle may treat as final.** Three things make `CURRENT_SCN` and the
open-transaction list an unsafe place to stop. The burst test lost transactions to
the second (in about one run in two on a Mac, and in a nightly CI run); the first
was shown by stopping LGWR, and the tests `TestLiveOracleACommitNotYetOnDiskIsNotSkipped`
and `TestLiveOracleATransactionTheListingMissedArrivesWhole` (`internal/cdc/oracle`)
reproduce both every time through test hooks:

- *Commits whose redo is not written yet.* A commit is complete in memory (out of
  `V$TRANSACTION`, visible to every session, below `CURRENT_SCN`) before LGWR has
  written its redo; the committing session waits for that afterwards (`log file
  sync`). LogMiner reads only what is written, so a cycle that mined to
  `CURRENT_SCN` passed over such a commit, and once a later one was delivered
  `COMMIT_SCN > offset` dropped it for good. A cycle therefore mines only to the
  **on-disk SCN** (`V$THREAD.LAST_REDO_CHANGE#`, the lowest of the open threads),
  below which every redo record is in the log files.
- *Transactions the list misses.* A transaction can be out of `V$TRANSACTION`
  before its commit SCN is taken: the burst test caught one, at a log switch, that
  the list did not show although its last statements and its commit were logged at
  SCNs after the list was read, so it was neither listed nor below the end and its
  first statements were below the floor. Its lock on the table is released only at
  the end of the commit, so the list starts from the table's locks (`V$LOCKED_OBJECT`
  left-joined to `V$TRANSACTION`): a lock whose transaction is not shown makes the
  list incomplete and the cycle keeps the floor it had. (The two views are not read
  at one instant, so a transaction starting or ending during the read does the
  same; it costs that cycle a wider range.) A snapshot and a stream starting at the
  end of the log probe until the list is complete.
- *The floor of a cycle that stops short of its probe.* A transaction that committed
  between the on-disk SCN and the probe's SCN is in neither, so the next cycle starts
  at the floor of the latest probe whose SCN the on-disk SCN has reached.

And a check that does not depend on any of that (should a list miss a transaction
all the same): `COMMITTED_DATA_ONLY` gives a row
its transaction's `START_SCN` only when the start is in the mined range, so a
transaction of the table that comes back without one began before the cycle's
start. The cycle then mines again from further back (twice as far each time, warning
in the log) before anything of that transaction is handed over, and refuses with
`CDC_POSITION_UNAVAILABLE` if the start is older than the oldest redo still on disk.
The cost: `LAST_REDO_CHANGE#` moves about every 3 s on 23ai (it is the checkpoint
progress record, not every LGWR write), so a change can wait up to that long after
its commit before a cycle reads it, and under a steady load the ranges cycles mine
overlap by about that much. The head that lag and "caught up" are measured against is the SCN of the
latest probe the cycles have read past, so `replay --exit-when-caught-up` still
reads a commit made just before it started.

**The idle heartbeat.** The offset above moves only when a transaction on the
table commits, and a restart mines from it, so a table nobody writes would leave
the offset at its last commit while the database keeps archiving redo; once the
archived logs that hold that SCN are deleted the stream cannot resume
(`CDC_POSITION_UNAVAILABLE`) although it lost nothing. So a mining cycle that
finds no change for the table, with nothing waiting in the batcher and **no
transaction open that began at or before the position**, commits its end SCN as
the offset, at most once per `heartbeatInterval` (default 1 minute, at least 1 s,
`0` for never). It is a commit of its own with no data and no snapshot (a table
property, `CDCSink.CommitOffset`), and it carries the floor the cycle computed
(`oracle:<end>@<floor>`), so a transaction that began after the position and is
still open keeps its statements: the offset is exactly what a batch's would be.
A transaction older than the position blocks it, which is the open-transaction
floor doing its job (a stream pinned by a day-long transaction is pinned by the
transaction, and its redo, not by idleness).

**Prerequisites.** All of them are checked at startup and refused with the
statement that fixes them.

```sql
-- as SYSDBA, once per database
SHUTDOWN IMMEDIATE
STARTUP MOUNT
ALTER DATABASE ARCHIVELOG;                      -- CDC_ARCHIVELOG
ALTER DATABASE OPEN;
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;       -- CDC_SUPPLEMENTAL_LOGGING (minimal, database level)

-- a container database is mined from CDB$ROOT with a common user (CDC_CONTAINER)
CREATE USER c##artio IDENTIFIED BY "<password>" CONTAINER = ALL;
GRANT CREATE SESSION, SET CONTAINER, LOGMINING TO c##artio CONTAINER = ALL;
GRANT SELECT_CATALOG_ROLE, EXECUTE_CATALOG_ROLE TO c##artio CONTAINER = ALL;   -- the V$ views and DBMS_LOGMNR
GRANT SELECT ANY TRANSACTION, FLASHBACK ANY TABLE, SELECT ANY TABLE TO c##artio CONTAINER = ALL;  -- or SELECT and FLASHBACK on the table
ALTER USER c##artio SET CONTAINER_DATA = ALL CONTAINER = CURRENT;  -- else V$PDBS and V$TRANSACTION show root only

-- per table, as its owner or a DBA
ALTER TABLE app.orders ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;   -- CDC_SUPPLEMENTAL_LOGGING
```

The narrowest login that was run (no catalog roles, no `ANY` privilege;
`TestLiveOracleTheDocumentedLeastPrivilegeUserStreams`) is `CREATE SESSION`,
`SET CONTAINER` and `LOGMINING`, `EXECUTE` on `SYS.DBMS_LOGMNR`, `SELECT` on
`SYS.V_$DATABASE`, `V_$LOG`, `V_$LOGFILE`, `V_$ARCHIVED_LOG`, `V_$TRANSACTION`,
`V_$LOCKED_OBJECT`, `V_$LOGMNR_CONTENTS`, `V_$PDBS` and `V_$THREAD`, `CONTAINER_DATA = ALL`,
and `SELECT` and `FLASHBACK` on the table; `SELECT ANY TRANSACTION`, which older LogMiner
documentation lists, was not needed on 23ai. A missing grant is refused with its `GRANT`.

Why every column: without it an update names only the columns it changed and a
delete only the key, and the target holds whole rows. Primary key logging covers
the merge key and is still refused (the message says so). Database-level
`SUPPLEMENTAL_LOG_DATA_ALL` is accepted in its place.

```json
{"kind": "cdc", "connection": "ora", "driver": "oracle", "table": "APP.ORDERS",
 "pdb": "FREEPDB1", "pollInterval": "500ms", "heartbeatInterval": "1m"}
```

with a connection `{"url": "oracle://<host>:1521/FREE", "properties": {"user": "c##artio", "password": "..."}}`
(the service of CDB$ROOT; `jdbc:oracle:thin:@//host:1521/FREE` is read too).
`pdb` names the pluggable database that holds the table; leave it out for a
non-container database. Names are folded to upper case as Oracle folds them,
unless quoted (`"\"MixedCase\""`); a column the block names keeps the block's
spelling, and one added later takes its case (lower when the block's are).

**Snapshot.** Read the current SCN from `V$DATABASE`, read the table
`AS OF SCN :scn` (a flashback query: one consistent instant however long the
copy takes and however much is written meanwhile, no lock, nothing held on the
writers), and mine from the next commit. No gap: every commit above the SCN is
mined. No overlap: every commit at or below it is in the rows. A table altered
in the last second or two cannot be read as of the present (ORA-01466); the
snapshot retries each second for 30 s. A copy that outlasts the undo is
`CDC_SNAPSHOT_TOO_OLD` (raise `UNDO_RETENTION`).

**Schema changes.** The DDL of the table appears in the log (`OPERATION_CODE`
5), in commit order with its rows. `ADD COLUMN` flows through: the block's
`onNewColumn` decides whether it reaches the target (a column the block does
not name takes the block's case). A type change is `CDC_TYPE_CHANGED`
(`VARCHAR2(50)` widened to `(100)` is not one; a `NUMBER` whose scale moves is),
a dropped key `CDC_KEY_DROPPED`, a dropped projected column `CDC_COLUMN_DROPPED`,
`DROP TABLE` `CDC_TABLE_DROPPED`, a rename `CDC_TABLE_RENAMED`, `TRUNCATE` a
truncate change (`CDC_TRUNCATE_UNSUPPORTED` into a historized target).
LogMiner mines with the **online catalog**, which only knows the table's current
definition: redo written before an `ALTER TABLE` is printed with positional
columns (`"COL 1"`, `"COL 2"`) and the stored bytes as `HEXTORAW`. The connector
reads those by position (`SEGMENT_COLUMN_ID`) and decodes Oracle's stored
formats itself (`NUMBER`'s base-100 mantissa, the seven-byte `DATE`, the
11- and 13-byte timestamps, transformed `BINARY_DOUBLE`, UTF-16 national text),
so a row written a second before an `ALTER` is not lost. A column added with a
`DEFAULT` reads as null in the changes written before it, as the redo has no
value for it.

**Types.**

| Oracle | engine | note |
|---|---|---|
| `NUMBER(p,0)`, p <= 18 | bigint | read as text and parsed, never through a float |
| `NUMBER(p,0)`, 18 < p <= 38, and `INTEGER` (`NUMBER(38,0)`) | decimal(p,0) | wider than a bigint, so an exact decimal |
| `NUMBER(p,s)`, s > 0, p <= 38 | decimal(p,s) | |
| `NUMBER`, `NUMBER(*,0)` (no precision) | string | every digit kept |
| `FLOAT`, `BINARY_FLOAT`, `BINARY_DOUBLE` | double | |
| `VARCHAR2`, `NVARCHAR2`, `CHAR`, `NCHAR`, `ROWID` | string | `CHAR` keeps its padding; Oracle's empty string is null |
| `DATE`, `TIMESTAMP(n)`, `TIMESTAMP(n) WITH TIME ZONE`, `... WITH LOCAL TIME ZONE` | timestamp (UTC) | a zone is normalized to the instant; a `DATE` is its wall clock read as UTC; the session is pinned to ISO formats and `TIME_ZONE = '+00:00'` |
| `RAW` | string (base64) | only when declared `string` |
| `CLOB`, `NCLOB`, `BLOB`, `LONG`, `XMLTYPE`, `INTERVAL`, spatial | refused | `CDC_UNSUPPORTED_TYPE` when the block projects it; left out (with a warning) when the block names its columns and does not |

A LOB is refused because LogMiner does not log its bytes in the change: an
insert shows `EMPTY_CLOB()`, the content arrives as a separate statement, and an
update that does not touch the column does not carry it. The declared type of
the block wins over the column's, as on every read.

**Refusals** (each names the statement that fixes it): `CDC_ARCHIVELOG`,
`CDC_SUPPLEMENTAL_LOGGING` (database or table; the table's message says why
primary-key logging is not enough), `CDC_PRIVILEGE` (names the `GRANT`s: `LOGMINING`,
`EXECUTE` on `DBMS_LOGMNR`, `SELECT` on each `V_$` view it could not read, `SET CONTAINER`,
`SELECT` and `FLASHBACK` on the table), `CDC_CONTAINER` (the connection is to a
pluggable database and not CDB$ROOT, or the named one is missing, closed, or invisible
without `CONTAINER_DATA`), `CDC_TABLE_NOT_FOUND`, `CDC_NO_KEY`, `CDC_COLUMN_NOT_FOUND`,
`CDC_GENERATED_COLUMN` (a projected virtual column: the redo never has it),
`CDC_UNSUPPORTED_TYPE`, `CDC_BEFORE_IMAGE_MISSING` (an update or delete that carries no
value for a column: the table stopped logging every column), `CDC_TYPE_CHANGED`,
`CDC_KEY_DROPPED`, `CDC_COLUMN_DROPPED`, `CDC_POSITION_UNAVAILABLE` (the archived logs
holding the position were deleted: before the stream started, or between a listing and the
read), `CDC_SNAPSHOT_TOO_OLD`, `CDC_CHARSET` (a database character set other than
AL32UTF8, UTF8, US7ASCII or WE8ISO8859P1, met only while reading redo that predates an `ALTER`).

**Known limits.**

- **A position needs its redo.** Archived logs are the database's to keep (RMAN
  retention, the recovery area); the connector reads what is there. The idle
  heartbeat keeps a running stream's committed offset near the head of the log,
  so retention shorter than the heartbeat interval plus a restart is what can
  still strand one, and a stream that is **stopped** for longer than the logs are
  kept cannot resume, as no stream could. A transaction left open on the table
  for longer than the retention pins the floor and strands it the same way.
  Replay with `snapshot: "when-needed"` re-reads the table in those cases.
- **Each cycle costs a `START_LOGMNR`, and that cost is the log size, not the change
  volume** (see Throughput below). Small online logs switch often under load; the
  numbers here were taken with 512 MB groups.
- **A long-open transaction is re-mined every cycle** (the floor above).
- **One table per block, from one redo thread's perspective.** Every thread of a RAC
  database is mined, but only a single instance has been run; a commit on one thread
  can become readable after a later commit on another, which the connector does not
  correct for (it warns at startup).
- **Dates before year 1** lose their era in `SQL_REDO`; none were seen.
- **Wide tables.** A statement over 4000 bytes arrives in several rows and is joined;
  a row of many large columns costs the before image twice (it is in the `where`).
- **Compressed or encrypted tablespaces:** TDE needs the wallet open for LogMiner to
  read; not tried.
- **Only 23ai Free was run.** 19c and 21c LogMiner differ in details (no `CDB`
  column before 12c, `V$LOGMNR_CONTENTS.SRC_CON_ID` from 12c); 12c+ is assumed.

**Latency and what a cycle costs.** A change is visible no sooner than its commit
plus one cycle: `pollInterval` (default 1 s; an idle table is polled at twice that
after ten empty cycles) plus what a cycle costs the database. A cycle is `ADD_LOGFILE`,
`START_LOGMNR`, one pass of LogMiner over the redo from the cycle's first SCN to now
(the read of `V$LOGMNR_CONTENTS`, where the time goes) and `END_LOGMNR`. Measured
on this machine, median of 11, on an idle database, from one second ago: **30 ms with
the image's 10 MB redo logs (listing and adding 8, START 9, read 12, END 2) and
121-132 ms with 512 MB logs (2, 3, 115-126, 1)**: an idle cycle cost four times
as much with the bigger files (the two were measured at different times, the log
size is the difference that was changed). From the first SCN of a log that was part-way through
(sequence 52 of 512 MB, after the bench's 1M changes): **2.6 s and 3.7 s**, which is
what a stream that is behind pays per cycle for the redo it has to read, and why
a stream that was down for a while catches up at LogMiner's read speed and not the
engine's. These costs are the database's; the engine's own work per change (parse,
decode, collapse, merge) is what the throughput below includes.

**Throughput.** One Mac (arm64), Oracle Free 23ai in a Colima VM with three 512 MB
redo groups, the engine a real subprocess on the host, `pollInterval` and the
batch interval 100 ms, a 100,000-row table, 1M changes (40% inserts, 40% updates,
20% deletes, 1,000 per transaction, one session) into a `merge-on-read` target,
equal to the source at the end (the bench is `ARTIO_CDC_ORACLE_BENCH=1`,
`internal/cdcserve/cdc_oracle_bench_test.go`):

| workload | written at | end to end | batches | latency p50 / p99 | peak RSS |
|---|---|---|---|---|---|
| burst, 999,400 changes | 118k/s (8.5 s) | 58.8k changes/s (17.0 s after the first write) | 101 | 750 ms / 3.4 s | 144 MB |
| paced, 99,400 changes in 24 s | 4.1k/s | 3.9k/s | 55 | 596 ms / 2.9 s | 135 MB |

The burst is a queue: Oracle took the writes in 8.5 s and the engine drained them
over the next 8.5 s; the p99 is how long the last of them waited. The paced p99 is higher than a
cycle's cost explains and its cause was not isolated. Latency is source commit to table commit of a
batch's oldest transaction, so it includes the cycle and the batch interval.
These are the numbers of a single run on a laptop; the 10 MB default logs were not
benchmarked under load (they switch every few thousand changes).

### MongoDB

**Prerequisites.** A replica set or sharded cluster (a single node is
enough). Tested on MongoDB 7; before 5.0 the snapshot falls back to reading the cluster time and then the collection under majority read concern, which is weaker. A login with
`read` on the collection and `changeStream`.

```js
rs.initiate()   // standalone mongod: start with --replSet, then initiate; change streams need it
// optional, for an exact post-image and a before-image on deletes and key-changing updates:
db.getSiblingDB("shop").runCommand({collMod: "orders", changeStreamPreAndPostImages: {enabled: true}})
```

**`fullDocument`.** `updateLookup` (default): the server looks the current
document up when the event is read, which is a *later* state than the event's
own. `whenAvailable` and `required` use the collection's pre- and
post-images (the exact post-image, and a before-image); `required` refuses to
start without them (`CDC_IMAGES_REQUIRED`). Without a before-image a delete
carries only `_id`, so a merge key other than `_id` is refused up front
(`CDC_KEY_UNAVAILABLE`) and, if images were once on and expire, an event
without one is `CDC_BEFORE_IMAGE_MISSING`.

**Refusals.** `CDC_NOT_REPLICA_SET`, `CDC_TABLE_NOT_FOUND` (not a collection,
e.g. a view), `CDC_COLUMN_TYPE_REQUIRED`, `CDC_UNSUPPORTED_TYPE` (a declared
`array<>`, `struct<>` or `map<>`: declare the column `string` and the value
arrives as JSON), `CDC_TYPE_MISMATCH` (a field of the wrong BSON type; names
the document `_id`; never a silent null), `CDC_COLLECTION_DROPPED`,
`CDC_STREAM_INVALIDATED` (renamed or dropped), `CDC_SNAPSHOT_TOO_OLD` (the copy
outlasted `minSnapshotHistoryWindowInSeconds`), `CDC_POSITION_UNAVAILABLE` (the
resume token fell out of the oplog).

**Type mapping.** The block's declared columns are the projection; a dotted
name reaches into sub-documents and array elements (`address.city`,
`items.0.sku`); an absent, null or undefined field is NULL.

| declared | accepts (BSON) |
|---|---|
| `string` | String, ObjectId (hex), Binary (base64), Array and Document (as JSON) |
| `bigint` | Int32, Int64, a Double that is a whole number |
| `double` | Double, Int32, Int64 |
| `decimal` | Decimal128, Int32, Int64, exact at the declared scale |
| `boolean` | Boolean |
| `timestamp`, `date` | DateTime (UTC; date truncated to the day) |

A key column the block gives no type is read as text whatever the `_id` holds,
so a collection keyed by integers or UUIDs merges without declaring it.

**Snapshot.** A read in a session with `readConcern: snapshot`: every document
from one cluster time (`atClusterTime`), whatever is written during the copy.
The change stream opens at the very next increment (`startAtOperationTime`).

**Known limits.** One collection per connector. The offset is a resume token,
and the oplog is a capped collection: a stream stopped longer than the oplog
window cannot resume (`CDC_POSITION_UNAVAILABLE`; `snapshot: when-needed` reads
again). Throughput is bounded by MongoDB's own transactional write rate in the
measurement below, not by the engine.

### SQL Server

**Run live on SQL Server 2022** (`mcr.microsoft.com/mssql/server:2022-latest`,
2022 CU27-GDR, 16.0.4315.2, Developer Edition, Agent enabled), first in Docker
under WSL2 on an x86-64 machine (AMD Ryzen 5 PRO 8500GE, 12 threads, 11 GB
to WSL) and nightly since in `.github/workflows/live.yml`; the Macs this was built on are arm64 and the image is `linux/amd64`
only. The live suite (`internal/cdcserve/cdc_mssql_live_test.go` and
`cdc_mssql_bench_test.go`, gated on `ARTIO_CDC_MSSQL_URL`) passes: 7 tests
plus the bench. Its first run found that a stream started before the capture
job had scanned a new capture instance never delivered a change:
`sys.fn_cdc_get_min_lsn` is NULL until then, the driver read that as the zero
LSN, and the LSN before zero wrapped to `0xFFFFFFFFFFFFFFFFFFFF`, which became
the snapshot's starting position. The low-water mark now falls back to
`cdc.change_tables.start_lsn`, and the zero LSN no longer wraps. Beyond the
suite there are unit tests (LSN handling, transaction grouping, the catalog
checks and their messages, type mapping and value conversion).

**Prerequisites.** SQL Server with built-in CDC (the live suite targets 2022; Azure SQL has CDC too and no Agent), the Agent
running, CDC enabled on the database and the table, snapshot isolation on.

```sql
ALTER DATABASE CURRENT SET ALLOW_SNAPSHOT_ISOLATION ON;     -- else the snapshot runs SERIALIZABLE and blocks writers
EXEC sys.sp_cdc_enable_db;                                   -- as db_owner, in that database
EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'orders',
     @role_name = NULL, @supports_net_changes = 0;           -- creates the capture instance dbo_orders
-- Linux container: MSSQL_AGENT_ENABLED=true (or mssql-conf set sqlagent.enabled true)
```

**Refusals.** `CDC_NOT_ENABLED` (the message has the `EXEC`), `CDC_TABLE_NOT_ENABLED`
(with the `sp_cdc_enable_table` to run), `CDC_AGENT_NOT_RUNNING`, `CDC_CAPTURE_JOB`,
`CDC_CAPTURE_NOT_STARTED`, `CDC_CAPTURE_INSTANCE_NOT_FOUND`, `CDC_CAPTURE_COLUMNS`
(the instance does not capture a projected column; the message has the
`sp_cdc_enable_table` for a new one), `CDC_CAPTURE_STALE` (a column was added or
dropped after the instance was made: create a second instance, the stream
switches to it), `CDC_TYPE_CHANGED`, `CDC_NO_KEY`, `CDC_PRIVILEGE`,
`CDC_UNSUPPORTED_TYPE`, `CDC_BAD_VALUE`, `CDC_POSITION_UNAVAILABLE` (the change
tables were cleaned up past the offset).

**Type mapping.** Exact numerics and money are read as text and parsed
(never through a float); `uniqueidentifier` and `xml` as text; binary as base64
when the column is declared `string`; a type with no faithful mapping is
`CDC_UNSUPPORTED_TYPE` naming the column unless it is declared a string.

**Snapshot.** One transaction under `SNAPSHOT` isolation; the stream starts at
the capture job's high-water LSN read before it, so there is no gap and the
overlap is applied twice (see the caveat above).

**Known limits.** The capture job is asynchronous: end-to-end latency is the
job's own (5 s by default, `sp_cdc_change_job @pollinginterval`) plus
`pollInterval`. The offset is the 10-byte commit LSN, and `Distance` is the
difference of two LSNs read as numbers, so lag is reported in `lsn` units (an
order, not a size). Change tables are cleaned on a retention clock regardless
of what the consumer has read.

### Change table (generic polled, DB2 and Teradata)

**What it is for.** DB2 LUW, DB2 for z/OS and Teradata do not expose their log
through SQL. What works, and what Debezium's DB2 connector does, is the change
table the database's own replication capture maintains (DB2 SQL Replication's
ASN Capture writes CD tables), or the table a trigger the customer owns writes (a
Teradata journal, a home-grown audit table). Driver `changetable` polls any such
table over any connection the engine can open and delivers it like every other
driver: snapshot, then changes, batches that end on transaction boundaries, an
offset in the target.

**Proved on Postgres, not on DB2 or Teradata.** There are no arm64 DB2 or
Teradata images, so neither database has been run. The driver is
source-agnostic, so the live suite
(`internal/cdcserve/cdc_changetable_live_test.go`, gated on `ARTIO_CDC_CT_URL`)
proves it on Postgres 16 with trigger-maintained change tables in the layouts
below, including one shaped like a DB2 CD table. What that does not prove: that a
real ASN Capture writes the columns the `db2-sqlrep` preset expects (the preset
is written from the SQL Replication documentation), that `ASN.IBMSNAP_REGISTER`
has the columns the register check reads, or that Teradata's triggers behave like
the template below. **Connectivity is the `odbcsql` build.** DB2 and Teradata have no pure-Go
driver worth running, so they are reached through ODBC
(`github.com/alexbrainman/odbc`, the same library and tag as `artio-extract`).
That is CGO plus a unixODBC (or Windows) driver manager and the database's own
ODBC driver on the host, so it is a build flavour, not the default; see
[Build flavours](#build-flavours). In the default build `odbc://`, `db2://` and
`teradata://` are refused (`CDC_UNSUPPORTED_CONNECTION`, naming `-tags odbcsql`).
In the tagged build they open:

```text
db2://user:pw@host:50000/DBNAME   DRIVER={IBM DB2 ODBC DRIVER};HOSTNAME=host;PORT=50000;DATABASE=DBNAME;PROTOCOL=TCPIP;UID=user;PWD=pw
teradata://user:pw@host/DATABASE  DRIVER={Teradata Database ODBC Driver 20.00};DBCNAME=host;DATABASE=DATABASE;UID=user;PWD=pw
odbc://user:pw@/MYDSN             DSN=MYDSN;UID=user;PWD=pw
```

`?driver=` names another driver, and any other query parameter is appended as
a connection keyword. The dialect: double-quoted identifiers with an embedded
quote doubled; **DB2 folds the table name the document types to upper case**
(`shop.orders` reads `"SHOP"."ORDERS"`, as an unquoted name would), names the
driver reads from the catalog are quoted as the catalog spells them; Teradata
keeps the spelling it is given. Parameters are `?`. The ODBC driver begins
transactions at the connection's default isolation only, so the snapshot read
of the base table is **not** at a snapshot level on DB2 and Teradata: the stream
logs that it is not, and the overlap it can produce is applied idempotently
(see the race below). **A change table is not yet read over ODBC.** The ODBC
library reports no column types, and the driver chooses the sequence's comparator
from its type, so a start is refused with `CDC_UNSUPPORTED_TYPE` naming the
sequence column (seen with psqlODBC on Postgres). None of this has run against a
DB2 or a Teradata.

**Prerequisites.** A change table with, per change, one row holding: an
operation code, a commit sequence that is monotonic in commit order (an integer,
a timestamp, or a binary value), the row's columns, and optionally a transaction
id, a commit time, a row order within the sequence, and the old image of an
update. A login that can read it and the base table. The target names the merge
keys; the change table has no primary key to read.

**The two layouts.**

`db2-sqlrep` presets the SQL Replication CD table convention. Every preset is
overridable by naming the field.

| field | preset | |
|---|---|---|
| `opColumn` | `IBMSNAP_OPERATION` | `I`, `U`, `D` |
| `seqColumn` | `IBMSNAP_COMMITSEQ` | the offset; a binary value, compared as an unsigned number |
| `txColumn` | `IBMSNAP_COMMITSEQ` | every row of a transaction shares it |
| `orderColumn` | `IBMSNAP_INTENTSEQ` | the order of rows inside a transaction |
| `tsColumn` | `IBMSNAP_LOGMARKER` | the source commit time; feeds `_cdc_ts` and scd2 effective dates |
| `beforePrefix` | from `ASN.IBMSNAP_REGISTER.BEFORE_IMG_PREFIX` | `X` when the registration keeps before images |
| `changeTable` | from `ASN.IBMSNAP_REGISTER` (`PHYS_CHANGE_OWNER.PHYS_CHANGE_TABLE`) | name it to skip the lookup, for a capture schema other than `ASN` |

Columns whose names start `IBMSNAP_` are the capture's housekeeping and are not
the table's. A key-changing update arrives as a `D` row and an `I` row (SQL
Replication's default), which the engine's per-key collapse turns into the old
key's delete and the new key's insert.

```json
{"kind": "cdc", "connection": "db2", "driver": "changetable", "layout": "db2-sqlrep",
 "table": "APP.ORDERS", "pollInterval": "1s"}
```

`generic` takes every column from the document.

```json
{"kind": "cdc", "connection": "td", "driver": "changetable", "layout": "generic",
 "table": "shop.orders", "changeTable": "shop.orders_j", "baseTable": "shop.orders",
 "opColumn": "op", "ops": {"insert": ["I"], "update": ["U"], "delete": ["D"]},
 "seqColumn": "seq", "txColumn": "tx", "tsColumn": "ts", "beforePrefix": "x_",
 "pollInterval": "1s"}
```

An update's old image is optional. With it (`beforePrefix`: the old values sit in
the update row in columns named prefix + column; or `beforeRow: true`: the old
image is a row of its own, written before the new image, with its code in
`ops.updateBefore`) a key-changing update is an update with an old key. Without
it an update is assumed to keep its key, and one that does not leaves the old row
in the target: write such an update as a delete and an insert, as SQL Replication
does. Operation codes are compared as text, so a numeric code is written as a
string (`"ops": {"insert": ["2"], "update": ["4"], "delete": ["1"], "updateBefore": ["3"]}`).

```json
{"kind": "cdc", "connection": "ms", "driver": "changetable", "layout": "generic",
 "table": "dbo.orders", "changeTable": "dbo.orders_j", "opColumn": "op",
 "ops": {"insert": ["2"], "update": ["4"], "delete": ["1"], "updateBefore": ["3"]},
 "seqColumn": "seq", "orderColumn": "seq", "beforeRow": true}
```

**Offset.** The sequence column's value of the last transaction handed over,
written `changetable:<seq>`: digits for an integer (`changetable:48211`), `0x` and
hex for a binary value (`changetable:0x00000000000000000113`), an RFC 3339
timestamp in UTC for a timestamp (`changetable:2026-11-01T06:10:00+00:00`). The comparator is chosen at startup from the column's
type (integer or `numeric` with scale 0, timestamp, binary; any other type is
`CDC_UNSUPPORTED_TYPE`), and an offset of another kind than the column's is
`CDC_BAD_OFFSET`. Lag is in `rows` (the rows past the committed offset, counted
with one indexed `COUNT(*)` per sample), or in `seconds` when the sequence is a
timestamp. A table with nothing in it starts at the lowest value of its kind.

**A timestamp sequence and time zones.** A `timestamptz`, `datetimeoffset` or
MySQL `TIMESTAMP` sequence is an instant; the MySQL session is pinned to
`time_zone = '+00:00'` so the server prints and compares it as one. A type with
no zone (`timestamp`, `datetime`, `datetime2`) is a wall clock, compared as it is,
and a replay from a time takes that wall clock as UTC: fill it in UTC. A wall
clock in a zone with daylight saving repeats an hour each autumn, and its
rows are then not in commit order; use a zoned type, UTC or an integer. Versions
before v1.7.5 followed a MySQL `TIMESTAMP` by the server's wall clock and wrote
it as UTC with a `Z`. Such an offset is restated once, on the first start, as the
instant it stood for, and the stream resumes there. Rows an earlier version
already passed over in a repeated hour are behind that offset: read the table
again to get them. Run live on Postgres 17 and MySQL 8.4, with the server and the
host in different zones.

**Transactions and batches.** A transaction is the rows that share a
`txColumn` value. With no `txColumn`, one row is one transaction, and rows that
share a sequence value are kept together because the offset is that value and a
batch cut between them would let a restart skip the rest. A batch ends only
between transactions (and by rows or time, as everywhere). The rows of one
transaction must be consecutive in sequence order; a transaction whose rows have
another's between them is `CDC_PROTOCOL` naming it, rather than a guess. A poll
is one statement (`WHERE seq > offset ORDER BY seq, orderColumn`), so it sees
every transaction that committed before it began whole; the last one in a result
is complete.

**The sequence must be assigned in commit order.** This is the one thing the
driver cannot check and everything rests on. A poll that reads up to sequence
100 will never come back for a row numbered 98 that committed later. ASN
Capture's `IBMSNAP_COMMITSEQ` is the commit order of the log, so a DB2 CD table
has it. A trigger that draws `nextval()` in the middle of a transaction does not:
transaction A draws 98, transaction B draws 99 and commits, a poll reads 99, A
commits. The templates below take a lock before they draw the sequence and keep
it to the end of the transaction, which serialises the writers of that table and
makes sequence order commit order; it is the price of a trigger-maintained
journal and it is stated, not hidden.

**Snapshot, and the race.** In one transaction at the strongest snapshot
isolation the database gives (`REPEATABLE READ`; `SNAPSHOT` on SQL Server when
the database allows it; `SERIALIZABLE` with a warning that writers may block when
it does not), the first statement reads `MAX(seqColumn)` of the change table and
the next reads the base table (`baseTable`, default `table`). The stream then
starts after the mark. For a change table that is filled in the same transaction
as the base table (a trigger), the one snapshot fixes both reads at one instant,
the rows read are exactly the effect of the change rows up to the mark, and a
change that commits later has a higher sequence. For one that is filled after the
base table commits (ASN Capture reads the log asynchronously) the base table can
show a change whose change row is not written yet: the mark is read first, so
that change row's sequence is above it, it arrives on the stream, and the merge
applies it over a row that already holds it. The overlap is idempotent per key,
and a key can pass through an older value and back to the newest within the
replay before the target converges. What the design does not cover is a sequence
assigned before commit (above), whose gap the snapshot cannot see either.

**Refusals.** `CDC_NOT_REGISTERED` (`db2-sqlrep`: no row for the table in
`ASN.IBMSNAP_REGISTER`, or the register table is missing; the message has the
ASNCLP steps), `CDC_CAPTURE_NOT_RUNNING` (the registration's `STATE` is not `A`,
or its `SYNCHTIME` has not advanced for ten minutes by the database's own clock;
Capture advances it every commit interval, 30 s by default; the message has the
`asncap` command), `CDC_TABLE_NOT_FOUND` (the change table or the base table),
`CDC_COLUMN_NOT_FOUND` (a declared column or merge key is not a column of the
change table, or a layout column is missing; the message lists the columns, and
names the right spelling when only the case differs), `CDC_UNSUPPORTED_TYPE`,
`CDC_BAD_VALUE` (an operation code the document does not map, a sequence value
that is not a whole number), `CDC_NO_KEY`, `CDC_OPTION_MISSING` and
`CDC_OPTION_INVALID` (layout fields), `CDC_UNSUPPORTED_CONNECTION`,
`CDC_POSITION_UNAVAILABLE` (below), `CDC_TYPE_CHANGED`, `CDC_COLUMN_DROPPED`,
`CDC_KEY_DROPPED`.

**Retention.** A purge that removed the rows past the offset is
`CDC_POSITION_UNAVAILABLE`, detected on resume when the lowest sequence still held
is above `offset + 1`. That is exact for an integer sequence without gaps. An
identity column or a sequence with a cache, or a transaction that rolls back after
drawing a number, leaves gaps; a gap sitting exactly at the offset, with
everything before it purged, is then a false refusal (snapshot `when-needed`
recovers it). A timestamp or binary sequence has no "next", so the driver cannot
tell a pruned range from a quiet one and does not try: purge the change table only
behind the committed offset (`cdc status` prints it), or keep the retention longer
than the longest outage you want to survive.

**Schema.** The columns are the change table's, less the control columns, the
`IBMSNAP_` housekeeping columns and the before-image columns. The block's declared
types win over the database's, as on a table read. Every poll
is `SELECT *`, so its result carries the table's columns as of that read, and a
poll that finds them different (a column added or dropped, a type changed) is
repeated, from the same position, after the columns are read again; no row is
read with a stale shape. A column added is a new schema
version and reaches the target as a nullable column (`onNewColumn: add`, the
default; `ignore` leaves the projection as declared); rows written before it read
as null. A projected column dropped is `CDC_COLUMN_DROPPED` (a merge key:
`CDC_KEY_DROPPED`), a type change `CDC_TYPE_CHANGED`. The base table is read for
the snapshot with the same column names. A change table is not a captured copy of
the table's DDL: add the column to the base table, the change table and the
trigger together, in that order, or rows written in between lack it.

**Type mapping.** From the database's type name: integers to `bigint`,
`numeric(p,s)` and money to `decimal` when `p` and `s` are known (otherwise text),
floats to `double`, `date`, timestamps, booleans, and every character, `uuid`,
`json`, `xml` and time type to `string`. Binary types need a `string`
declaration (their text is the driver's string of the bytes) or are
`CDC_UNSUPPORTED_TYPE` naming the column.

**Known limits.** Latency is the capture's own latency (ASN Capture commits every
30 s by default: `COMMIT_INTERVAL`) plus `pollInterval` (default 1 s). The
driver never prunes the change table and does not tell the database what it has
consumed. The commit time is `tsColumn`, else the sequence when it is a
timestamp, else the time the row was read. Every poll is one query on the
production database. A replay from a time needs `tsColumn` or a timestamp
sequence.

**The trigger templates.** All three keep the journal in the transaction of the
change and serialise writers with a lock they hold to the end of it. The first is
the one the live suite runs (`generic` layout, `beforePrefix: "x_"`). The other
two are written from the products' documentation and have **not been run**.

Postgres (run):

```sql
CREATE TABLE orders   (id bigint PRIMARY KEY, customer text, amount bigint);
CREATE SEQUENCE orders_s;
CREATE TABLE orders_j (seq bigint PRIMARY KEY, tx bigint NOT NULL, op text NOT NULL,
                       id bigint, customer text, amount bigint,
                       x_id bigint, x_customer text, x_amount bigint);   -- x_: the old image of an update

CREATE FUNCTION orders_f() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_advisory_xact_lock(4242);              -- held to the end of the transaction:
                                                    -- sequence order = commit order
  IF TG_OP = 'INSERT' THEN
    INSERT INTO orders_j (seq, tx, op, id, customer, amount)
    VALUES (nextval('orders_s'), txid_current(), 'I', NEW.id, NEW.customer, NEW.amount);
  ELSIF TG_OP = 'UPDATE' THEN
    INSERT INTO orders_j VALUES (nextval('orders_s'), txid_current(), 'U', NEW.id, NEW.customer, NEW.amount,
                                 OLD.id, OLD.customer, OLD.amount);
  ELSE
    INSERT INTO orders_j (seq, tx, op, id, customer, amount)
    VALUES (nextval('orders_s'), txid_current(), 'D', OLD.id, OLD.customer, OLD.amount);
  END IF;
  RETURN NULL;
END $$;
CREATE TRIGGER orders_t AFTER INSERT OR UPDATE OR DELETE ON orders
  FOR EACH ROW EXECUTE FUNCTION orders_f();
```

MySQL / InnoDB (not run). `LAST_INSERT_ID(expr)` draws the number from a counter
row; the row lock it takes lasts to the end of the transaction and plays the
advisory lock's part. There is no cheap transaction id, so the journal has no
`tx` column: omit `txColumn`, and each row is its own transaction (stated above;
the rows of one source transaction are then not atomic in the target).

```sql
CREATE TABLE ct_counter (id TINYINT PRIMARY KEY, n BIGINT NOT NULL);
INSERT INTO ct_counter VALUES (1, 0);
CREATE TABLE orders_j (seq BIGINT PRIMARY KEY, op CHAR(1) NOT NULL,
                       id BIGINT, customer VARCHAR(100), amount BIGINT,
                       x_id BIGINT, x_customer VARCHAR(100), x_amount BIGINT);

DELIMITER //
CREATE TRIGGER orders_ai AFTER INSERT ON orders FOR EACH ROW BEGIN
  UPDATE ct_counter SET n = LAST_INSERT_ID(n + 1) WHERE id = 1;
  INSERT INTO orders_j (seq, op, id, customer, amount)
  VALUES (LAST_INSERT_ID(), 'I', NEW.id, NEW.customer, NEW.amount);
END//
CREATE TRIGGER orders_au AFTER UPDATE ON orders FOR EACH ROW BEGIN
  UPDATE ct_counter SET n = LAST_INSERT_ID(n + 1) WHERE id = 1;
  INSERT INTO orders_j VALUES (LAST_INSERT_ID(), 'U', NEW.id, NEW.customer, NEW.amount,
                               OLD.id, OLD.customer, OLD.amount);
END//
CREATE TRIGGER orders_ad AFTER DELETE ON orders FOR EACH ROW BEGIN
  UPDATE ct_counter SET n = LAST_INSERT_ID(n + 1) WHERE id = 1;
  INSERT INTO orders_j (seq, op, id, customer, amount)
  VALUES (LAST_INSERT_ID(), 'D', OLD.id, OLD.customer, OLD.amount);
END//
DELIMITER ;
```

Teradata (not run; written from the Teradata SQL reference). A Teradata identity
column is unique but not ordered, so it cannot be the sequence; the counter row's
lock is used instead. Teradata has no transaction id function, so again no
`txColumn`. Verify on a test system that the triggered `UPDATE` of the counter
row serialises two concurrent sessions (it should: the row stays write-locked to
the end of the transaction) before trusting it.

```sql
CREATE TABLE shop.ct_counter (id BYTEINT NOT NULL, n BIGINT NOT NULL) UNIQUE PRIMARY INDEX (id);
INSERT INTO shop.ct_counter VALUES (1, 0);
CREATE TABLE shop.orders_j (seq BIGINT NOT NULL, op CHAR(1) NOT NULL, ts TIMESTAMP(6) NOT NULL,
                            id BIGINT, customer VARCHAR(100), amount BIGINT,
                            x_id BIGINT, x_customer VARCHAR(100), x_amount BIGINT)
  PRIMARY INDEX (seq);

REPLACE TRIGGER shop.orders_ai AFTER INSERT ON shop.orders
  REFERENCING NEW AS n FOR EACH ROW
  ( UPDATE shop.ct_counter SET n = n + 1 WHERE id = 1;
    INSERT INTO shop.orders_j (seq, op, ts, id, customer, amount)
      SELECT c.n, 'I', CURRENT_TIMESTAMP(6), n.id, n.customer, n.amount FROM shop.ct_counter c WHERE c.id = 1; );
REPLACE TRIGGER shop.orders_au AFTER UPDATE ON shop.orders
  REFERENCING OLD AS o NEW AS n FOR EACH ROW
  ( UPDATE shop.ct_counter SET n = n + 1 WHERE id = 1;
    INSERT INTO shop.orders_j
      SELECT c.n, 'U', CURRENT_TIMESTAMP(6), n.id, n.customer, n.amount, o.id, o.customer, o.amount
      FROM shop.ct_counter c WHERE c.id = 1; );
REPLACE TRIGGER shop.orders_ad AFTER DELETE ON shop.orders
  REFERENCING OLD AS o FOR EACH ROW
  ( UPDATE shop.ct_counter SET n = n + 1 WHERE id = 1;
    INSERT INTO shop.orders_j (seq, op, ts, id, customer, amount)
      SELECT c.n, 'D', CURRENT_TIMESTAMP(6), o.id, o.customer, o.amount FROM shop.ct_counter c WHERE c.id = 1; );
```

**DB2 without SQL Replication.** The `generic` layout reads a journal a DB2
trigger fills as well as the Postgres one above (a `CREATE TRIGGER ... AFTER
INSERT ... FOR EACH ROW MODE DB2SQL`, with the sequence from a counter row
updated in the trigger, as for MySQL). The `db2-sqlrep` preset is for the CD
tables ASN Capture writes; register the table first:

```
ASNCLP SESSION SET TO SQL REPLICATION;
SET SERVER CAPTURE TO DB sample;  SET CAPTURE SCHEMA SOURCE ASN;
CREATE REGISTRATION (APP.ORDERS) DIFFERENTIAL REFRESH STAGE APP.CDORDERS (OPTIONS INCLUDE BEFORE IMAGE PREFIX X);
-- then, on the DB2 server:
asncap capture_server=sample capture_schema=ASN
```

(The exact ASNCLP spelling varies by DB2 version; the refusal prints this form.)

### Snowflake

**Not yet run against a live account.** It has unit tests over a fake `database/sql` driver
(CHANGES row pairing, offsets, retention, the refusals, type mapping, and the
exact SQL text of every statement) and a live suite
(`internal/cdcserve/cdc_snowflake_live_test.go`, gated on
`ARTIO_CDC_SNOWFLAKE_DSN`) that compiles, skips, and **has never executed**.
Nothing here proves Snowflake accepts the statements the driver sends or
answers the way the fake does. Treat the driver as unverified until that suite
has passed once against a trial account; the first run is a test of the driver.

**Why `CHANGES` and not a stream.** Snowflake has two ways to read a table's
change history. A `STREAM` keeps its own offset inside Snowflake, and the
offset advances when a DML statement consumes the stream, in Snowflake's
transaction. The engine's offset of record is in the Iceberg snapshot, a
different system, and the two cannot be made atomic: a crash between the
stream advancing and the Iceberg commit loses changes, a crash the other way
delivers them twice, and in neither case can the stream be asked again. The
`CHANGES` clause reads the net change of a table between two points of its time
travel that the caller names, and changes nothing in Snowflake, so the
offset can live in the Iceberg table and a restart replays from it. This is
the same reason the driver is polled: there is nothing to subscribe to.

**Prerequisites.** Change tracking on the table, a time-travel retention that
covers the longest outage you want to survive, and a warehouse.

```sql
ALTER TABLE db.public.orders SET CHANGE_TRACKING = TRUE;            -- else CDC_CHANGE_TRACKING_OFF
ALTER TABLE db.public.orders SET DATA_RETENTION_TIME_IN_DAYS = 7;   -- default is 1; 0 keeps nothing
GRANT USAGE ON WAREHOUSE etl_wh TO ROLE etl;                        -- plus USAGE on the database and schema, SELECT on the table
```

```json
{"kind": "cdc", "connection": "sf", "driver": "snowflake", "table": "public.orders",
 "pollInterval": "30s", "onNewColumn": "add"}
```

The connection is `snowflake://user:password@account.snowflakecomputing.com/DATABASE/SCHEMA?warehouse=ETL_WH&role=ETL`,
the same URL a table read uses; the database comes from its path, so `table` is
`schema.table` and a three-part name is refused. A name written in lower case is
looked up as written and then in upper case, the way Snowflake folds an
unquoted name; the columns the document names keep the document's spelling.
Only tables are followed (not views, dynamic tables or external tables).

**What a poll is.** The driver reads the server's `CURRENT_TIMESTAMP()` as `to`,
then runs

```sql
SELECT <columns>, METADATA$ACTION, METADATA$ISUPDATE, METADATA$ROW_ID
FROM "DB"."PUBLIC"."ORDERS" CHANGES(INFORMATION => DEFAULT)
AT(TIMESTAMP => <from>) END(TIMESTAMP => <to>)
```

and the next poll starts at `to`. (`from` and `to` are written into the
statement as `TO_TIMESTAMP_TZ` literals, not binds: the time-travel clauses are
not documented to take binds, and the values are server timestamps the driver
produced. `to` is read by its own statement immediately before, on the same
pool, and not in a multi-statement batch.) `INFORMATION => DEFAULT` is the
**net** change of each row over the window: a row inserted and then updated
inside one window arrives as one insert of its final state, and a row inserted
and deleted inside one window does not arrive. An update arrives as a `DELETE`
and an `INSERT` with `METADATA$ISUPDATE` true sharing a `METADATA$ROW_ID`; the
driver pairs them into one update with a before and an after image (a key
change carries the old key, and two updates that swap keys are split into a
delete and an insert so the collapse stays right). A half pair is
`CDC_PROTOCOL`.

**Ordering and batches: the caveat.** Snowflake does not expose transaction
boundaries or a commit time per row through `CHANGES`. So, unlike every other
driver here: a batch boundary is a **poll boundary**, not a transaction
boundary (everything one poll returns is one unit; a source transaction whose
commit falls after `to` arrives whole in the next poll); **ordering is per key
only**, and the rows of a poll are not in commit order; nothing is grouped by
transaction, so a reader of the target can see half of a multi-statement source
transaction if its rows straddle a poll; and every change's `CommitTime` is the
poll's `to`, not the time the row was written, so latency metrics measure from
the poll. Because only the net state of a key over a window is delivered, a
`scd2` target gets one version per key per poll, not one per source statement.

**Offset and lag.** The offset is the `to` of the last poll handed over, as RFC
3339 with nanoseconds in UTC: `snowflake:2026-11-03T10:15:30.123456789Z`. Lag
is in `seconds` (now minus the offset, from the server's clock). A quiet table
never advances the committed offset (nothing is committed), so a stream stopped
for longer than the table's `DATA_RETENTION_TIME_IN_DAYS` cannot resume even if
nothing changed: the retention must cover the longest outage. Whether the
`AT`/`END` pair tiles exactly at its boundary (a change stamped exactly on a
poll's `to`) is Snowflake's to say and unverified here; if both ends are
inclusive such a change is delivered twice, which the merge makes idempotent
and an `scd2` target would show as a repeated version.

**Snapshot.** `t0` is `SELECT CURRENT_TIMESTAMP()`; the table is read
`AT(TIMESTAMP => t0)`, which Snowflake serves from time travel as the table was
at that instant however long the read takes and however much is written
meanwhile; the stream then starts at `t0`, so its first poll is `CHANGES` from
`t0`. No gap; a change stamped exactly `t0` can be in both and is applied twice.

**Cost: `pollInterval`.** Default **10 s**, minimum 1 s. Every poll is a query
on the warehouse (the `CHANGES` select, plus catalog reads on the same
warehouse), and Snowflake bills a warehouse for the seconds it runs, at least
60 s each time it resumes. Polling every 10 s therefore keeps a warehouse with
the usual `AUTO_SUSPEND = 60` running around the clock; at 5 minutes it
resumes about 12 times an hour, each time billed its 60 s minimum plus the
auto-suspend wait, roughly 12 to 24 billed minutes an hour, a fifth to a half
of running continuously. The trade is latency against credits:
end-to-end latency is up to `pollInterval` plus the query, and a lower value
buys freshness with warehouse time. Use a small dedicated warehouse; pick the
interval that matches how fresh the target must be, not the one that feels
live; a `pollInterval` of 1 s is allowed and expensive.

**Schema.** The columns are the table's, read from `INFORMATION_SCHEMA.COLUMNS`
on every poll. A new column becomes a new schema version and, with
`onNewColumn: "add"`, a nullable column of the target (rows not touched since
keep null in it; nothing is back-filled); `ignore` leaves it out. A column
changing type (`NUMBER(p,s)` precision or scale included, a `VARCHAR`
lengthening not) is `CDC_TYPE_CHANGED`; a dropped key is `CDC_KEY_DROPPED`; a
dropped column the block projects is `CDC_COLUMN_DROPPED`; a dropped table is
`CDC_TABLE_DROPPED`. The stream stops on each rather than write a mixed column.

**Refusals.** `CDC_NO_WAREHOUSE` (the session has no warehouse: add
`?warehouse=` or set the user's default; checked before anything else),
`CDC_CHANGE_TRACKING_OFF` (the message has the exact `ALTER TABLE`),
`CDC_POSITION_UNAVAILABLE` (the offset is older than the table's time travel,
or retention is 0; the message names `DATA_RETENTION_TIME_IN_DAYS` and the
`ALTER TABLE`), `CDC_TABLE_NOT_FOUND` (missing, a view, or not visible to the
role), `CDC_PRIVILEGE`, `CDC_NO_KEY` and `CDC_COLUMN_NOT_FOUND` (merge keys),
`CDC_TYPE_CHANGED`, `CDC_KEY_DROPPED`, `CDC_UNSUPPORTED_TYPE`, `CDC_BAD_VALUE`,
`CDC_PROTOCOL`. `startAt.lsn` is refused (`INVALID_START_AT`): a position here is
a time, and `startAt.timestamp` or `replay --from` take one.

**Type mapping.** `NUMBER`: scale 0 and precision up to 18 is `bigint`; any
other scale and precision up to 38 is `decimal(p,s)`, so a bare
`NUMBER`/`INTEGER`, which is `NUMBER(38,0)`, is an exact `decimal(38,0)`
(declare the column `bigint` to read it as one; the declared type wins, as on a
table read). Exact numerics are read through `TO_VARCHAR`, never a float.
`VARCHAR` string, `BOOLEAN`, `DATE`, `FLOAT` double, `TIME` string
(`HH24:MI:SS.FF9`). `TIMESTAMP_NTZ` is a wall clock read as UTC;
`TIMESTAMP_LTZ` and `TIMESTAMP_TZ` are instants converted to UTC.
`VARIANT`, `OBJECT` and `ARRAY` are read as JSON text (`TO_JSON`), `BINARY` as
base64, `GEOGRAPHY`/`GEOMETRY` as text: each only when the column is declared
`string`, otherwise `CDC_UNSUPPORTED_TYPE` naming the column (or the column is
left out, with a warning, when the block projects others and not it).

**Known limits.** Polled, so latency is the poll interval; no transaction
boundaries (above); a quiet table does not advance the offset; retention-bound
resume; one warehouse query's worth of cost per poll; a table must be a plain
table with change tracking on (the table, not a view: views need change
tracking on every underlying table and are not followed); a transient error
reconnects with backoff from the last position handed over.

### Databricks

**Not yet run against a live workspace.** The platform demo's Azure
workspace, whose Unity Catalog this engine has built tables through, is the
one to run it on. It has unit tests over a fake `database/sql` driver
(pre and post image pairing, version grouping, offsets, retention, the
refusals, type mapping, and the exact SQL text of every statement) and a live
suite (`internal/cdcserve/cdc_databricks_live_test.go`, gated on
`ARTIO_CDC_DATABRICKS_DSN`) that compiles, skips, and **has never executed**. The
Delta error-class names the driver classifies (`DELTA_MISSING_CHANGE_DATA`,
`DELTA_LOG_FILE_NOT_FOUND`, ...) and the shape of `DESCRIBE HISTORY` and
`SHOW TBLPROPERTIES` output are from the Databricks documentation, not from a
server. Treat the driver as unverified until that suite has passed once; the
first run is a test of the driver.

**Mechanism.** Delta's change data feed. A Delta table is a log of numbered
commits (versions); with `delta.enableChangeDataFeed = true` each commit also
records, per changed row, `insert`, `update_preimage`, `update_postimage` or
`delete`. Each poll reads the newest version with `DESCRIBE HISTORY ... LIMIT 1`,
then, if the table moved,

```sql
SELECT <columns>, _change_type, _commit_version, _commit_timestamp
FROM table_changes('main.sales.orders', <from + 1>, <to>) ORDER BY _commit_version
```

with both bounds written as literal versions (a retry reads the same range;
no parameter markers, which `table_changes` may not take). A range longer than
1000 versions is read as several queries. **A commit version is a transaction**:
the rows of one `_commit_version` are one transaction, a batch never splits one
(a commit larger than the batch size is a batch of its own), and `CommitTime`
is `_commit_timestamp`. Inside a commit the feed has no order, so a commit is
emitted deletes, then updates, then inserts, which leaves a key that a commit
both removed and wrote existing.

**Update pairing.** The two images of an update are paired by key inside the
commit. A commit that changed one key in several rows pairs them first to first
(Delta enforces no primary key; a table that holds a key twice makes "last
write wins" a guess, and the merge key must be unique at every commit). A row
moved to another key has two images with different keys: when exactly one
unmatched pair is left in the commit it is that row's update (old key deleted,
new key written); when several are left they cannot be told apart, so the old
keys are deleted and the new rows written, which is the same final state.

**Offset.** The last table version handed over: `databricks:42`. `Covers` is
`>=`. Lag is counted in `versions`, commits that changed no rows (`OPTIMIZE`,
`VACUUM`) included. `startAt.lsn` takes a version number and `startAt.timestamp`
starts after the last commit before that time (the table's history is read once
to find it). A version that changed no rows moves no offset by itself; the
caught-up mark moves, and a restart re-reads those empty versions harmlessly.

**Prerequisites.**

```sql
ALTER TABLE main.sales.orders SET TBLPROPERTIES (delta.enableChangeDataFeed = true);  -- else CDC_CDF_DISABLED
GRANT USE CATALOG ON CATALOG main TO `<principal>`;
GRANT USE SCHEMA  ON SCHEMA  main.sales TO `<principal>`;
GRANT SELECT      ON TABLE   main.sales.orders TO `<principal>`;   -- also needed by DESCRIBE HISTORY
-- and CAN USE on the SQL warehouse whose httpPath the connection names
```

The connection is the engine's `databricks://` URL (token as the password, or
an Entra access token for the Azure Databricks resource) with the SQL
warehouse's `httpPath`; the table is the Unity Catalog three-part name
`catalog.schema.table`. The feed records changes from the version that enables
it, so the stream can only start at or after that version. Delta enforces no
primary key: the target's `load.keys` are the merge key (`CDC_NO_KEY` when none).

```json
{ "kind": "cdc", "connection": "dbx", "driver": "databricks",
  "table": "main.sales.orders", "pollInterval": "30s", "onNewColumn": "add" }
```

**Refusals.** `CDC_NOT_THREE_PART_NAME` (a two-part name, from the document
and from the driver; the message says to qualify it with the catalog),
`CDC_NO_WAREHOUSE` (the connection has no `httpPath`; the message has the
URL form), `CDC_CDF_DISABLED` (the message has the exact `ALTER TABLE ... SET
TBLPROPERTIES`; also raised when the warehouse reports missing change data for
a table whose feed is off), `CDC_POSITION_UNAVAILABLE` (the table's log or
change files for the version after the offset are gone: named
`delta.logRetentionDuration` (30 days by default), `delta.deletedFileRetentionDuration`
(7 days) and `VACUUM`, with the statement that lengthens them; or the offset is
ahead of a recreated table's versions), `CDC_SNAPSHOT_TOO_OLD` (a `VACUUM`
removed files of the snapshot's version while it was copied), `CDC_TABLE_NOT_FOUND`
(not a Delta table, or not visible), `CDC_PRIVILEGE` (the `GRANT`s above),
`CDC_TYPE_CHANGED`, `CDC_COLUMN_DROPPED`, `CDC_KEY_DROPPED`, `CDC_DDL_UNSUPPORTED`
(the feed cannot be read across a rename or drop), `CDC_UNSUPPORTED_TYPE`,
`CDC_BAD_VALUE`, `CDC_NULL_KEY`.

**Snapshot.** The table is described, its newest version `v0` read, then
`SELECT ... FROM table VERSION AS OF v0`; the stream starts at `v0 + 1`. A Delta
version is immutable, so the rows and the changes after them are the table's
history with no gap and no overlap, and no lock is taken. The description comes
before the version so that every column it names exists at `v0`.

**Schema.** Each poll that finds the table moved describes it again
(`DESCRIBE TABLE`, one metadata query) *after* reading the newest version, so
every column added up to that version is in the select list. A new column
flows through with a new schema version unless `onNewColumn` is `ignore`;
rows from before the column was added read it as null. A dropped column, a
dropped key or a changed type (including a widened decimal) stops the stream
(`CDC_COLUMN_DROPPED`, `CDC_KEY_DROPPED`, `CDC_TYPE_CHANGED`). **Column mapping**
(`delta.columnMapping.mode = name`) is what lets Delta rename and drop columns:
a rename reads as a drop and an add and stops the stream, and `table_changes`
itself refuses to read across a rename or drop, which is `CDC_DDL_UNSUPPORTED`;
the way on is a replay into an empty target. **Schema evolution** that only adds
columns (`ALTER TABLE ADD COLUMNS`, `mergeSchema`) is followed. Type widening
is a type change.

**Type mapping.** Every value is read so the driver returns one thing per type:
`DECIMAL` as text and parsed (never through a float), exact when the precision is
38 or less and a string otherwise (the same rule as a table read);
`TINYINT`/`SMALLINT`/`INT`/`BIGINT` as integers; `FLOAT`/`DOUBLE` as floats
(a `FLOAT` is widened by the driver, so its digits are those of the widened
value); `BOOLEAN`; `DATE`; `TIMESTAMP` as an instant in UTC; `TIMESTAMP_NTZ`
(no zone) read as text and its wall-clock taken as UTC; `STRING`, `VARCHAR`,
`CHAR`. `BINARY` is read as `base64(...)` and `ARRAY`, `MAP` and `STRUCT` as
`to_json(...)`, both only when the block declares the column a string;
undeclared they are `CDC_UNSUPPORTED_TYPE` naming the column, as is any other
type (`INTERVAL`, `VARIANT`, ...), which a declared string reads as its text
form. A declared type wins over the table's. A column of an unsupported type
that the block does not project is left out with a warning.

**Cost and latency.** Every poll is a query on a SQL warehouse: one when the
table has not moved (the history probe), three or more when it has (probe,
describe, range). A poll wakes a warehouse that auto-stopped and keeps it
running while polls continue, so a stream defeats auto-stop; the default
`pollInterval` is 10 s (minimum 1 s) and a minute is usually enough where
seconds of latency do not matter. A serverless warehouse starts in seconds, a
classic one in minutes, and the first poll waits for it. A change is visible no
sooner than its commit plus up to one poll plus the query's own latency.

**Known limits.** No transaction spans tables or statements in Delta, so a
"transaction" is one commit of one statement. Row order inside a commit is
lost (see above). Changes appear only for commits made with the feed on.
Retention is on the table's clock (`delta.logRetentionDuration`,
`delta.deletedFileRetentionDuration`) regardless of what the consumer has read,
and `VACUUM` ends a stopped stream's resumability after its retention; `Ack` only
advances what a reconnect resumes from. Views, foreign tables and Delta Sharing
tables have no feed. A column default or generated column is read as stored.
Row tracking, deletion vectors and liquid clustering do not change what
`table_changes` returns, but none was tried.

### Kafka

**Prerequisites.** Any Kafka-compatible broker (tested on Redpanda), records
that are either Debezium JSON envelopes (with or without the schema wrapper;
`c`, `u`, `d`, `r` ops, tombstones skipped) or plain JSON objects
(`format: json`, an insert per record keyed by the target's merge keys). The
connection URL is `kafka://host:9092[,host2:9092]` (`kafkas://` for TLS);
a user and password select SASL/PLAIN. Partitions are assigned manually, with
no consumer group and no rebalances.

```sh
# a Debezium-style topic; keyed by primary key so one key stays in one partition
rpk topic create shop.public.orders -p 3
```

**Read isolation.** Reads are **read-committed**. The records of an aborted
Kafka transaction never reach the target, and an open transaction holds back
everything after it on its partition until it ends (the last stable offset).
Lag is measured to the last stable offset too. See below for why the reader does
not use kafka-go's `Conn.ReadBatch`.

**Refusals.** `CDC_TOPIC_NOT_FOUND`, `CDC_OPTION_MISSING` (no `topic`),
`CDC_OPTION_INVALID`, `CDC_NO_COLUMNS` and `CDC_COLUMN_TYPE_REQUIRED` (a topic
cannot be introspected: every column declares a type), `CDC_KEY_REQUIRED` (the
target's merge keys are how a record is matched to a row), `CDC_UNSUPPORTED_TYPE`
(`array<>`, `map<>`, `struct<>`), `CDC_BAD_RECORD` (names the topic, partition
and offset; `onBadRecord: skip` counts it and goes on),
`CDC_POSITION_UNAVAILABLE` (retention deleted records the stream had not read,
or the topic was recreated; the message says what to do).

**Type mapping.** The declared column types are the schema. Debezium logical
types are read exactly: `io.debezium.time.*` dates and timestamps (milli,
micro, nano, zoned), Connect `Date`/`Time`/`Timestamp`, `Decimal` and
`VariableScaleDecimal`. Without the schema wrapper the declared type carries
the meaning alone. Keys with no declared column are dropped and counted; a
column added mid-stream reaches the target under `onNewColumn: add`.

**Snapshot.** None: a topic is its own history. The stream starts at the
target's committed offset or, on a first start, at `startAt` (`position`
earliest or latest, or a `timestamp`). The offset is a vector of per-partition
next offsets.

**Why not `Conn.ReadBatch`.** An earlier version of this driver dropped
read-committed after a fetch timeout. Two things were wrong in kafka-go's
`Conn`: it asks the broker for read-committed but then discards the response's
list of aborted transactions and delivers the transaction control records as
data, so aborted records arrive anyway; and when the position is *at* the last
stable offset while the high-water mark is past it (a transaction is open) the
broker answers with an empty record set that the `Conn` parses as truncated,
returning an unexpected-EOF error and closing its connection, after which every
read on it fails. That was the timeout. The reader now makes the fetch with the
protocol messages directly (`fetch.go`) and filters as Kafka's own consumer
does: the aborted-transaction list says where each aborted producer's
transaction began, its transactional batches are skipped up to the abort
marker, control batches are never delivered, and an empty answer is an empty
answer.

**Known limits.** Ordering is per partition (see above). Changing a topic's
partition count re-hashes keys; the connector notices new partitions and
starts them at their earliest offset, and the changes around the change can
be applied out of order. A compacted topic loses intermediate states by
design. `consumerGroup` reporting is best effort and never read back.

## Operations

```sh
artio-etl validate  --file orders.cdc.json          # shape, drivers, untyped columns
artio-etl serve     orders.cdc.json --connections-file connections.json --catalogs-file catalogs.json \
                    [--progress-addr 127.0.0.1:8780] [--progress-origin url] [--batch-rows 10000] [--batch-interval 1s] \
                    [--queue 4] [--memory 2GiB] [--spill-dir /var/tmp/artio-etl] [--exit-when-caught-up]   # alias: stream
artio-etl replay    orders.cdc.json --from 0/16B3748 ...     # an offset, or an RFC 3339 time
artio-etl cdc status orders.cdc.json --catalogs-file catalogs.json
```

**serve** runs every cdc block of the document, one pipeline per block, until
it is stopped or one of them fails. On start each block reads the committed
offset from its target table and either resumes there, or takes its snapshot
(see [Exactly-once](#exactly-once)). With `--exit-when-caught-up` it stops
once the table has everything the source has, which is what a scheduled drain
or a test wants.

**replay** re-streams from a position: a driver offset (`0/16B3748` for
Postgres, a GTID set for MySQL, `[{"partition":0,"last":12619}]` for Kafka) or an RFC 3339
time. It is `serve` with the starting point forced and nothing skipped; the
position must still be in the source (`CDC_POSITION_UNAVAILABLE` otherwise; for a
time, the replay covers what the source still holds since then, which on Postgres is
from the slot's confirmed position on; SQL Server and Oracle map a time with the
server's offset from UTC as it is now, so a time from the other side of a daylight
saving change is taken an hour out)
and the target must be a `cdc` (replace) one (`CDC_REPLAY_HISTORIZED`). See the
replay-window caveat above.

**cdc status** reads only the target table, so it works with the stream
stopped. It prints, per block, `driver`, `table`, the committed `offset`,
`lagUnit` (what a distance between two such offsets counts, see below),
`snapshot` (`in-progress` or `complete`), `lastCommit`, `rows` and a `note`.
It cannot say lag, which needs the source; `/metrics` does.

### Build flavours

The default `artio-etl` is pure Go, static and CGO-free. One flavour adds the
ODBC dialect:

```sh
go build ./cmd/artio-etl                      # default: no ODBC, CGO-free
go build -tags odbcsql ./cmd/artio-etl        # adds odbc://, db2://, teradata://
```

`-tags odbcsql` needs CGO, a C compiler, the unixODBC headers (on macOS with
Homebrew's unixodbc, `CGO_CFLAGS=-I/opt/homebrew/include
CGO_LDFLAGS=-L/opt/homebrew/lib`), and at run time the driver manager and the
database's ODBC driver. Only the `changetable` cdc driver and a JDBC-style table
read use it. `ci/check.sh` vets the tagged flavour when it finds `sql.h`, and
says it skipped when it does not. Without the tag the three schemes are
`CDC_UNSUPPORTED_CONNECTION` (cdc) or `CONNECTION_UNAVAILABLE` (a table read),
each naming the tag.

### Metrics

`GET /metrics` on `--progress-addr` is JSON: `pipeline`, `uptime`, and per block:

| field | meaning |
|---|---|
| `block`, `driver`, `table` | the block, its cdc driver, its target table |
| `state` | `starting`, `snapshot`, `streaming`, `maintaining`, `failed`, `stopped` |
| `error` | the typed error that stopped it, `CODE: message` |
| `offset`, `head` | the committed offset and the source's current end, `<driver>:<position>` |
| `lag`, `lagUnit` | the log between them, and what it counts: `bytes` (postgres WAL; mysql without GTIDs), `transactions` (mysql with GTIDs), `records` (kafka, summed over partitions, to the last stable offset), `seconds` (mongodb, of oplog), `lsn` (sqlserver: the difference of two LSNs, an order and not a size). `0` is caught up. |
| `caughtUp` | nothing queued and no lag |
| `eventLagMs` | now minus the source commit time of the newest applied change (0 when caught up) |
| `batches`, `rows`, `changes`, `transactions` | applied so far; `rows` after per-key collapse, `changes` before it (Kafka: a "transaction" is a record) |
| `batchesPerSec`, `rowsPerSec` | over the last 10 s |
| `latencyP50Ms`, `latencyP99Ms` | source commit to table commit of a batch's oldest transaction |
| `lastCommit`, `reconnects`, `queueDepth`, `snapshotRows` | |
| `dataFiles`, `deleteFiles` | the table's file counts as of its last commit (from the snapshot summary); `deleteFiles` is what every reader pays to apply |
| `maintenance` | present when the target declares it: see [Maintenance](#maintenance) |

`GET /healthz` returns the same body, status 503 once any block is `failed` or
`stopped`. `GET /progress` and `/progress.json` are the engine's common progress
stream.

An address with no host (`:8780`) binds `127.0.0.1`; a probe or scraper on
another machine needs the host named, e.g. `--progress-addr 0.0.0.0:8780`. No
CORS header is sent unless `--progress-origin` names the one browser origin
allowed to read the endpoints.

### Stopping, and the controls there are

There are no runtime feature flags for CDC. The controls are these.

- **SIGINT / SIGTERM** stop gracefully: the batch being committed is finished
  (the commit runs outside the cancelled context), then the process exits. The
  next start resumes from the table.
- **SIGKILL** is safe by construction and is tested (the kill -9 tests below):
  the table holds a batch and its offset or neither.
- **A block that fails** (a typed error such as `CDC_TYPE_CHANGED`) stops the
  process, naming the code, and `/healthz` goes 503. A typed error is a fact
  about the source or the target that waiting will not change, so it is not
  retried; connection loss is, with backoff (250 ms to 30 s), resuming from the
  last handed-over offset.
- **To retire a stream** stop the process and, on Postgres, drop the slot
  (`SELECT pg_drop_replication_slot('artio_orders')`): an unconsumed slot makes
  the server hold WAL until it fills the disk. Other sources hold nothing for a
  stopped consumer.

### Backpressure

Memory is bounded by construction. A bounded queue (`--queue`, default 4
batches) sits between the connector and the sink; when the sink is behind, the
connector blocks on the queue, a blocked connector stops reading, and the
pressure reaches the source: the walsender's send buffer (Postgres), the
binlog dump connection (MySQL), the cursor (MongoDB), the per-partition fetch
loops (Kafka), the poll loop (SQL Server). A batch is cut at `--batch-rows`
changes or `--batch-interval`, always at a transaction boundary. The resident
set in the throughput runs below was 117 to 329 MB.

### Memory

`--memory` is the ceiling `serve` and `replay` work under, as it is for `run`
([MEMORY.md](MEMORY.md)). Without it a batch is bounded by rows only, and a source
transaction, however large, is held whole.

With it, the budget is divided evenly between the document's blocks. Half of a
block's share is for the batches in flight: the one being read, those in the queue
and the one being applied, `--queue` + 3 in all. A batch is cut when it reaches its
part of that, a snapshot is committed in pieces of the same size, and a transaction
that passes it is written to `--spill-dir` as it arrives.

A spilled transaction is applied without splitting it. Its changes are divided by
key into as many parts as it takes for each to fit; each part is reduced to the last
row of its keys, projected and written to the table's data files; and one Iceberg
commit adds them all, supersedes the old rows and carries the offset. A reader sees
the table before the transaction or after it. A crash part-way leaves the table and
its offset as they were, and the transaction is read again. Its spill files are
removed when it is applied, and those of a process that was killed at the next start
([MEMORY.md](MEMORY.md#spill-files)).

| one transaction of 1.43 million changes (1 million inserts, then updates, key changes and deletes) | peak resident memory |
|---|---|
| v1.7.4, Postgres and MySQL (`--memory` was read and not applied) | 3,250 MB and 3,240 MB |
| `--memory 512MiB`, Postgres and MySQL, merge-on-read | 387 MB and 391 MB |
| `--memory 512MiB`, Postgres, copy-on-write | 549 MB |
| `--memory 256MiB`, Postgres merge-on-read, MySQL copy-on-write | 378 MB and 434 MB |
| `scd2` target, Postgres, `--memory 512MiB` (v1.7.4: 3,749 MB) | 853 MB |

(Postgres 17 and MySQL 8.4 in containers on a 12-core Apple Silicon Mac, one run each,
the target compared with the source row for row after it.) The budget counts what
the engine holds of the data; the process around it, and what a Parquet writer
buffers, are why a small one is passed by the resident set. The Go runtime's soft
limit is set a quarter above the budget.

What still has to fit is refused by name, before anything is committed
(`MEMORY_BUDGET_EXCEEDED`), and the stream stops at the last committed offset:

- the merge keys of one commit, in half of the share. For the transaction above,
  1 million `bigint` keys, that is under 256 MiB with either strategy, while 128 MiB
  is refused with `copy-on-write`; `merge-on-read` needs less;
- one row larger than the share;
- `databricks`: one Delta commit, and `snowflake`: one poll, in half of the share.
  Their feeds give an update as two rows in no order, which are paired in memory.

`--permit-over-budget` goes on instead. Two things are outside the count: a MySQL
transaction the server compressed (`binlog_transaction_compression`), which the client
unpacks whole before it can be spilled (`serve` warns when the server has it on), and
the rows an `scd2` merge closes, which are held until its commit and reported when they
pass the budget.

## Maintenance

Merge-on-read writes, per batch, new data files and an equality delete file, and
nothing removes either. Every reader pays to apply every delete file, and the
table's snapshots and manifests grow without bound. `artio-etl maintain` and a
target's `maintenance` block (contract 1.10) rewrite the files and expire the
snapshots.

```sh
artio-etl maintain orders.cdc.json --catalogs-file catalogs.json            # every iceberg target of the document
artio-etl maintain lake cdc.orders --catalogs-file catalogs.json --dry-run   # catalog, table
        [--compact] [--expire]            # neither flag means both
        [--target-file-size 128MiB] [--min-delete-files 1]
        [--retention 7d] [--keep 3] [--max-attempts 5] [--json]
```

```json
"targets": [{"block": "orders", "format": "iceberg", "catalog": "lake", "table": "cdc.orders",
  "load": {"mode": "cdc", "...": "..."},
  "maintenance": {"compactEvery": "10m", "expireEvery": "1d", "retention": "7d", "keep": 3, "targetFileSize": "128MiB"}}]
```

`compactEvery` and `expireEvery` are a duration (`10m`, `1h`, `2d`) or a count of
applied batches (`"50 commits"`); `retention` accepts days. The block needs
`"version": "1.10"` and a cdc target (`MAINTENANCE_NEEDS_CDC` otherwise).
Contract versions are now compared as numbers; before, `"1.10"` would have
sorted below `"1.7"`.

### Compaction

Per partition (and partition spec), a data file is taken when it is under 75% of
the target size, or when at least `--min-delete-files` (default 1) delete files
apply to it whatever its size. Taken files are packed first-fit-decreasing into
bins of the target size; each bin is read with its deletes applied (iceberg-go's
scan) and written as files at the target size, and a bin of one file with
nothing applying to it is dropped. All bins commit in **one `replace` snapshot**
that also removes every equality and position delete file that no surviving data
file can be affected by (an equality delete applies to files of an overlapping
partition with a lower sequence number; a position delete to the file it names,
or to lower-or-equal-sequence files of an overlapping partition). The rewritten
files take the replace snapshot's sequence number, so the deletes that were
applied while reading cannot be applied again; this is checked on the files in
`TestRewrittenFilesTakeTheCommitsSequenceNumber`. The stream's offset and
watermark are copied onto the replace snapshot's summary, because
artio-load reads the watermark newest-snapshot-first. Files with deletion vectors
(format version 3) are left alone.

**Because every file older than a delete file in its partition has that delete
applying to it, on an unpartitioned CDC table the default rewrites the whole
table every pass.** That is what makes the delete files removable, and what
`--min-delete-files` (a higher threshold, or -1 for size only) trades away.
Rewriting only the files an equality delete actually matches is not built.

**Why a historized table is safe.** `closeAndInsert` re-emits each superseded
open row as a standalone closed row before the equality delete supersedes the
original, and the delete matches `(keys, current flag = true)` only, so applying
the deletes removes only open rows whose content already lives in closed rows.
`TestCompactingAHistorizedTableKeepsEveryVersion` builds a historized table
through eight merge-on-read batches (updates, deletes, a re-insert of a deleted
key, a delete of a re-inserted key), compacts it three times in the middle of
the history, and after every batch compares every row and column with an
uncompacted twin and a copy-on-write twin: identical each time.

### How the rewrite commits, and what checks it

iceberg-go provided the scan that applies deletes, the writer, the `replace`
commit (`RewriteFiles`), and a conflict check that rejects any equality delete
added by a concurrent snapshot. That check runs only on iceberg-go's retry path,
which runs only when the catalog says "commit failed" in iceberg-go's own
sentinel; the hadoop catalog's requirement failure is a plain error and is not
retried at all, and a data file removed by another commit is not checked. So the
validation is built here (`internal/maintain/files.go`, `validate`):

1. Read snapshot S: the live data and delete files, and the plan.
2. Write the new files.
3. Load the table as it is now. Refuse if S is not an ancestor of the head, if a
   file being replaced or a delete file being removed is no longer live, or if a
   delete file that was not live in S is live now and could apply to a rewritten
   file: any equality delete in an overlapping partition (an unpartitioned
   delete overlaps everything), any position delete naming a rewritten file, or
   naming none in an overlapping partition. The two live sets are compared rather
   than the snapshots between them, which is exact when manifests were merged in
   between. A refusal deletes the new files and starts over from the new snapshot
   (`--max-attempts`, default 5, then `MAINTENANCE_CONFLICT`).
4. Commit with a requirement that the branch head is the snapshot just
   validated against. iceberg-go's own commit retry is switched off for this
   commit, so a lost race comes back to step 3 and not to a re-send nobody
   validated.

Only appends by other writers pass the check. On a table written without a
pause a pass can lose every attempt; the serve integration runs it between
batches for that reason, and a pass that gives up is retried at the next
schedule.

`TestLiveCompactionRacingTheStream` runs a Postgres CDC stream into a replace
table and a historized table, plus an untouched twin block reading the same
source, while another goroutine compacts the first table in a loop; every second
cycle holds its finished files until the stream has committed once more, the
moment a rewrite is wrong if nothing checks. At the end the compacted table equals
the twin (every row, every version) and, for the replace table, the source. In
the last run, replace: 334 source operations, 33 cycles, 13 rewrote, 19 gave up,
86 conflicts caught; historized: 332, 26, 12, 13, 58. **With the check disabled
(`ARTIO_MAINTAIN_BREAK_VALIDATION=1`) the replace subtest fails: "key 41 is in the
target twice"** (an earlier broken run left the stream wedged until the test's
timeout). The check was then restored; the same switch fails the in-process
`TestCompactionRacingTheSinkLosesNothing` and
`TestWithValidationOffTheSameRaceLosesTheDelete` (the deleted key comes back).

To make that race survivable the CDC sink now rebuilds a batch from the table as
it then is when its commit lost to another writer (`CDCSink.Apply`, up to 8
times, settled by the committed offset if a reply was lost). Before, a foreign
commit between a batch being built and committed failed the batch and stopped
the stream.

**The hadoop catalog is not a compare-and-swap.** It commits by renaming the next
metadata file into place, rename replaces an existing file, and the existence
check before it is not atomic: two goroutines committing 150 property updates each
kept 193 of 300. The first live run of the test above found a resurrected delete
for exactly this reason. Within a process the engine now serializes hadoop
catalog commits (`internal/sources/catalog_hadoop_commit.go`), which is what makes
`serve` plus its own maintenance, and the tests, sound. Two processes writing one
hadoop-catalog table are exactly as safe as that catalog; a REST, Glue or Hive
catalog is a real compare-and-swap and needs none of it. The live test ran on a
hadoop catalog only; it was not run against a REST catalog.

### Expiry

A snapshot is removed when it is older than `--retention` (default 7d) and not
among the `--keep` newest of its branch (default 3); the current snapshot, and a
snapshot a tag or branch points at, is never removed (a ref's own retention
settings take precedence). The commit names the exact snapshots and asserts every
ref's head, so a writer that commits meanwhile makes the pass look again. Then the
files only expired snapshots reference are deleted, computed from the manifests as
the difference between what the expired snapshots keep alive and what the retained
ones do (manifest lists, manifests, live data and delete files, statistics files); a
file shared with a retained snapshot stays. The deletes come after the metadata
commit, so a failure leaves unreferenced files and never a snapshot pointing at
deleted ones. `--dry-run` lists every path. A reader still scanning an expired
snapshot loses its files; the retention is the promise about that.

`TestExpiryDeletesExactlyTheFilesOnlyExpiredSnapshotsReference` checks, on a table
with two compactions in its history, that what is left on disk is exactly what the
retained snapshots reference (no extra, none missing) and that every retained
snapshot still scans. The CDC offset (table property) and watermark (summary of
the newest snapshot) are untouched: `TestExpiryLeavesTheStreamsPositionAlone`
compares `cdc status`, the sink's offset and the head summary across an expiry, and
`TestLiveServeRunsMaintenanceBetweenBatches` expires a live stream's table offline,
compares `cdc status` before and after, restarts `serve`, and sees it resume from
the table's offset (zero snapshot rows copied) and end equal to the source.

### In serve, and backpressure

Maintenance runs on the goroutine that applies batches, between two batches (and
on a timer when the stream is idle), so this process never races itself; the
validation above is for other writers. While a pass runs nothing is applied: the
queue (`--queue`) fills, the connector blocks on it, and the source holds the log
from the committed offset (nothing is acknowledged that is not in the table). That
is backpressure, never loss, and it shows: `state` is `maintaining`, `queueDepth`
rises, and `maintenance.blockedBatches` is the most batches that were waiting
behind a pass when it ended. `maintenance` in `/metrics`: `running`, `runs`,
`errors`, `totalSeconds`, `lastError`, `compactions`, `lastCompaction`,
`lastCompactionMs`, `lastDataFilesBefore/After`, `lastDeleteFilesBefore/After`,
`lastBytesWritten`, `lastConflicts`, `deleteFilesRemoved`, `bytesRewritten`,
`expirations`, `lastExpiration`, `snapshotsExpired`, `filesDeletedByExpiry`; the
block's `dataFiles` and `deleteFiles` are the table's counts after every commit. A
failed pass is logged and retried at its next schedule; it does not stop the stream.
In the live run (`compactEvery: "40 commits"`, `expireEvery: "60 commits"`, 937
single-transaction batches into a 60,000-row table): 23 compactions (the last one
228 ms, 34 data files and 40 delete files down to 1 and 0), 15 expirations removing
1,637 snapshots, 31 passes and 6 s in all, no errors; the queue reached its depth of
4 while a pass ran (150 samples in state `maintaining`); the target equalled the
source at the end.

### Readers before and after

`TestWriteReaderFixture` builds a replace and a historized table through the sink
as merge-on-read, records the head, compacts, and records the head again;
`scripts/maintain_readers.py` reads both snapshots of each through DuckDB's iceberg
extension and Spark, and compares with the engine's rows (every column).

| reader | before compaction (delete files present) | after (data files only) |
|---|---|---|
| this engine (iceberg-go scan) | rows as expected | same rows |
| DuckDB 2.0.0, iceberg extension 4c0c0874c4 | **applies the equality deletes: identical rows** (replace, historized, and 200k rows) | identical |
| Spark 4.1.4 with iceberg-spark-runtime-4.1_2.13 1.12.0 | **applies the equality deletes: identical rows** | identical |

Spark 4.2.0 is installed locally but no Iceberg runtime for it is published (4.0
and 4.1 are the newest); 4.1 against 4.2.0 fails with
`IncompatibleClassChangeError`, so the matrix used a pyspark 4.1.4 in a scratch
directory. No reader tested failed to apply the equality deletes. The readers
that do not (engines that read to format version 2 only, and anything that reads
the data files directly) are the reason to compact, and are untested here.

Measured, one laptop, local disk, after building the table the way a stream does
(a 200,000-row seed batch, then 200 batches of 400 updates and 40 inserts, each
batch one data file and one equality delete file):

| | before | after |
|---|---|---|
| data files / delete files | 201 / 201 | 1 / 0 |
| compaction | 1,252 ms, 2.27 MiB read, 1.49 MiB written | |
| engine full scan (208,000 rows, second read) | 617 ms | 38 ms |
| DuckDB `count(*), sum(score)` | 67 ms | 12 ms |
| Spark (same query, includes JVM warm-up) | 1,473 ms | 50 ms |

The small replace and historized tables (about 40 files each) compacted in
about 150 ms and read in 23-26 ms before and 2-3 ms after.

### Not built

- **Orphan files.** A file no snapshot references (a writer that crashed after
  writing and before committing, or a rewrite attempt's manifests when its commit
  lost) is found by listing the table's directory and subtracting, and "abandoned"
  needs an age that this does not choose.
- Rewriting only the files an equality delete actually matches; sorting during
  the rewrite; deletion vectors.
- A pass that cannot be starved by a table written without pause, short of the
  serve integration.
- A REST-catalog run of the live test (see above).

## Error catalogue

Every `CDC_*` code is a constant in `internal/cdc/errors.go`, with its meaning, and a test fails the build if any other string literal in the engine spells one. **This table is generated from that file**: `TestDocCatalogueMatches` in `internal/cdc` fails when the two disagree, and `ARTIO_REGEN_CDC_DOC=1 go test ./internal/cdc -run TestDocCatalogueMatches` rewrites it. A typed error stops the stream and is not retried: each is a fact about the source or the target that waiting will not change. The message of each names the statement that fixes it where there is one.

<!-- cdc-codes:begin (generated from internal/cdc/errors.go; see errors_doc_test.go) -->
74 codes.

| code | meaning |
|---|---|
| `CDC_BAD_OFFSET` | text that is not an offset of this driver (wrong shape, or another driver's) |
| `CDC_POSITION_UNAVAILABLE` | the log no longer holds the position to resume from (slot lost, binlog purged, oplog rolled, topic retention); a replay or snapshot when-needed is the way back |
| `CDC_PROTOCOL` | the server sent something the connector cannot read (a malformed message, a value of the wrong width) |
| `CDC_STREAM_INVALIDATED` | the source ended the stream (mongodb invalidate: collection dropped, renamed or database dropped) |
| `CDC_SNAPSHOT_TOO_OLD` | the snapshot copy outlasted the server's snapshot history (mongodb) |
| `CDC_SNAPSHOT_LOCK` | the brief table lock that fixes the snapshot position could not be taken in time (mysql) |
| `CDC_UNSUPPORTED_DRIVER` | the document names a cdc driver this engine does not have |
| `CDC_UNSUPPORTED_CONNECTION` | the connection's URL is not a form this driver opens |
| `CDC_OPTION_MISSING` | a driver option it cannot do without was not given (the message names it) |
| `CDC_OPTION_INVALID` | a driver option has a value the driver cannot use (the message names it) |
| `CDC_COLUMN_TYPE_REQUIRED` | a column of a block on a source that cannot be introspected (mongodb, kafka) has no declared type |
| `CDC_KEY_NOT_PROJECTED` | a target merge key is not one of the block's projected columns |
| `CDC_KEY_REQUIRED` | the source cannot identify rows without the target's merge keys and none were given (kafka) |
| `CDC_NO_COLUMNS` | the block declares no column of a source that cannot be introspected (kafka) |
| `CDC_NO_CDC_BLOCK` | `serve` or `cdc status` was given a document with no cdc block |
| `CDC_REQUIRES_SERVE` | `run` was given a document with a cdc block; a stream runs under `serve` |
| `CDC_TABLE_NOT_FOUND` | the table (collection, topic) does not exist, or is not a kind the driver can follow |
| `CDC_TOPIC_NOT_FOUND` | the kafka topic does not exist or has no partitions |
| `CDC_TABLE_DROPPED` | the table was dropped while streaming (mysql) |
| `CDC_TABLE_RENAMED` | the table was renamed while streaming (mysql) |
| `CDC_COLLECTION_DROPPED` | the collection was dropped while streaming (mongodb) |
| `CDC_NOT_PUBLISHED` | the table is not in the publication (postgres) |
| `CDC_PUBLICATION` | the publication does not publish every insert, update and delete (postgres) |
| `CDC_SLOT_ACTIVE` | the replication slot is in use by another process (postgres) |
| `CDC_REPLICA_IDENTITY` | the replica identity does not give the key on an update or delete (postgres); the message has the ALTER TABLE |
| `CDC_TOAST_UNCHANGED` | an update left out an unchanged out-of-line value and the old row is not available to fill it (postgres) |
| `CDC_BINLOG_DISABLED` | the server writes no binary log (mysql) |
| `CDC_BINLOG_FORMAT` | binlog_format is not ROW (mysql) |
| `CDC_ROW_IMAGE` | the binlog row image omits columns (binlog_row_image not FULL, or partial JSON) (mysql) |
| `CDC_ENGINE` | the table is not InnoDB, which a consistent snapshot needs (mysql) |
| `CDC_GENERATED_COLUMN` | a VIRTUAL generated column the binlog does not carry (mysql) |
| `CDC_PRIVILEGE` | the login lacks a privilege the connector needs (REPLICATION SLAVE, REPLICATION CLIENT, SELECT, LOCK TABLES on mysql; read on the change tables on sqlserver); the message has the GRANT |
| `CDC_NOT_REPLICA_SET` | the server is a standalone mongod; change streams need a replica set or sharded cluster |
| `CDC_IMAGES_REQUIRED` | fullDocument whenAvailable/required needs changeStreamPreAndPostImages enabled on the collection |
| `CDC_BEFORE_IMAGE_MISSING` | an update or delete arrived without the before image the merge key needs and the server did not retain it (mongodb) |
| `CDC_KEY_UNAVAILABLE` | a merge key other than _id with no pre-images, so a delete cannot be matched (mongodb) |
| `CDC_NO_KEY` | the table has no primary key and the target names no merge key (sqlserver) |
| `CDC_NOT_ENABLED` | change data capture is not enabled on the database (sqlserver); the message has the EXEC |
| `CDC_TABLE_NOT_ENABLED` | change data capture is not enabled on the table, or it has no usable capture instance (sqlserver) |
| `CDC_AGENT_NOT_RUNNING` | SQL Server Agent is not running, so nothing fills the change tables (sqlserver) |
| `CDC_CAPTURE_JOB` | the capture job does not exist or is disabled (sqlserver) |
| `CDC_CAPTURE_INSTANCE_NOT_FOUND` | the capture instance the document names does not exist (sqlserver) |
| `CDC_CAPTURE_NOT_STARTED` | the capture job has not scanned the log past the snapshot's start, so there is no position to stream from (sqlserver) |
| `CDC_CAPTURE_COLUMNS` | the capture instance does not capture a column the block projects (sqlserver) |
| `CDC_CAPTURE_STALE` | a column was added or dropped after the capture instance was made; create a second instance (sqlserver) |
| `CDC_NULL_KEY` | a change has a null in a key column, so it cannot be matched to a row |
| `CDC_BAD_RECORD` | a record cannot be decoded (kafka); onBadRecord skip counts it instead of stopping |
| `CDC_BAD_VALUE` | a value does not read as its column's type (sqlserver) |
| `CDC_VALUE_OUT_OF_RANGE` | an unsigned bigint above the largest signed bigint, which the column type cannot hold (mysql) |
| `CDC_CHARSET` | a text column in a character set the connector does not convert to UTF-8 (mysql) |
| `CDC_UNSUPPORTED_TYPE` | a column type the driver does not read; declare it as another type or leave it out of the block |
| `CDC_TYPE_MISMATCH` | a field holds a different type than the column declares (mongodb); the message names the document _id |
| `CDC_TYPE_CHANGED` | a column changed type mid-stream; the stream stops rather than write a mixed column |
| `CDC_KEY_DROPPED` | a key column the target merges on was dropped from the source |
| `CDC_COLUMN_DROPPED` | a column the block projects was dropped from the source |
| `CDC_COLUMN_NOT_FOUND` | a merge key or declared column is not a column of the table |
| `CDC_SCHEMA_MISMATCH` | the log's rows have a different shape than the connector knows (mysql) |
| `CDC_DDL_UNSUPPORTED` | a DDL statement the connector cannot follow because the server logs no column names (binlog_row_metadata is not FULL) (mysql) |
| `CDC_TRUNCATE_UNSUPPORTED` | a truncate reached a historized (scd2) target, which has no way to close every open version |
| `CDC_REPLAY_HISTORIZED` | a replay into a historized target would open versions out of order |
| `CDC_TARGET_NOT_EMPTY` | the target holds rows and no committed offset, so the snapshot would overwrite them |
| `CDC_MIXED_DOCUMENT` | a cdc block beside a batch block in one document |
| `CDC_STREAM_JOIN` | a join or aggregate reads a cdc block |
| `CDC_TARGET` | a cdc block's target is not an Iceberg merge target, or the block has none or two |
| `CDC_UNSUPPORTED_BLOCK` | a block feature a change stream cannot apply (filters, limit, generator, when, quality, window) |
| `CDC_CDF_DISABLED` | the Delta table does not have delta.enableChangeDataFeed = true; the message has the ALTER TABLE (databricks) |
| `CDC_NO_WAREHOUSE` | the connection names no SQL warehouse (httpPath), which every poll of the change feed is a query on (databricks); a snowflake connection with no warehouse, which every poll needs (snowflake) |
| `CDC_NOT_THREE_PART_NAME` | the table is not a Unity Catalog three-part name catalog.schema.table; the message has the fix (databricks) |
| `CDC_CHANGE_TRACKING_OFF` | CHANGE_TRACKING is not on for the table, which the CHANGES clause needs; the message has the ALTER TABLE (snowflake) |
| `CDC_CAPTURE_NOT_RUNNING` | the replication capture that fills the change table is not running (changetable, db2-sqlrep layout); the message has the asncap command |
| `CDC_NOT_REGISTERED` | the source table is not registered with the replication capture, or the register table is missing, so its change table cannot be found (changetable, db2-sqlrep layout); the message has the ASNCLP steps |
| `CDC_ARCHIVELOG` | the database is not in ARCHIVELOG mode, so LogMiner has no archived redo to read; the message has the statements (oracle) |
| `CDC_SUPPLEMENTAL_LOGGING` | minimal supplemental logging is off, or the table does not log every column, so an update or delete does not carry the whole row; the message has the ALTER (oracle) |
| `CDC_CONTAINER` | the connection is not to CDB$ROOT of a container database, or the named pluggable database is missing or closed; the message has the common-user setup (oracle) |
<!-- cdc-codes:end -->

## Verification matrix

**live** means the scenario ran against a real server of that kind (container names and commands in the headers of the live test files and in the table of the last full pass below); **unit** means only tests without that server cover it (decoders, collapse, the sink, the catalog checks, a fake `database/sql` driver for snowflake and databricks); **not run (reason)** means no test of it has executed, and a bare "not run" is not used. `snowflake` and `databricks` have no live cell at all, for the reasons in the cells and in the introduction; `sqlserver` is live on SQL Server 2022 (x86-64, WSL2); `changetable` is live on Postgres 16 only.

| scenario | postgres | mysql | oracle | mongodb | sqlserver | changetable | snowflake | databricks | kafka |
|---|---|---|---|---|---|---|---|---|---|
| snapshot, then stream; target equals source; no gap, no duplicate | live | live | live | live | live | live (Postgres 16 triggers) | not run | not run | live (no snapshot phase: from earliest) |
| a multi-statement transaction lands whole in one batch | live | live | live | live | live | live | not run (and by design: a batch is a poll) | unit (a Delta commit is one transaction); live not run | not run (n/a: a batch ends on a record boundary) |
| `kill -9` mid-stream, restart, exactly once | live | live | live | live | live | live | not run | not run | live |
| schema: a column added mid-stream flows | live | live | live | not run (n/a: schemaless) | live (`CDC_CAPTURE_STALE`, then flows through a second capture instance) | live | unit | unit | live |
| schema: a type change is refused | live | live | live | live (`CDC_TYPE_MISMATCH`: schemaless) | live (at startup) | live | unit | unit | not run (n/a: declared types; an undecodable record stops or is skipped, live) |
| historized (scd2) target keeps closed and open versions | live | live | live | unit (sink only) | live | live | not run | not run | unit (sink only) |
| retention or position unavailable is refused, not skipped | not run (slot loss not tested) | live (purged binlog) | live (archived logs deleted) | live (oplog rolled past the offset, `ARTIO_CDC_MONGO_ROLL=1`, nightly) | live (change table cleaned past the offset) | live (rows pruned) | unit | unit | live (retention trim) |
| `cdc status` and resume from the table's own offset | live | live | live | live | live | live | unit (live test written) | unit | live |
| throughput (changes/s, [Throughput](#throughput)) | live: 164k-180k | live: 181k | live: 58.8k burst | live: 3.3k-3.7k (capped by MongoDB) | live: 150k backlog | live: 316k-339k backlog | not run | not run | live: 80k-104k |

Reading the matrix:

- The **scd2** cells that say "sink only" rest on the sink's historized tests (`internal/targets/cdcsink_test.go`), which no driver feeds; they say the target logic is right and nothing about the driver.
- The **snapshot** is a phase of every driver but Kafka, which has no snapshot (a topic is read from `earliest`).
- `changetable`'s live column was run with three layouts on Postgres 16 (generic, generic-rows, db2-shaped); the db2 layout is checked against a table shaped like DB2 SQL Replication's CD table, **not against ASN Capture**.

What each driver's own suite covers beyond those nine rows, with the same live / unit / not run meaning:

- **postgres.** live: startup refusals (replica identity, publication; 2 tests), a transaction never seen in part, updates and deletes, truncate through the sink (unit). not run: a table without a primary key merging on the declared key, snapshot and stream agreeing on every type, a lost slot.
- **mysql.** live: row-image refusal, `startAt` GTID, a table without a primary key on the declared key, snapshot and stream agreeing on every type, key-changing updates. unit: truncate, collapse.
- **oracle.** live (`gvenzl/oracle-free:23-slim`, ARCHIVELOG, a CDB with `FREEPDB1`, connected to CDB$ROOT as a common user; `internal/cdcserve/cdc_oracle_live_test.go`): 200,000 rows copied while two writers insert, update and delete; a burst of 1,600 small transactions from four sessions loses none (which found and fixed the probe-order race under Offsets); a 2,000-change transaction is one batch; `ROLLBACK TO SAVEPOINT` and rolled-back transactions never appear; `ADD COLUMN` with a row written just before it, type change, dropped key, dropped projected column, rename, drop and truncate each with its code or effect; 15 columns across the Oracle types the same through the snapshot and through redo; the startup refusals (not logging every column, primary-key logging only, missing privileges with the `GRANT`s, connected to the PDB); a transaction open across the kill; the documented least-privilege user; **the idle heartbeat** (an idle stream's committed offset advances with no write to the table, and an open transaction keeps its floor in it). unit: ARCHIVELOG off and minimal supplemental logging off (they need a restart of the database), redo parser fixtures, offsets, the heartbeat decision, key-changing update decode, a table without a primary key.
- **mongodb.** live: images and `fullDocument` refusals, restart and status, collection dropped (typed stop after what preceded it is committed), updates and deletes. unit: every BSON type, before-image and changed key decode, untyped column refused before anything connects. not run: a changed non-`_id` key without pre-images.
- **sqlserver.** live (SQL Server 2022 CU27-GDR, Developer Edition, `mcr.microsoft.com/mssql/server:2022-latest` with `MSSQL_AGENT_ENABLED=true`, on x86-64 under WSL2; `internal/cdcserve/cdc_mssql_live_test.go` and `cdc_mssql_bench_test.go`): 200,000 rows snapshotted while two writers insert, update and delete; a 2,000-change transaction as one batch; an added column is `CDC_CAPTURE_STALE`, a restart without a second capture instance is refused again, and with one the stream resumes through both; a type change is `CDC_TYPE_CHANGED` at startup; `kill -9` of the `serve` subprocess with a writer running, then resume from the table's offset; scd2 versions; `cdc status` (offset `sqlserver:0x…`, unit `lsn`) and a restart that reads only what was written while stopped; an offset `sp_cdc_cleanup_change_table` removed is `CDC_POSITION_UNAVAILABLE`. unit: the startup refusals with the exact `EXEC`s (CDC off, table not enabled, Agent stopped, capture job missing or disabled, privilege), `CDC_NO_KEY`, LSN handling, transaction grouping, the decoder's key-change pair, type mapping and value conversion. not run: the type matrix through snapshot and change table against a server, Azure SQL, and the cleanup job on its own schedule (the suite runs the cleanup procedure by hand).
- **changetable** (live on Postgres 16): update as two rows and key-changing updates (generic-rows: 400 updates, 100 key moves, deletes); `onNewColumn ignore`, a projected column dropped, a 2,000-change transaction as one batch; the db2 layout's `CDC_CAPTURE_NOT_RUNNING` (state `I`, and a `SYNCHTIME` two hours old), `CDC_NOT_REGISTERED` and `CDC_COLUMN_NOT_FOUND`; the CD table and before-image prefix resolved from a register table whose columns are **written from the SQL Replication documentation, not read from a DB2**. unit: layout presets, operation mapping, sequence comparators (integer, binary, timestamp), offset round trip, the ODBC connection strings and DB2 and Teradata quoting. not run: DB2 and Teradata themselves, their types, and the trigger templates for them in the driver section (the Postgres one is what the live suite runs).
- **snowflake** (unit over a fake `database/sql` driver; live test in `internal/cdcserve/cdc_snowflake_live_test.go`, gated on `ARTIO_CDC_SNOWFLAKE_DSN`, never executed): the snapshot reads `AT` t0 and the first poll starts at t0; `CHANGES` row pairing (update, key change, interleaved rows, key swap, key reuse); the refusals (`CDC_NO_WAREHOUSE`, `CDC_CHANGE_TRACKING_OFF` with the exact `ALTER TABLE`, retention 0, not found); the SQL text of every statement; type mapping. Truncate: not applicable, `CHANGES` reports one as deletes.
- **databricks** (unit over a fake `database/sql` driver; live test in `internal/cdcserve/cdc_databricks_live_test.go`, gated on `ARTIO_CDC_DATABRICKS_DSN` and `ARTIO_CDC_DATABRICKS_SCHEMA`, never executed): describe, then the version, then `VERSION AS OF` that version, with the first range starting at the next; `_commit_version` grouping; images in either order, a lone key change, a swap, several rows per key, delete then insert in one commit; `CDC_CDF_DISABLED`, `CDC_NO_WAREHOUSE`, `CDC_NOT_THREE_PART_NAME`, privilege with the `GRANT`s; retention classification naming `delta.logRetentionDuration` and `VACUUM`. Truncate: expected to appear as deletes plus inserts, unverified. The Delta error-class names it classifies are unverified against a server.
- **kafka.** live (Redpanda): an aborted transaction never reaches the target and an open one holds back what follows (2 tests); a bad record stops or is skipped and counted; a Debezium workload with deletes and re-inserts; 6 crash-and-resume rounds with no gap or duplicate per partition; the contract fields (`topic`, `format`, `onBadRecord`, `onNewColumn`) drive every live test. unit: options and columns refused, logical-type conversions.
- **Every driver:** the backpressure bound is by construction, with no dedicated test; the startup refusal naming its fix is live for postgres, mysql, oracle and mongodb (and for sqlserver's `CDC_CAPTURE_STALE` and `CDC_TYPE_CHANGED`), and unit for sqlserver's prerequisite refusals, snowflake, databricks and kafka.

### What the last full pass ran

Since 2026-12-07 the live suites of every driver but `snowflake` and
`databricks` run nightly in `.github/workflows/live.yml`, started by
`ci/live.sh` and failing on any skip; the mongodb job sets
`ARTIO_CDC_MONGO_ROLL=1`, so the oplog roll-over test runs there. The table
below is the last full pass run by hand, kept for its commands.

The first three rows were run in the consolidation that wrote this section, against their own containers, with `go test ./...` and `sh ci/check.sh` green with the live environments unset. The rest are the previous full pass (after the Options refactor), not re-run since.

| suite | command | result |
|---|---|---|
| postgres | `ARTIO_CDC_PG_URL=postgresql://postgres:pw@127.0.0.1:55433/cdc go test ./internal/cdcserve -run Live` | 8 passed |
| oracle | `ARTIO_CDC_ORACLE_DSN='oracle://c%23%23artiocdc:...@127.0.0.1:52176/FREE' ARTIO_CDC_ORACLE_CONTAINER=<container> go test ./internal/cdcserve -run LiveOracle -timeout 40m` | 19 passed, 1 skipped (the bench), including the idle-heartbeat test |
| changetable | `ARTIO_CDC_CT_URL=postgresql://postgres:pw@127.0.0.1:55471/ct go test ./internal/cdcserve -run LiveCT` | 10 passed, 1 skipped (the bench) |
| mysql | `ARTIO_CDC_MYSQL_URL=mysql://root:pw@127.0.0.1:3307/cdc go test ./internal/cdcserve -run LiveMySQL` | 11 passed (previous pass) |
| mongodb | `ARTIO_CDC_MONGO_URL='mongodb://127.0.0.1:37017/?directConnection=true' go test ./internal/cdc/mongo -run Live` | 8 passed, 1 skipped (oplog roll) (previous pass) |
| kafka (Redpanda) | `ARTIO_CDC_KAFKA_BROKERS=127.0.0.1:19092 ARTIO_CDC_KAFKA_RPK=<container> go test ./internal/cdc/kafka -run Live` | 9 passed (previous pass) |
| sqlserver | `ARTIO_CDC_MSSQL_URL='sqlserver://sa:...@127.0.0.1:51433?database=cdcdb&encrypt=disable' go test ./internal/cdcserve -run LiveMSSQL` | 7 passed, 1 skipped (the bench; run separately with `ARTIO_CDC_MSSQL_BENCH=1`, passed); SQL Server 2022 CU27-GDR on an x86-64 machine (WSL2), 2026-12-07 |
| snowflake | `ARTIO_CDC_SNOWFLAKE_DSN=snowflake://... go test ./internal/cdcserve -run LiveSnowflake -timeout 40m` | **not run** |
| databricks | `ARTIO_CDC_DATABRICKS_DSN=... go test ./internal/cdcserve -run LiveDatabricks` | **not run** |

The containers are started as the live-test headers say (Postgres 16 with
`wal_level=logical`; MySQL 8.4 with `--binlog-format=ROW --binlog-row-image=FULL
--gtid-mode=ON --enforce-gtid-consistency=ON --binlog-row-metadata=FULL`;
MongoDB 7 `--replSet rs0` then `rs.initiate`; Redpanda in `dev-container` mode;
`gvenzl/oracle-free:23-slim` set up as the header of
`cdc_oracle_live_test.go` says; plain `postgres:16` for the changetable suite;
`mcr.microsoft.com/mssql/server:2022-latest` with `MSSQL_AGENT_ENABLED=true` and
`CREATE DATABASE cdcdb` for sqlserver).

## Throughput

One Mac (arm64), the source database in a Colima Docker VM, the engine as a
real subprocess on the host (so RSS is the engine's), Iceberg on local disk.
1M changes (40% inserts, 40% updates, 20% deletes) in transactions of 1000
unless noted, into a `cdc` target pinned to `strategy: merge-on-read`, with the
target compared to the source at the end of every run (all of them equal).
Latency is source commit to table commit of a batch's oldest transaction. Each
driver's figure comes from its own bench; they are one machine and one method,
and not one run, so read a row against its own caveats before comparing it with
another.

| driver | workload | build-run figure | re-measured on this tree | p50 / p99 | peak RSS |
|---|---|---|---|---|---|
| postgres | burst, 1M changes | 164k changes/s | 180k/s (260k/s written) | 636 ms / 1.3 s | 153 MB |
| postgres | paced 5k/s for 20 s | | 4.9k/s | 993 ms / 997 ms | 117 MB |
| mysql | burst, 1M changes | 181k changes/s | 182k/s (240k/s written) | 12 ms / 1.0 s | 154 MB |
| mysql | paced 5k/s for 20 s | | 4.6k/s | 988 ms / 998 ms | 126 MB |
| oracle | burst, 999,400 changes, 100,000-row table, three 512 MB redo groups | 58.8k changes/s (118k/s written; 17.0 s after the first write) | not re-measured | 750 ms / 3.4 s | 144 MB |
| oracle | paced, 99,400 changes in 24 s | 3.9k/s (4.1k/s written) | not re-measured | 596 ms / 2.9 s | 135 MB |
| mongodb | 1M changes in transactions of 1000 | 3.3k changes/s, capped by MongoDB's own transactional write rate | 3.7k/s (4m32s for 1M) | 1.34 s / 1.37 s | 125 MB |
| sqlserver | backlog: 999,400 changes written while the engine was stopped (9.7 s), then drained; 100,000-row table | 150k changes/s (6.7 s) | not re-measured | 7.0 s / 10.4 s | 256 MB |
| sqlserver | paced 5k/s for 20 s | 4.1k/s | not re-measured | 3.4 s / 5.4 s | 226 MB |
| changetable (generic) | backlog: 999,400 rows written while the engine was stopped, then drained | 316k changes/s (3.2 s) | not re-measured | 102 ms / 1.0 s | 200 MB |
| changetable (db2 layout) | the same | 339k changes/s (2.9 s) | not re-measured | 3.8 s / 5.8 s | 198 MB |
| changetable (generic) | paced 5k/s for 20 s | 4.9k/s | not re-measured | 1.02 s / 1.04 s | 135 MB |
| changetable (db2 layout) | paced 5k/s for 20 s | 4.7k/s | not re-measured | 1.02 s / 1.07 s | 140 MB |
| snowflake | | not measured: not run | | | |
| databricks | | not measured: not run | | | |
| kafka | 200k records, Debezium with schema wrapper | 104k records/s | 80k/s | 330-370 ms / 700-730 ms | 228-240 MB |
| kafka | 1M-record burst, no wrapper | 45k records/s, limited by the merge | 35-38k/s | 6.2-6.8 s / 23.6-25 s | 329 MB |

Caveats, all of which matter:

- **Merge-on-read was pinned.** The default (`strategy: auto`) is
  copy-on-write, which the build runs also measured; those numbers are not
  recorded in this repository. Merge-on-read is the fast write and obliges
  compaction, which is now built (see [Maintenance](#maintenance)); the runs
  below never compacted.
- **Source and engine share one machine**, and the source runs in a VM. A
  separate source host moves the ceiling.
- **The "re-measured" column was taken on a busy machine** (load average about
  11 while the Kafka runs were made) and after the Kafka reader was rewritten to
  read-committed; Kafka is where it is lower than the reported figure, and the
  cause was not isolated (machine load and the new fetch path are both
  candidates). Use the build-run figures as the claim and the re-measured ones as
  a check that the order of magnitude holds. The oracle and changetable rows
  were measured once, when those drivers were built.
- **Paced latency is the batch interval**, not the pipeline: with a 1 s
  `--batch-interval` a batch waits up to a second for more transactions (the
  oracle and changetable paced runs used a 100 ms poll; with the default 1 s
  poll end to end is up to 2 s).
- **Burst latency is queueing**: 1M changes arrive faster than they merge, and
  the p99 is how long the last of them waited. Oracle took its writes in 8.5 s
  and the engine drained them over the next 8.5 s.
- **Mongo's figure is Mongo's**: the source writes about 3.3k transactional
  changes/s on this machine, and the engine keeps up with it.
- **Oracle's cost is the database's**: every mining cycle pays a `START_LOGMNR`
  that reads the redo file holding the first unread SCN from its start (30 ms on
  the image's 10 MB logs, 121-132 ms on 512 MB logs when idle, 2.6-3.7 s when
  the stream is part-way through a large log). The 10 MB default logs were not
  benchmarked under load. The paced p99 is higher than a cycle's cost explains
  and its cause was not isolated. One run, one laptop.
- **Changetable's source is a local Postgres whose triggers write the journal at
  about 190k rows/s**: the backlog figure is the driver's ceiling (one
  `SELECT *` of a million rows in sequence order, assembled into 1000-row
  transactions, batched by 10k rows, merged), not DB2's or Teradata's, which
  have their own and lower rate; against a real ASN Capture, latency adds the
  capture's own commit interval (30 s by default). The two layouts' backlog
  latency differs by what each can see: the db2 layout has a commit time
  (`IBMSNAP_LOGMARKER`), so its latency includes how long the row sat in the
  backlog (about 5 s); the generic journal here has none, so its latency counts
  from the poll that read the row.
- **sqlserver was measured on another machine**: an x86-64 machine
  (AMD Ryzen 5 PRO 8500GE, 12 threads, 11 GB to WSL2), SQL Server 2022
  CU27-GDR in Docker inside WSL2 Ubuntu 24.04 and the engine as a subprocess in
  the same WSL2 instance, one run (`TestLiveMSSQLBench`). The capture job keeps
  its defaults (5 s polling interval) and was running while the backlog was
  written, so the drain is the driver's reads, what the capture job still had
  to scan, and the merge; latency counts from the source commit, so the
  backlog's includes the time the rows waited, and the paced figure is
  dominated by the capture job's own polling interval, not the engine.
- **snowflake and databricks have no number** because they have
  not been run. Snowflake's and Databricks's would
  anyway be dominated by the warehouse and the poll interval, not the engine.

## Not built

- **Merge parallelism.** The merge into Iceberg is single-threaded per block.
  It is what limits Kafka's 1M-record burst to the 45k/s in the table below,
  while the same machine decodes faster.
- **Orphan-file removal.** See [Maintenance](#maintenance); compaction and
  snapshot expiry are built, files no snapshot references are not.
- **Streaming of in-progress transactions.** A transaction is delivered when it
  commits, as a whole.
- **A cdc block feeding a join or an aggregate.** Refused by name
  (`CDC_STREAM_JOIN`), as are filters, limits, generators, guards, quality
  gates and window functions on the block (`CDC_UNSUPPORTED_BLOCK`).
- **More than one target per cdc block**, and a document that mixes cdc and
  batch blocks.
- **Live verification** of the Snowflake and Databricks drivers, and of DB2
  and Teradata through the `changetable` driver and the `odbcsql` build.
- **A native log reader for DB2 and Teradata.** Neither exposes its log through
  SQL; the `changetable` driver reads what their replication capture or a
  trigger writes.


