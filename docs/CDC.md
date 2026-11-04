# Change data capture

`snook-etl serve` reads a database's change log, or a Kafka topic that carries
one, and keeps an Iceberg table equal to the source: a snapshot of what is
there, then every change after it, with no gap and no duplicate, and a restart
at any instant (including `kill -9`) resumes from the table itself.

Five drivers ship: `postgres`, `mysql`, `sqlserver`, `mongodb` and `kafka`.
This page says what each guarantees, how to set each up, and, in the
verification matrix, which claims have been run against a real server and
which have not. **The SQL Server driver has never been run against a live
server** (its live suite exists and has never executed; see
[Verification](#verification-matrix)).

Contents: [What CDC is here](#what-cdc-is-here) ·
[Declaring it](#declaring-it) · [Exactly-once](#exactly-once) ·
[Ordering](#ordering-per-driver) · [Drivers](#drivers) ·
[Operations](#operations) · [Error catalogue](#error-catalogue) ·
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
| `_cdc_seq` | the change's log position as one number. It never decreases along the changes of one key, which is all a sequence column needs. Postgres (LSN), MySQL (transactions executed, or binlog file and position), MongoDB (cluster time and increment) and SQL Server (the commit LSN packed into 63 bits) are one total order of the table; **Kafka's is the record's offset inside its partition**, ordered only within a partition, which is where one key lives. |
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
                  "table": "public.orders", "publication": "snook_pub", "slot": "snook_orders" },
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
must be `operation`). Anything else is `CDC_TARGET`.

Fields every cdc source takes:

| field | meaning |
|---|---|
| `snapshot` | `initial` (default): read the existing rows when the target holds no committed offset. `never`: start at `startAt`, or at the log's current end. `when-needed`: initial, and read them again when the log no longer holds the offset the target committed. |
| `startAt` | where a `snapshot: never` stream begins; exactly one of `lsn`, `timestamp` (RFC 3339), and per driver `gtid`/`binlog` (mysql) or `position` (kafka). With any snapshot mode other than `never` it is refused, except Kafka's `position`, since a topic is its own history. |
| `onNewColumn` | `add` (default): a column added to the source mid-stream reaches the target as a nullable column. `ignore`: the projection stays as declared. |

One source block per driver:

```json
{ "kind": "cdc", "connection": "pg",  "driver": "postgres",
  "table": "public.orders", "publication": "snook_pub", "slot": "snook_orders" }

{ "kind": "cdc", "connection": "my",  "driver": "mysql",
  "table": "shop.orders", "serverId": 4711 }

{ "kind": "cdc", "connection": "ms",  "driver": "sqlserver",
  "table": "dbo.orders", "captureInstance": "dbo_orders", "pollInterval": "500ms" }

{ "kind": "cdc", "connection": "mg",  "driver": "mongodb",
  "table": "shop.orders", "fullDocument": "whenAvailable" }

{ "kind": "cdc", "connection": "rp",  "driver": "kafka",
  "topic": "shop.public.orders", "format": "debezium", "onBadRecord": "fail",
  "consumerGroup": "snook-orders", "snapshot": "never", "startAt": { "position": "earliest" } }
```

Driver fields and who may carry them:

| field | driver | default |
|---|---|---|
| `publication`, `slot` | postgres (both required) | none |
| `serverId` | mysql | derived from block and table, stable across restarts |
| `captureInstance`, `pollInterval` | sqlserver | the table's only (else newest) instance; `1s`, at least `50ms` |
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
per driver, so the core, the runner and the five drivers share no type beyond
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
   `snook.cdc.<block>.offset`.
2. **Watermark properties shared with snook-load.** Every snapshot summary
   also carries `snook-load.watermark-column = cdc:<driver>` and
   `snook-load.watermark-value = <the offset's text>`, the properties the rest
   of the estate already reads as a source watermark (snook-load's
   `LatestWatermark`: newest snapshot first, value opaque). snook-run and
   snook-load see a CDC position the way they see a SQL watermark.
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
carries `snook.cdc.<block>.snapshot = in-progress` and no offset; the offset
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
- **Large transactions are held whole.** A batch never splits a source
  transaction, so one larger than `--batch-rows` is one oversized batch held
  in memory until it is merged. No driver streams the changes of a
  transaction that has not yet committed.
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
| sqlserver | transactions in commit-LSN order, rows within a transaction in `__$seqval` order; a batch never holds part of a transaction. Latency is bounded below by the capture job's own latency (5 s by default) plus `pollInterval`. |
| mongodb | oplog order by cluster time; the events of one multi-document transaction share a cluster time and arrive together. The offset is a resume token. |
| kafka | per partition, offset order; across partitions, none. The target equals the source per key only when each key's changes are in one partition, which holds when the producer keys records by primary key (Debezium does). A producer that spreads one key over partitions can have a later change overtaken by an earlier one, and the connector cannot detect it. Reads are read-committed. |

What a reader of the target can observe is the source's state as of a
transaction boundary (Kafka: a record boundary), never the middle of one.

## Drivers

Each section: prerequisites, the setup commands, what is refused and the code it
is refused with, type mapping, the snapshot, known limits. Every refusal names
the statement that fixes it where there is one.

### Postgres

**Prerequisites.** Postgres (tested on 16) with `wal_level=logical`, a free
replication slot and walsender, a login with `REPLICATION` and `SELECT` on the
table, and a primary key (or a replica identity that gives the target's merge
keys).

```sql
-- postgresql.conf (restart): wal_level = logical, max_replication_slots >= 1, max_wal_senders >= 1
CREATE ROLE snook LOGIN REPLICATION PASSWORD '...';
GRANT SELECT ON public.orders TO snook;
CREATE PUBLICATION snook_pub FOR TABLE public.orders;   -- created for you if the login may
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
its slot dropped (`SELECT pg_drop_replication_slot('snook_orders')`); in-progress
transactions are not streamed; DDL is not replicated by pgoutput, so a
changed column shows up as a changed relation message (an added column flows,
a type change is refused).

### MySQL

**Prerequisites.** MySQL 8.4 (the version this was tested on), InnoDB, row
logging with full images, GTIDs recommended.

```sql
-- my.cnf: log_bin, server_id (non-zero), binlog_format=ROW, binlog_row_image=FULL,
--         gtid_mode=ON, enforce_gtid_consistency=ON, binlog_row_metadata=FULL (recommended)
CREATE USER 'snook'@'%' IDENTIFIED BY '...';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'snook'@'%';
GRANT SELECT, LOCK TABLES ON shop.* TO 'snook'@'%';
```

The connector registers as a replica with `serverId` (default: derived from the
block and table, so a restart replaces its own registration). The server's own
id is never reused.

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
`string`, `double` or `decimal(18,0)`); `DECIMAL(p<=18,s)` → `decimal`, wider →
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

### SQL Server

**Never run against a live server.** The driver has unit tests (LSN handling,
transaction grouping, the catalog checks and their messages, type mapping and
value conversion) and a five-test live suite
(`internal/runner/cdc_mssql_live_test.go`) that has never executed: the only
SQL Server image is `linux/amd64` and the Macs this was built on are arm64.
Treat the driver as unverified until that suite has passed once.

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
snook-etl validate  --file orders.cdc.json          # shape, drivers, untyped columns
snook-etl serve     orders.cdc.json --connections-file connections.json --catalogs-file catalogs.json \
                    [--progress-addr 127.0.0.1:8780] [--batch-rows 10000] [--batch-interval 1s] \
                    [--queue 4] [--exit-when-caught-up]      # alias: stream
snook-etl replay    orders.cdc.json --from 0/16B3748 ...     # an offset, or an RFC 3339 time
snook-etl cdc status orders.cdc.json --catalogs-file catalogs.json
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
position must still be in the source (`CDC_POSITION_UNAVAILABLE` otherwise)
and the target must be a `cdc` (replace) one (`CDC_REPLAY_HISTORIZED`). See the
replay-window caveat above.

**cdc status** reads only the target table, so it works with the stream
stopped. It prints, per block, `driver`, `table`, the committed `offset`,
`lagUnit` (what a distance between two such offsets counts, see below),
`snapshot` (`in-progress` or `complete`), `lastCommit`, `rows` and a `note`.
It cannot say lag, which needs the source; `/metrics` does.

### Metrics

`GET /metrics` on `--progress-addr` is JSON: `pipeline`, `uptime`, and per block:

| field | meaning |
|---|---|
| `block`, `driver`, `table` | the block, its cdc driver, its target table |
| `state` | `starting`, `snapshot`, `streaming`, `failed`, `stopped` |
| `error` | the typed error that stopped it, `CODE: message` |
| `offset`, `head` | the committed offset and the source's current end, `<driver>:<position>` |
| `lag`, `lagUnit` | the log between them, and what it counts: `bytes` (postgres WAL; mysql without GTIDs), `transactions` (mysql with GTIDs), `records` (kafka, summed over partitions, to the last stable offset), `seconds` (mongodb, of oplog), `lsn` (sqlserver: the difference of two LSNs, an order and not a size). `0` is caught up. |
| `caughtUp` | nothing queued and no lag |
| `eventLagMs` | now minus the source commit time of the newest applied change (0 when caught up) |
| `batches`, `rows`, `changes`, `transactions` | applied so far; `rows` after per-key collapse, `changes` before it (Kafka: a "transaction" is a record) |
| `batchesPerSec`, `rowsPerSec` | over the last 10 s |
| `latencyP50Ms`, `latencyP99Ms` | source commit to table commit of a batch's oldest transaction |
| `lastCommit`, `reconnects`, `queueDepth`, `snapshotRows` | |

`GET /healthz` returns the same body, status 503 once any block is `failed` or
`stopped`. `GET /progress` and `/progress.json` are the engine's common progress
stream.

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
  (`SELECT pg_drop_replication_slot('snook_orders')`): an unconsumed slot makes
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

## Error catalogue

Every `CDC_*` code is a constant in `internal/cdc/errors.go`, with its meaning; a test fails the build if any other string literal in the engine spells one. 65 codes. A typed error stops the stream and is not retried: it is a fact about the source or the target that waiting will not change. (The last four are raised by `internal/contract`, which `internal/cdc` imports and so cannot be imported by; a contract test checks they are in the catalogue.)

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

## Verification matrix

**live** means the scenario ran against a real server of that kind in this
session's final pass (container names and commands in the table below); **unit**
means only tests without a server cover it (decoders, collapse, the sink, the
catalog checks); **not run** means no test of it has executed. SQL Server's
column is "not run" throughout for the live scenarios because its live suite has
never executed: no amd64 SQL Server image runs on the arm64 Macs used. Its
"unit" cells are the only evidence it has.

| scenario | postgres | mysql | sqlserver | mongodb | kafka |
|---|---|---|---|---|---|
| snapshot, then stream; target equals source; no gap, no duplicate | live | live | not run (live test written) | live | live (no snapshot phase: from earliest) |
| a transaction lands whole in one batch; a reader never sees part | live | live | not run (live test written) | live | n/a (no transaction boundaries) |
| column added mid-stream flows; type change refused | live | live | unit (catalog: stale instance, type change); live test written | n/a (no schema); a wrong-typed field is live | live (new column) |
| historized (scd2) target keeps closed and open versions | live | live | not run | not run | not run (sink: unit) |
| key-changing update, deletes, per-key collapse | unit (collapse); updates and deletes live, key change not | live | unit (decoder: key-change pair) | unit (decoder: before-image and changed key); updates and deletes live | live (Debezium workload with deletes and re-inserts) |
| table without a primary key merges on the declared key | not run | live | unit (`CDC_NO_KEY`) | n/a | n/a |
| startup refusal with the fix named (replica identity, row image, images, catalog) | live (2 tests) | live (row image) | unit (catalog checks, the exact `EXEC`s) | live (images, `fullDocument`) | unit (options, columns) |
| resume from the table's own offset, replay | live | live (status, `startAt` GTID) | not run | live (restart, status) | live (6 crash-and-resume rounds, no gap or duplicate per partition) |
| `kill -9` mid-stream, restart, exactly once | live | live | not run (live test written) | live | live |
| position gone: refused or re-snapshotted | not run (slot lost) | live (purged binlog) | not run (live test written) | not run (needs a 990 MB oplog roll, `SNOOK_CDC_MONGO_ROLL=1`) | live (retention trim) |
| snapshot and stream agree on every type | not run | live | unit (type mapping, value conversion) | unit (every BSON type); a wrong-typed field is live | unit (logical-type conversions) |
| aborted Kafka transaction never reaches the target; open one holds back what follows | n/a | n/a | n/a | n/a | live (2 tests) |
| bad record: stop, or skip and count | n/a | n/a | n/a | n/a | live |
| collection dropped: typed stop after what preceded it is committed | n/a | n/a | n/a | live | n/a |
| contract fields reach the driver (`fullDocument`, `serverId`, ...) | live (publication and slot are what every test streams through) | unit | unit | live (`required` without images is refused) | live (topic, format, `onBadRecord`, `onNewColumn` drive the live tests) |
| untyped column refused before anything connects | n/a | n/a | n/a | unit | unit |
| backpressure bound | by construction; no dedicated test | same | same | same | same |
| truncate | unit (collapse, sink) | unit | not run | unit | n/a |
| throughput and latency | live (bench) | live (bench) | not run | live (bench) | live (bench) |

### What the last full pass ran

All of the following were run after the Options refactor, each against its own
container, with `go test ./...` and `sh ci/check.sh` green with the environment
unset:

| suite | command | result |
|---|---|---|
| postgres | `SNOOK_CDC_PG_URL=postgresql://postgres:pw@127.0.0.1:55433/cdc go test ./internal/runner -run Live` | 8 passed |
| mysql | `SNOOK_CDC_MYSQL_URL=mysql://root:pw@127.0.0.1:3307/cdc go test ./internal/runner -run LiveMySQL` | 11 passed |
| mongodb | `SNOOK_CDC_MONGO_URL='mongodb://127.0.0.1:37017/?directConnection=true' go test ./internal/cdc/mongo -run Live` | 8 passed, 1 skipped (oplog roll) |
| kafka (Redpanda) | `SNOOK_CDC_KAFKA_BROKERS=127.0.0.1:19092 SNOOK_CDC_KAFKA_RPK=<container> go test ./internal/cdc/kafka -run Live` | 9 passed |
| sqlserver | `SNOOK_CDC_MSSQL_URL=... go test ./internal/runner -run LiveMSSQL` | **not run** |

The containers are started as the live-test headers say (Postgres 16 with
`wal_level=logical`; MySQL 8.4 with `--binlog-format=ROW --binlog-row-image=FULL
--gtid-mode=ON --enforce-gtid-consistency=ON --binlog-row-metadata=FULL`;
MongoDB 7 `--replSet rs0` then `rs.initiate`; Redpanda in `dev-container` mode).

## Throughput

One Mac (arm64), the source database in a Colima Docker VM, the engine as a
real subprocess on the host (so RSS is the engine's), Iceberg on local disk.
1M changes (40% inserts, 40% updates, 20% deletes) in transactions of 1000
unless noted, into a `cdc` target pinned to `strategy: merge-on-read`, with the
target compared to the source at the end of every run (all of them equal).
Latency is source commit to table commit of a batch's oldest transaction.

| driver | workload | reported by the build runs | re-measured on this tree | p50 / p99 | peak RSS |
|---|---|---|---|---|---|
| postgres | burst, 1M changes | 164k changes/s | 180k/s (260k/s written) | 636 ms / 1.3 s | 153 MB |
| postgres | paced 5k/s for 20 s | | 4.9k/s | 993 ms / 997 ms | 117 MB |
| mysql | burst, 1M changes | 181k changes/s | 182k/s (240k/s written) | 12 ms / 1.0 s | 154 MB |
| mysql | paced 5k/s for 20 s | | 4.6k/s | 988 ms / 998 ms | 126 MB |
| kafka | 200k records, Debezium with schema wrapper | 104k records/s | 80k/s | 330-370 ms / 700-730 ms | 228-240 MB |
| kafka | 1M-record burst, no wrapper | 45k records/s, limited by the merge | 35-38k/s | 6.2-6.8 s / 23.6-25 s | 329 MB |
| mongodb | 1M changes in transactions of 1000 | 3.3k changes/s, capped by MongoDB's own transactional write rate | 3.7k/s (4m32s for 1M) | 1.34 s / 1.37 s | 125 MB |

Caveats, all of which matter:

- **Merge-on-read was pinned.** The default (`strategy: auto`) is
  copy-on-write, which the build runs also measured; those numbers are not
  recorded in this repository. Merge-on-read is the fast write and obliges
  compaction, which is not built.
- **Source and engine share one machine**, and the source runs in a VM. A
  separate source host moves the ceiling.
- **The "re-measured" column was taken on a busy machine** (load average about
  11 while the Kafka runs were made) and after the Kafka reader was rewritten to
  read-committed; Kafka is where it is lower than the reported figure, and the
  cause was not isolated (machine load and the new fetch path are both
  candidates). Use the reported figures as the claim and the re-measured ones as
  a check that the order of magnitude holds.
- **Paced latency is the batch interval**, not the pipeline: with a 1 s
  `--batch-interval` a batch waits up to a second for more transactions.
- **Burst latency is queueing**: 1M changes arrive faster than they merge, and
  the p99 is how long the last of them waited.
- **Mongo's figure is Mongo's**: the source writes about 3.3k transactional
  changes/s on this machine, and the engine keeps up with it.
- The **SQL Server driver has no number** because it has never run.

## Not built

- **Merge parallelism.** The merge into Iceberg is single-threaded per block.
  It is what limits Kafka's 1M-record burst to the 45k/s in the table below,
  while the same machine decodes faster.
- **Compaction and snapshot expiry.** Nothing compacts the target or expires
  its snapshots. A long-running stream grows the table's snapshot and manifest
  lists, and merge-on-read (the encoding the throughput runs pinned) leaves
  delete files that need compaction to stay fast to read. The default,
  `strategy: auto`, is copy-on-write.
- **Streaming of in-progress transactions.** A transaction is delivered when it
  commits, and held whole.
- **A cdc block feeding a join or an aggregate.** Refused by name
  (`CDC_STREAM_JOIN`), as are filters, limits, generators, guards, quality
  gates and window functions on the block (`CDC_UNSUPPORTED_BLOCK`).
- **More than one target per cdc block**, and a document that mixes cdc and
  batch blocks.
- **Drivers.** Oracle, DB2, Teradata, Snowflake and Databricks are next.
- **A live-verified SQL Server driver.** See above.

