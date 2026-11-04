# The supported execution contract

What this engine supports, and what happens outside it.

This file is generated from internal/envelope. Do not edit it by hand — edit
the package and run `go run ./cmd/supported`. The release gate fails if
the two disagree, which is the point: the statement and the behaviour are the
same object.

## How to read the "held by" column

- **refused** — a pipeline outside this boundary is rejected before any data is
  read. The boundary is a bound.
- **detected** — a pipeline outside this boundary runs, and the run reports
  afterwards that it was outside. This is a measurement, not a bound. Every
  such row names what is missing to make it one.

The distinction is deliberate and is not a formality. An engine that reports
excessive memory after the fact has told you something true about a run that
already happened; it has not kept a promise about the next one.

## Operations

### scalar functions

- **Supported:** 312 functions, resolved through the same registry the planner uses
- **Outside:** a function this engine does not implement is refused at plan time, naming what was available instead
- **Held by:** refused

### window functions

- **Supported:** 16: the ranking family, the navigational three, ntile, and sum, avg, count, min, max over a window
- **Outside:** a window function outside that set is refused at plan time
- **Held by:** refused

### aggregates

- **Supported:** 41 aggregates (with their Spark aliases), the scalar-compatible slice of Spark's list plus the collectors, DISTINCT, max_by/min_by, listagg, try_sum/try_avg and corr/covar
- **Outside:** the regression family beyond corr and covariance, the histogram family and WITHIN GROUP ordering are refused rather than approximated
- **Held by:** refused

### generators

- **Supported:** explode, explode_outer, posexplode, posexplode_outer, inline and inline_outer over one projected array or map column of a block (contract 1.7), with Spark's default column names, aliases of Spark's arity, null and empty inputs producing no row (or one row of nulls for the _outer forms), and the expansion streamed a batch at a time. Filters on a generated column and the block limit apply after the expansion
- **Outside:** a generator over anything but an array or map (an array of structs for inline) is DATATYPE_MISMATCH, an alias list of the wrong length is UDTF_ALIAS_NUMBER_MISMATCH, a second generator in a block is MULTIPLE_GENERATORS, a generated name that is already a column is DUPLICATE_COLUMN, and a window function in the same block is GENERATOR_WITH_WINDOW (Spark computes it over the expanded rows; this engine does not yet)
- **Held by:** refused

### change data capture (cdc source, contract 1.9)

- **Supported:** five drivers, postgres, mysql, sqlserver, mongodb and kafka (docs/CDC.md), each reading its source as a log of changes; SQL Server's driver is covered by unit tests only and has not been run against a live server. A Postgres table is read by logical replication (pgoutput): an initial snapshot taken inside the replication slot's exported snapshot and then the stream from the slot's consistent point, so there is no gap and no duplicate; the block's columns and transforms run over every change exactly as over a batch read; the changes of a window are collapsed to the final state of each key and merged into an Iceberg table (load mode cdc: the current row of each key, deletes hard or soft; or scd2: every version, deletes closing the open one) in one commit that also carries the offset, so a crash resumes exactly once from the table's own offset; an added source column reaches the target as a nullable column. A MongoDB collection (driver mongodb, replica set or sharded cluster) is read through a change stream, the block's declared columns being the projection (dotted names reach nested fields; a field of the wrong BSON type is CDC_TYPE_MISMATCH naming the _id), after a snapshot read at one cluster time that the stream resumes from; its offset is the resume token. A SQL Server table (driver sqlserver) is read through SQL Server's built-in CDC: the change tables the capture job fills from the log are polled (pollInterval, default 1s, so latency is bounded below by the capture job's own latency, 5s by default, plus the poll), after a snapshot read under SNAPSHOT isolation whose starting position is the capture job's high-water LSN; its offset is the 10-byte commit LSN, a batch ends on a transaction boundary, and the database, the table's capture instance and SQL Server Agent are checked at startup with the exact EXEC to run (a column added or dropped after the capture instance was made is CDC_CAPTURE_STALE, a type change CDC_TYPE_CHANGED; a second capture instance is the migration path and the stream switches to it). A Kafka topic (driver kafka; kafka:// or kafkas:// brokers in the connection URL) is read with manual partition assignment, no consumer group, as Debezium JSON envelopes (with or without the schema wrapper; c, u, d and r ops, tombstones skipped, the logical date, timestamp and decimal types read exactly) or as plain JSON objects (format json); its offset is a vector of per-partition next offsets, reads are read-committed (records of an aborted transaction are never read, and an open transaction holds back what follows it on its partition), ordering is per partition (per key for a producer that keys by primary key) and a batch boundary is a record boundary; a record that cannot be decoded stops the stream naming its partition and offset unless onBadRecord is skip. A MySQL table (driver mysql, tested on 8.4, binlog_format=ROW and binlog_row_image=FULL, database.table) is read as a replica reads the binary log: a snapshot taken in a consistent-snapshot transaction at the GTID set read under a brief LOCK TABLES READ on that one table, then the stream from that set; its offset is the executed GTID set (a file and position only on a server without GTIDs, a weaker guarantee), a batch ends on a transaction boundary, column names come from binlog_row_metadata=FULL or information_schema plus the table's DDL, an added column flows through, a type change is CDC_TYPE_CHANGED, a row image that omits columns is CDC_ROW_IMAGE with the SET GLOBAL that fixes it, and a position whose binary logs were purged is CDC_POSITION_UNAVAILABLE. It runs under `snook-etl serve` (resident, /healthz, /metrics, graceful stop) and `replay`, and `run` refuses it by name (CDC_REQUIRES_SERVE)
- **Outside:** a cdc block feeding a join or an aggregate (CDC_STREAM_JOIN), beside a batch block (CDC_MIXED_DOCUMENT), with filters, a limit, a generator, a guard, a quality gate or a window function (CDC_UNSUPPORTED_BLOCK); an untyped column on a mongodb or kafka block (CDC_COLUMN_TYPE_REQUIRED); a table whose replica identity cannot give the target's merge keys on an update or delete, or whose update leaves out an unchanged out-of-line value (CDC_REPLICA_IDENTITY, CDC_TOAST_UNCHANGED, with the ALTER TABLE that fixes it); a column that changes type or a key column that is dropped (CDC_TYPE_CHANGED, CDC_KEY_DROPPED); a truncate into a historized target (CDC_TRUNCATE_UNSUPPORTED); a replay into a historized target, or from a position the slot has already confirmed past (CDC_REPLAY_HISTORIZED, CDC_POSITION_UNAVAILABLE). Scd2 versions are as fine as the batch window: two changes of one key inside one batch are one version
- **Held by:** refused

### filter expressions

- **Supported:** a strict subset of Spark SQL (ANSI mode): comparisons, arithmetic, AND/OR/NOT, IN, BETWEEN, [NOT] LIKE with ESCAPE (a literal or a per-row pattern), [NOT] RLIKE/REGEXP, IS [NOT] DISTINCT FROM and <=> (grouped as Spark groups them: `i = a IS DISTINCT FROM b` is `(i = a) IS DISTINCT FROM b`), null tests, CASE, CAST to Spark's type names (VARCHAR(n) and CHAR(n) read as STRING, as in Spark), string literals decoded as Spark's lexer decodes them (`'x\y%'` is `'xy%'`), and registered scalar functions. A document that runs here runs on Spark. RLIKE runs Java regular expressions (pure-Go backtracking engine, with a translation that pins Java's meaning for `.`, `$`, `\d \w \s`, (?i), nested classes such as [[:alpha:]], \p{Alpha}, lookahead and lookbehind, atomic groups, possessive quantifiers and backreferences); a pattern outside that set is a typed error, never a different answer
- **Outside:** anything Spark rejects is rejected with a typed error rather than answered: a bare NULL or non-boolean filter, an IN list mixing literal types, a CAST to bare VARCHAR or another name Spark does not accept, a boolean compared with a number (DATATYPE_MISMATCH), a LIKE escape before an ordinary character (INVALID_FORMAT), division by zero (DIVIDE_BY_ZERO) and integer overflow (ARITHMETIC_OVERFLOW) at run time. A filter subquery (IN (SELECT ...), EXISTS, ANY) is refused at compile time: in this contract it is expressed as a semi join (keep rows with a match) or an anti join (keep rows without one) on the block. Aggregates and window functions are refused at compile time. Java regular expressions the engine does not spell are refused as UNSUPPORTED_FILTER: the inline flags (?m) (?d) (?u) (?U) (?x), the class intersection && and a negated class nested in a class, \h \v \R \X \G \cX, octal escapes, \p{Is...}/\p{In...}/\p{java...} names, a numbered backreference in a pattern that has named groups, a backreference under (?i) or inside a lookbehind, and a quantifier on an anchor or lookaround. RLIKE still differs from Spark in three ways: \b and \B treat non-ASCII letters as word characters (JDK 17; JDK 19 and later treat only ASCII so), \p{L}-style categories follow Go's Unicode tables rather than the JDK's, and a pattern that backtracks without bound stops after 3 seconds with a typed REGEX_TIMEOUT
- **Held by:** refused

## Numeric precision

### exact decimals

- **Supported:** decimal(p,s) to 18 significant digits, held as an unscaled int64 and a scale
- **Outside:** a wider decimal is refused rather than rounded, at the point the type is resolved
- **Held by:** refused

### approximate numbers

- **Supported:** float32 and float64 execute, and are never used to carry an exact decimal
- **Outside:** a target declaring the exact-numbers guarantee refuses an approximate column before a row is read
- **Held by:** refused

## Providers

### multiple-snapshots-per-commit

- **Supported:** the providers whose capability table entry says this is available
- **Outside:** refused for [unity], which cannot hold such a table; the refusal names the provider and why
- **Held by:** refused

### accepts-name-mapping

- **Supported:** the providers whose capability table entry says this is available
- **Outside:** refused for [unity], which cannot hold such a table; the refusal names the provider and why
- **Held by:** refused

## Workload shapes

### skew (a hot key)

- **Supported:** a build side whose largest partition and its hash table fit the memory budget
- **Outside:** refused after one partition is loaded and before it is probed, so the run stops rather than holding it. Partitioning has already divided the build side as far as it can — rows that share a key hash together — so a partition that does not fit will not fit however many more there are
- **Held by:** refused

### fan-out, held (the resident join)

- **Supported:** a result that fits the memory budget
- **Outside:** refused, and the result is never returned, written, or built on by the next operator. Unlike skew this cannot be seen coming: the size of a result is not known until the rows have matched, and partitioning divides the hash table rather than the output, so the memory is held before the refusal
- **Held by:** refused

### fan-out, streamed (the sharded join a pipeline takes)

- **Supported:** any result size. Batches pass through to whoever is consuming them and are never all resident, so the budget does not apply to the answer's size
- **Outside:** there is no outside for the result. What is bounded is the working set — the shards held at once and the write buffers behind them — and exceeding that is refused before the result is merged and handed out
- **Held by:** refused

### a slow sink behind a change stream

- **Supported:** any sink speed: a bounded queue of batches sits between the source's log and the table, the reader blocks when it is full, and a blocked reader stops reading the socket, so the pressure lands on the database's walsender and the unread log stays in Postgres
- **Outside:** there is no outside for memory. The cost moves to the source: a slot that is not consumed holds WAL on the server, which grows until the stream catches up or Postgres drops the slot at max_slot_wal_keep_size
- **Held by:** refused

### an oversized row

- **Supported:** a row whose cells each fit the memory budget
- **Outside:** refused when a join holds it. Nothing divides one value, so no execution strategy makes it fit
- **Held by:** refused

### a slow consumer

- **Supported:** any destination speed: the queue between a producer and each writer holds two batches, and the producer blocks when it is full, so at most writers x 3 batches are resident between them
- **Outside:** there is no outside. A slow destination slows the source down instead of accumulating behind it — a bound by construction rather than one that has to be measured
- **Held by:** refused

### the size of a queued batch

- **Supported:** a bounded number of batches between a producer and each writer
- **Outside:** the count is bounded and the bytes are not: how much writers x 3 batches comes to depends on the batch size and the row width, and that product is not checked against the budget
- **Held by:** detected
- **To make it a bound:** sizing the queue in bytes against the budget rather than in batches

### when an oversized row is caught

- **Supported:** a row whose cells each fit the budget
- **Outside:** refused at the point a join holds the value, which is later than it could be: the value was read, carried and partitioned first
- **Held by:** detected
- **To make it a bound:** a declared maximum cell size, refused at read time

## What is not yet bounded

2 of 18 boundaries are measured rather than enforced. They are listed here together so the shortfall is one paragraph rather than something a reader has to assemble from the tables above.

- **the size of a queued batch** (workload shapes) — sizing the queue in bytes against the budget rather than in batches
- **when an oversized row is caught** (workload shapes) — a declared maximum cell size, refused at read time
