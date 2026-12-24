// Package envelope states what this engine supports, in the form the engine
// can be checked against.
//
// The claim a platform makes about itself is usually prose, and prose drifts
// away from code silently. Everything here is derived from the executing code
// or checked against it, so the statement and the behaviour cannot disagree
// for long: the operations come from the function and aggregate registries the
// planner actually resolves against, the decimal bound is the constant the
// arithmetic actually overflows at, the providers come from the capability
// table the loader actually consults, and docs/SUPPORTED.md is rendered from
// this package rather than written beside it.
//
// The second thing this records is how each boundary is held, which is not the
// same question as where it is. A boundary that is refused before a row is
// read is a bound. A boundary that is noticed afterwards and written into a
// report is a measurement — useful, and not the same promise. Saying which is
// which is the difference between a support envelope and a wish; the entries
// below say so per dimension, and the ones that are only measured name what
// would have to be built to make them bounds.
package envelope

import (
	"fmt"
	"sort"

	"github.com/xogtatech/artio-etl/internal/aggregate"
	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/transforms"
	"github.com/xogtatech/artio-ingest/artio-catalog"
)

// Enforcement is how a boundary is held.
type Enforcement int

const (
	// Refused: a pipeline outside this boundary is rejected before any data is
	// read. The boundary is a bound.
	Refused Enforcement = iota

	// Detected: a pipeline outside this boundary runs, and the run reports
	// afterwards that it was outside. This is a measurement, not a bound. Each
	// entry carrying it names what is missing to make it one.
	Detected
)

func (e Enforcement) String() string {
	if e == Refused {
		return "refused"
	}

	return "detected"
}

// A Boundary is one edge of the envelope: what is inside it, what happens
// outside it, and how that is held.
type Boundary struct {
	// Dimension groups boundaries into the four things a buyer asks about.
	Dimension string
	// Name identifies this boundary within its dimension.
	Name string
	// Inside is what is supported.
	Inside string
	// Outside is what happens to a pipeline that exceeds it.
	Outside string
	// How the boundary is held.
	How Enforcement
	// Missing names what would have to exist for a Detected boundary to
	// become a Refused one. Empty for boundaries that are already bounds.
	Missing string
}

// Dimensions, in the order SUPPORTED.md presents them.
const (
	DimOperations = "operations"
	DimNumbers    = "numeric precision"
	DimProviders  = "providers"
	DimWorkload   = "workload shapes"
)

// Boundaries is the whole envelope, derived where it can be derived and
// declared where it cannot.
func Boundaries() []Boundary {
	out := []Boundary{
		{
			Dimension: DimOperations,
			Name:      "scalar functions",
			Inside: fmt.Sprintf("%d functions, resolved through the same registry the planner uses",
				len(transforms.Names())),
			Outside: "a function this engine does not implement is refused at plan time, naming " +
				"what was available instead",
			How: Refused,
		},
		{
			Dimension: DimOperations,
			Name:      "window functions",
			Inside: fmt.Sprintf("%d: the ranking family, the navigational three, ntile, and sum, avg, count, min, max over a window. "+
				"The answers do not depend on the order the block's rows leave in; that order is the block's `preserveOrder` "+
				"(contract 1.11): off, the default, the rows may leave grouped by window partition, which holds less memory; "+
				"on, they leave in the order they were read",
				len(transforms.WindowNames())),
			Outside: "a window function outside that set is refused at plan time",
			How:     Refused,
		},
		{
			Dimension: DimOperations,
			Name:      "aggregates",
			Inside: fmt.Sprintf("%d aggregates (with their Spark aliases), the scalar-compatible "+
				"slice of Spark's list plus the collectors, DISTINCT, max_by/min_by, listagg, "+
				"try_sum/try_avg and corr/covar", len(aggregate.Supported)),
			Outside: "the regression family beyond corr and covariance, the histogram family and " +
				"WITHIN GROUP ordering are refused rather than approximated",
			How: Refused,
		},
		{
			Dimension: DimOperations,
			Name:      "generators",
			Inside: "explode, explode_outer, posexplode, posexplode_outer, inline and inline_outer " +
				"over one projected array or map column of a block (contract 1.7), with Spark's default " +
				"column names, aliases of Spark's arity, null and empty inputs producing no row (or one " +
				"row of nulls for the _outer forms), and the expansion streamed a batch at a time. " +
				"Filters on a generated column and the block limit apply after the expansion",
			Outside: "a generator over anything but an array or map (an array of structs for inline) is " +
				"DATATYPE_MISMATCH, an alias list of the wrong length is UDTF_ALIAS_NUMBER_MISMATCH, a " +
				"second generator in a block is MULTIPLE_GENERATORS, a generated name that is already " +
				"a column is DUPLICATE_COLUMN, and a window function in the same block is " +
				"GENERATOR_WITH_WINDOW (Spark computes it over the expanded rows; this engine does not yet)",
			How: Refused,
		},
		{
			Dimension: DimOperations,
			Name:      "authorised reads (a column's reveal, contract 1.12)",
			Inside: "a vault-token column revealed by Artio Custody and an encrypt column opened under its subject's key by " +
				"Artio Keyring, where the block reads it, so every filter, transform, join and target sees the clear value. " +
				"The vault decides: the run presents its workload identity token (ARTIO_REVEAL_TOKEN_FILE, read for every " +
				"request) with the declared purpose, class and column, and the vault checks them against its grant and audits " +
				"the request. Values are sent deduplicated in batches (ARTIO_REVEAL_BATCH, default 4096, " +
				"ARTIO_REVEAL_CONCURRENCY in flight, default 8); nulls and empty strings are not sent. A downstream " +
				"predicate on a revealed column is applied after the reveal, never pushed to the source",
			Outside: "a refusal (401, 403, 410, 422) fails the run as REVEAL_REFUSED; an unreachable vault, a timeout after " +
				"bounded retries or a short answer as REVEAL_FAILED; nothing is written and a token is never passed through " +
				"as clear. Refused before reading: pseudonymize and mask (irreversible by design), fpe (not served yet), a " +
				"revealed column not declared string, a block filter naming a revealed column, a cdc block, a vault with no " +
				"address in the environment, no workload token, and a vault address that is not https:// (http:// is accepted " +
				"only to a loopback address with ARTIO_ALLOW_LOOPBACK_HTTP=1)",
			How: Refused,
		},
		{
			Dimension: DimOperations,
			Name:      "egress of revealed values",
			Inside: "a revealed column, and every column computed from one (through a transform argument, a generator, a " +
				"join, a USING key, an alias, a grouping key or an aggregate), reaches a target only where the environment " +
				"states the destination is on premises: a delivery whose connections-file entry says egress permitted, a " +
				"file delivery on a file connection whose base is an absolute path on the run host, or a lake table whose " +
				"catalogs-file entry says egress permitted. The same rule as Artio Run's reverse contracts, on the same " +
				"connections file. validate prints each such destination's policy and why",
			Outside: "anything else is protected and refused (EGRESS_REFUSED) at validate and at run, before a reference is " +
				"resolved, a vault is asked or a source is opened, naming the destination, why it is protected and every " +
				"revealed column it would receive: a database, Kafka or SFTP connection, an object store or any url scheme, " +
				"a network share (a path that starts with two slashes or backslashes, UNC included, on any OS), " +
				"a relative directory, an entry missing from its file, a catalog table, a table landed under --warehouse, " +
				"and a quality gate's dead letter. --egress protected (or ARTIO_EGRESS=protected) holds every destination " +
				"to protected; it can only tighten. An egress that is neither protected nor permitted is EGRESS_INVALID. " +
				"Raw Spark SQL calling artio_detokenize or artio_decrypt in a user's own session is outside Artio's boundary",
			How: Refused,
		},
		{
			Dimension: DimOperations,
			Name:      "deliveries (a target's deliver, contract 1.13)",
			Inside: "a block's rows delivered outside the lake, staged and committed once every target and quality gate has " +
				"succeeded: into an existing table on postgres, sqlserver, oracle or db2 (db2 with -tags odbcsql), append or " +
				"replace, in one transaction (pgx CopyFrom, SQL Server bulk copy, Oracle array-bound INSERT, DB2 multi-row " +
				"INSERT); a csv, fixed-width or parquet file on a local directory or an SFTP server (host key verified " +
				"against known_hosts), written to .<name>.artio-partial-<run id> and renamed, create or replace; a Kafka " +
				"topic, one JSON message per row inside one producer transaction (transactional id " +
				"artio-etl/<pipeline>/<topic>). The run result lists each delivery's status and rows, and per revealed " +
				"column the vault's request ids",
			Outside: "any failure, a vault refusing a reveal part-way through the stream included, rolls back the " +
				"transaction, removes the partial file or aborts the Kafka transaction: nothing is visible under the final " +
				"table, file name or topic (DELIVERY_REFUSED or DELIVERY_FAILED). Refused before reading: a table that does " +
				"not exist or lacks a column of the block, a file that exists in create mode, a fixed-width file without a " +
				"width for every column, a path that is absolute or has a .. element, a kafka key that is not a column, " +
				"and a quality gate on a delivery target. A value wider than its fixed width fails the run; it is never " +
				"truncated. The PySpark engine refuses a delivery target (DELIVERY_REQUIRES_GO_ENGINE)",
			How: Refused,
		},
		{
			Dimension: DimOperations,
			Name:      "batch reads (jdbc source)",
			Inside: "eight dialects by their own URL schemes, postgres, mysql, clickhouse, trino (or presto), sqlserver, oracle, " +
				"snowflake and databricks (odbc, db2 and teradata with -tags odbcsql), a leading jdbc: stripped. The declared " +
				"columns are what is selected; the declared filters a database answers exactly as the engine does are pushed into " +
				"its WHERE clause and the rest applied to the rows it returns; a block limit is pushed as the dialect's LIMIT, TOP " +
				"or FETCH FIRST. Columns are scalar: integers, double and float, decimal(p,s) to 38 digits, boolean, date, timestamp " +
				"and string. A value its declared type cannot hold is a null, never a wrapped or rounded value (an unsigned or " +
				"128-bit integer past the int64 range, a decimal with more digits than its column); an array, map or row declared " +
				"string lands as JSON text. The ClickHouse and Trino readers have run live (docs/ROADMAP.md): ClickHouse 26.11 " +
				"(every integer width, unsigned included, Int128 as text, Decimal, Float32 and Float64, String, FixedString as its " +
				"zero-padded bytes, LowCardinality, Enum8, Date, Date32, DateTime and DateTime64 in named zones, Bool, UUID, " +
				"Nullable) and Trino 484 (tinyint to bigint, decimal, real, double, varchar, char as its padded value, date, " +
				"timestamp(0) to timestamp(9) with and without a zone, nanoseconds truncated to microseconds, boolean, and uuid, " +
				"time and json as text); for both, the pushed filters and limit as the server's own query log recorded them, the " +
				"jdbc:, userinfo and properties spellings (presto:// against a Trino server only; PrestoDB itself has not run), a password (Trino over https), and the errors for a refused credential, " +
				"a missing table and a missing column. A zone-less Trino date or timestamp is read as a UTC wall clock whatever " +
				"the process's zone, and a REAL as the float32 Trino holds",
			Outside: "an array, map or struct column declared as one (UNSUPPORTED_SOURCE naming the column; declared string " +
				"it lands as JSON text); a decimal wider than 38 digits (refused at the type; declared string it lands as its " +
				"exact text); a scheme outside the list (CONNECTION_UNAVAILABLE naming the ones there are); a trino connection " +
				"with no user, or with a password over http, which the driver would drop (refused before a statement is sent); " +
				"a read split across connections on anything but Postgres (it stays on one)",
			How: Refused,
		},
		{
			Dimension: DimOperations,
			Name:      "change data capture (cdc source, contract 1.9)",
			Inside: "nine drivers, postgres, mysql, oracle, mongodb, sqlserver, changetable, snowflake, databricks and kafka (docs/CDC.md), each reading its source as a log of changes; " +
				"the SQL Server driver has passed its live suite against SQL Server 2022 (CU27-GDR, on an x86-64 host), the Snowflake and Databricks drivers are covered by unit tests only and have never been run against a live service (no account, no workspace), and the changetable driver has been run on Postgres only. " +
				"A Postgres table is read by logical replication (pgoutput): an initial snapshot " +
				"taken inside the replication slot's exported snapshot and then the stream from the slot's consistent " +
				"point, so there is no gap and no duplicate; the block's columns and transforms run over every change " +
				"exactly as over a batch read; the changes of a window are collapsed to the final state of each key and " +
				"merged into an Iceberg table (load mode cdc: the current row of each key, deletes hard or soft; or scd2: " +
				"every version, deletes closing the open one) in one commit that also carries the offset, so a crash " +
				"resumes exactly once from the table's own offset; an added source column reaches the target as a nullable " +
				"column. A MongoDB collection (driver mongodb, replica set or sharded cluster) is read through a change stream, the block's declared columns being the projection (dotted names reach nested fields; a field of the wrong BSON type is CDC_TYPE_MISMATCH naming the _id), after a snapshot read at one cluster time that the stream resumes from; its offset is the resume token. " +
				"A SQL Server table (driver sqlserver) is read through SQL Server's built-in CDC: the change tables the capture job fills from the log are polled (pollInterval, default 1s, so latency is bounded below by the capture job's own latency, 5s by default, plus the poll), after a snapshot read under SNAPSHOT isolation whose starting position is the capture job's high-water LSN; its offset is the 10-byte commit LSN, a batch ends on a transaction boundary, and the database, the table's capture instance and SQL Server Agent are checked at startup with the exact EXEC to run (a column added or dropped after the capture instance was made is CDC_CAPTURE_STALE, a type change CDC_TYPE_CHANGED; a second capture instance is the migration path and the stream switches to it). " +
				"A Kafka topic (driver kafka; kafka:// or kafkas:// brokers in the connection URL) is read with manual partition assignment, no consumer group, as Debezium JSON envelopes (with or without the schema wrapper; c, u, d and r ops, tombstones skipped, the logical date, timestamp and decimal types read exactly) or as plain JSON objects (format json); its offset is a vector of per-partition next offsets, reads are read-committed (records of an aborted transaction are never read, and an open transaction holds back what follows it on its partition), ordering is per partition (per key for a producer that keys by primary key) and a batch boundary is a record boundary; a record that cannot be decoded stops the stream naming its partition and offset unless onBadRecord is skip. " +
				"A MySQL table (driver mysql, tested on 8.4, binlog_format=ROW and binlog_row_image=FULL, database.table) is read as a replica reads the binary log: a snapshot taken in a consistent-snapshot transaction at the GTID set read under a brief LOCK TABLES READ on that one table, then the stream from that set; its offset is the executed GTID set (a file and position only on a server without GTIDs, a weaker guarantee), a batch ends on a transaction boundary, column names come from binlog_row_metadata=FULL or information_schema plus the table's DDL, an added column flows through, a type change is CDC_TYPE_CHANGED, a row image that omits columns is CDC_ROW_IMAGE with the SET GLOBAL that fixes it, and a position whose binary logs were purged is CDC_POSITION_UNAVAILABLE. " +
				"A Snowflake table (driver snowflake, schema.table, the database in the connection URL, a warehouse required: CDC_NO_WAREHOUSE) is read through change tracking, the CHANGES clause (CHANGE_TRACKING = TRUE on the table: CDC_CHANGE_TRACKING_OFF with the ALTER TABLE), polled every pollInterval (default 10s, minimum 1s; each poll is a billed warehouse query) from a time-travel point, after a snapshot read AT the timestamp the stream then starts from; a stream's offset is a timestamp (snowflake:<RFC 3339>), replayable while DATA_RETENTION_TIME_IN_DAYS covers it (CDC_POSITION_UNAVAILABLE), which is why a STREAM, whose offset advances inside Snowflake, is not used. Snowflake exposes no transaction boundaries or per-row commit time in CHANGES: a batch ends on a poll boundary, ordering is per key only, and CommitTime is the poll's timestamp. The Snowflake driver is covered by unit tests over a fake database/sql driver only; its live suite is env-gated and has not been run (no Snowflake account). " +
				"A Databricks Delta table (driver databricks, the Unity Catalog three-part name catalog.schema.table, a SQL warehouse httpPath required: CDC_NO_WAREHOUSE) is read through its change data feed (delta.enableChangeDataFeed = true: CDC_CDF_DISABLED with the ALTER TABLE): every pollInterval (default 10s, minimum 1s; each poll is a query that wakes and bills the warehouse) the newest version is read and table_changes() over the versions since the last poll, grouped by _commit_version so a batch never splits a Delta commit, update pre and post images paired by key; the snapshot reads VERSION AS OF the newest version and the stream starts at the next one, so there is no gap and no overlap; the offset is the table version (databricks:42, lag in versions), and a version whose log or change files were removed (delta.logRetentionDuration, VACUUM) is CDC_POSITION_UNAVAILABLE. A column added flows through; a dropped or retyped one stops the stream (column mapping renames read as a drop). Delta enforces no primary key, so the target names the merge keys. The Databricks driver is covered by unit tests over a fake database/sql driver only; its live suite is env-gated (ARTIO_CDC_DATABRICKS_DSN) and has not been run (no workspace access), and the Delta error-class names it classifies are unverified against a server. " +
				"A change table (driver changetable) is a table that something else fills with one row per change, polled over any connection the engine opens: layout db2-sqlrep presets DB2 SQL Replication's CD table (IBMSNAP_OPERATION, IBMSNAP_COMMITSEQ, IBMSNAP_INTENTSEQ, X-prefixed before images; the CD table is looked up in ASN.IBMSNAP_REGISTER, CDC_NOT_REGISTERED and CDC_CAPTURE_NOT_RUNNING with the ASNCLP and asncap steps), layout generic takes the operation, sequence and transaction columns and the operation codes from the document (a Teradata journal, a trigger-maintained audit table; the trigger DDL is in docs/CDC.md), with an update's old image in prefixed columns or in a row of its own; the snapshot reads MAX(sequence) of the change table and then the base table in one transaction at the strongest snapshot isolation, and the stream polls rows after that mark; the offset is the sequence value (changetable:<seq>, an integer, a binary value or a timestamp), a batch never splits a transaction group, retention that pruned the rows past the offset is CDC_POSITION_UNAVAILABLE (exact for a dense integer sequence only). It is proved on Postgres 16 with trigger-maintained change tables in both layouts; IBM DB2 and Teradata themselves have not been run; their connectivity (odbc://, db2://, teradata://) is ODBC, compiled in only with -tags odbcsql (CGO), and the default build refuses those schemes naming the tag. " +
				"An Oracle table (driver oracle, owner.table; 19c or later, go-ora, no Oracle client) is read through LogMiner driven with SQL: each cycle (pollInterval, default 1s, plus what START_LOGMNR costs, which reads the redo file holding the first unread SCN from its start) names the redo logs that cover the unread SCNs, mines them with the online catalog and COMMITTED_DATA_ONLY so transactions arrive whole in commit order, and parses the SQL_REDO of the table's rows; the snapshot is a flashback query AS OF SCN taken from V$DATABASE, with no lock, and the stream mines from the next commit; the offset is the commit SCN (oracle:<scn>, lag in scn), carrying a floor (oracle:<scn>@<floor>) while a transaction that began earlier is still open so a restart loses none of its statements. ARCHIVELOG mode (CDC_ARCHIVELOG), minimal supplemental logging and ALTER TABLE ... ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS (CDC_SUPPLEMENTAL_LOGGING), the LogMiner privileges (CDC_PRIVILEGE, with the GRANTs) and, in a container database, a connection to CDB$ROOT as a common user with the pluggable database in the document's pdb field (CDC_CONTAINER) are checked at startup with the exact statements; an added column flows through (rows written before it are read positionally from the stored bytes), a type change is CDC_TYPE_CHANGED, a dropped key or projected column CDC_KEY_DROPPED or CDC_COLUMN_DROPPED, archived logs deleted before they were read CDC_POSITION_UNAVAILABLE; a stream with nothing to read commits the SCN it has mined to every heartbeatInterval (default 1m) so retention cannot strand it, unless a transaction older than its position is open. A CLOB, BLOB, LONG, XMLType or INTERVAL column the block projects is CDC_UNSUPPORTED_TYPE (LogMiner does not carry a LOB's bytes in a change); a NUMBER with more than 38 digits or no precision reads as text, one of 19 to 38 digits as an exact decimal, a RAW as base64 when declared a string, DATE and TIMESTAMP as UTC timestamps. " +
				"It runs under `artio-etl serve` (resident, /healthz, /metrics, graceful stop) and `replay`, and " +
				"`run` refuses it by name (CDC_REQUIRES_SERVE)",
			Outside: "a cdc block feeding a join or an aggregate (CDC_STREAM_JOIN), beside a batch block (CDC_MIXED_DOCUMENT), " +
				"with filters, a limit, a generator, a guard, a quality gate or a window function (CDC_UNSUPPORTED_BLOCK); " +
				"an untyped column on a mongodb or kafka block (CDC_COLUMN_TYPE_REQUIRED); " +
				"a table whose replica identity cannot give the target's merge keys on an update or delete, or whose update " +
				"leaves out an unchanged out-of-line value (CDC_REPLICA_IDENTITY, CDC_TOAST_UNCHANGED, with the ALTER TABLE " +
				"that fixes it); a column that changes type or a key column that is dropped (CDC_TYPE_CHANGED, " +
				"CDC_KEY_DROPPED); a truncate into a historized target (CDC_TRUNCATE_UNSUPPORTED); a replay into a historized " +
				"target, or from a position the slot has already confirmed past (CDC_REPLAY_HISTORIZED, " +
				"CDC_POSITION_UNAVAILABLE). Scd2 versions are as fine as the batch window: two changes of one key inside one " +
				"batch are one version",
			How: Refused,
		},
		{
			Dimension: DimOperations,
			Name:      "table maintenance (maintain command and target maintenance, contract 1.10)",
			Inside: "`artio-etl maintain <document | catalog table>` and, for a cdc target, a `maintenance` block run by `serve` between batches on " +
				"the goroutine that writes the table: compaction rewrites, per partition, the data files under 75% of the target size (default 128MiB) and the data files " +
				"that delete files apply to, with the deletes applied, into bin-packed files at the target size, in one replace snapshot that also removes the " +
				"equality and position delete files no surviving data file can be affected by; the rewritten files take the commit's sequence number. " +
				"Before it commits it compares the delete files and data files live in the snapshot it read with those live now, and refuses (rewriting from " +
				"the new snapshot, five attempts by default) when a data file it replaces is gone or a delete file that could apply to one (an equality delete in an overlapping " +
				"partition, a position delete naming a rewritten file or naming none) arrived since, so a foreign writer's delete is never lost; its own commit is never retried by the library. " +
				"Expiry removes snapshots older than the retention (default 7d) beyond the newest N (default 3), never the current snapshot or one a tag or branch points at, and deletes " +
				"the manifest lists, manifests, data files, delete files and statistics files that no retained snapshot references, computed from the manifests; " +
				"--dry-run lists them. The stream's offset and watermark are carried onto the replace snapshot. While a pass runs the stream is held back (state maintaining, " +
				"queueDepth, maintenance.blockedBatches in /metrics), not dropped",
			Outside: "orphan files (files no snapshot references, from a writer that crashed before committing), which need a directory listing and a decision about how old " +
				"abandoned is; a table that has deletion vectors (format version 3), whose data files are left alone; sorting or z-ordering during the rewrite; rewriting " +
				"only the files an equality delete actually matches (every file older than a delete file in its partition counts as affected); a compaction that commits while " +
				"another process's delete lands in the same partition (it starts over, and on a table written without pause it can give up: ErrTooManyConflicts); " +
				"a catalog that is not a compare-and-swap on the table's metadata (the hadoop catalog is a rename without an atomic check, and is for tests and single-writer use)",
			How: Refused,
		},
		{
			Dimension: DimOperations,
			Name:      "filter expressions",
			Inside: "a strict subset of Spark SQL (ANSI mode): comparisons, arithmetic, AND/OR/NOT, IN, BETWEEN, " +
				"[NOT] LIKE with ESCAPE (a literal or a per-row pattern), [NOT] RLIKE/REGEXP, IS [NOT] DISTINCT FROM and <=> " +
				"(grouped as Spark groups them: `i = a IS DISTINCT FROM b` is `(i = a) IS DISTINCT FROM b`), " +
				"null tests, CASE, CAST to Spark's type names (VARCHAR(n) and CHAR(n) read as STRING, as in Spark), " +
				"string literals decoded as Spark's lexer decodes them (`'x\\y%'` is `'xy%'`), and registered scalar " +
				"functions. A document that runs here runs on Spark. RLIKE runs Java regular expressions " +
				"(pure-Go backtracking engine, with a translation that pins Java's meaning for `.`, `$`, `\\d \\w \\s`, " +
				"(?i), nested classes such as [[:alpha:]], \\p{Alpha}, lookahead and lookbehind, atomic groups, " +
				"possessive quantifiers and backreferences); a pattern outside that set is a typed error, never a " +
				"different answer",
			Outside: "anything Spark rejects is rejected with a typed error rather than answered: a bare NULL or " +
				"non-boolean filter, an IN list mixing literal types, a CAST to bare VARCHAR or another name Spark does not " +
				"accept, a boolean compared with a number (DATATYPE_MISMATCH), a LIKE escape before an ordinary character " +
				"(INVALID_FORMAT), division by zero (DIVIDE_BY_ZERO) and integer overflow (ARITHMETIC_OVERFLOW) at run time. " +
				"A filter subquery (IN (SELECT ...), EXISTS, ANY) is refused at compile time: in this contract it is " +
				"expressed as a semi join (keep rows with a match) or an anti join (keep rows without one) on the block. " +
				"Aggregates and window functions are refused at compile time. Java regular expressions the engine does not " +
				"spell are refused as UNSUPPORTED_FILTER: the inline flags (?m) (?d) (?u) (?U) (?x), the class intersection " +
				"&& and a negated class nested in a class, \\h \\v \\R \\X \\G \\cX, octal escapes, " +
				"\\p{Is...}/\\p{In...}/\\p{java...} names, a numbered backreference in a pattern that has named groups, " +
				"a backreference under (?i) or inside a lookbehind, and a quantifier on an anchor or lookaround. " +
				"RLIKE still differs from Spark in three ways: \\b and \\B treat non-ASCII letters as word characters " +
				"(JDK 17; JDK 19 and later treat only ASCII so), \\p{L}-style categories follow Go's Unicode tables rather " +
				"than the JDK's, and a pattern that backtracks without bound stops after 3 seconds with a typed REGEX_TIMEOUT",
			How: Refused,
		},
		{
			Dimension: DimNumbers,
			Name:      "exact decimals",
			Inside: fmt.Sprintf("decimal(p,s) to %d significant digits, as Spark and Iceberg allow: an "+
				"unscaled int64 up to %d digits and a 128-bit integer past them, with a scale. A bare "+
				"decimal is decimal(10,0); a written precision outside 1 to 38, or a scale below 0 or above the "+
				"precision, is refused as INVALID_TYPE. Arithmetic follows Spark's result types with "+
				"allowPrecisionLoss (the default) and its ANSI overflow error; the try_ forms answer NULL",
				decimal.MaxPrecision, decimal.NarrowPrecision),
			Outside: fmt.Sprintf("a decimal wider than %d digits is refused rather than rounded, at the "+
				"point the type is resolved; a numeric literal of more than %d digits is read as a double",
				decimal.MaxPrecision, decimal.MaxPrecision),
			How: Refused,
		},
		{
			Dimension: DimNumbers,
			Name:      "approximate numbers",
			Inside:    "float32 and float64 execute, and are never used to carry an exact decimal",
			Outside: "a target declaring the exact-numbers guarantee refuses an approximate " +
				"column before a row is read",
			How: Refused,
		},
	}
	out = append(out, providerBoundaries()...)
	out = append(out, workloadBoundaries()...)

	return out
}

// providerBoundaries reads the capability table rather than restating it, so a
// provider whose support changes changes here too.
func providerBoundaries() []Boundary {
	var out []Boundary
	for _, c := range catalog.Capabilities() {
		restricted := catalog.Restricted(c)
		if len(restricted) == 0 {
			continue
		}
		sort.Strings(restricted)
		out = append(out, Boundary{
			Dimension: DimProviders,
			Name:      string(c),
			Inside:    "the providers whose capability table entry says this is available",
			Outside: fmt.Sprintf("refused for %v, which cannot hold such a table; the refusal "+
				"names the provider and why", restricted),
			How: Refused,
		})
	}

	return out
}

// workloadBoundaries are the hostile shapes, and the bytes between a producer
// and its writers.
func workloadBoundaries() []Boundary {
	return []Boundary{
		{
			Dimension: DimWorkload,
			Name:      "skew (a hot key)",
			Inside:    "a build side whose largest partition and its hash table fit the memory budget",
			Outside: "refused after one partition is loaded and before it is probed, so the run " +
				"stops rather than holding it. Partitioning has already divided the build side " +
				"as far as it can — rows that share a key hash together — so a partition that " +
				"does not fit will not fit however many more there are",
			How: Refused,
		},
		{
			Dimension: DimWorkload,
			Name:      "fan-out, held (the resident join)",
			Inside:    "a result that fits the memory budget",
			Outside: "refused, and the result is never returned, written, or built on by the next " +
				"operator. Unlike skew this cannot be seen coming: the size of a result is not " +
				"known until the rows have matched, and partitioning divides the hash table " +
				"rather than the output, so the memory is held before the refusal",
			How: Refused,
		},
		{
			Dimension: DimWorkload,
			Name:      "fan-out, streamed (the sharded join a pipeline takes)",
			Inside: "any result size. Batches pass through to whoever is consuming them and " +
				"are never all resident, so the budget does not apply to the answer's size",
			Outside: "there is no outside for the result. What is bounded is the working set — " +
				"the shards held at once and the write buffers behind them — and exceeding " +
				"that is refused before the result is merged and handed out",
			How: Refused,
		},
		{
			Dimension: DimWorkload,
			Name:      "a slow sink behind a change stream",
			Inside: "any sink speed: a bounded queue of batches sits between the source's log and the table, the " +
				"reader blocks when it is full, and a blocked reader stops reading the socket, so the pressure lands on the " +
				"database's walsender and the unread log stays in Postgres",
			Outside: "there is no outside for memory. The cost moves to the source: a slot that is not consumed holds WAL on " +
				"the server, which grows until the stream catches up or Postgres drops the slot at max_slot_wal_keep_size",
			How: Refused,
		},
		{
			Dimension: DimWorkload,
			Name:      "an oversized row",
			Inside:    "a row that fits the memory budget",
			Outside: "refused where it is read (MEMORY_BUDGET_EXCEEDED, naming the block and the row), " +
				"before it is carried, partitioned or held by any operator. Nothing divides one row, so no " +
				"execution strategy makes it fit. A cdc source under `serve` refuses it the same way, against its " +
				"block's share of the budget. Under the permit policy the row is read",
			How: Refused,
		},
		{
			Dimension: DimWorkload,
			Name:      "a large source transaction (cdc)",
			Inside: "with --memory, a transaction of any size whose merge keys fit half of the block's share: past what one batch " +
				"may hold it is spilled to disk, applied a part of its keys at a time, and committed once with its offset; " +
				"without --memory it is held whole",
			Outside: "refused before anything is committed (MEMORY_BUDGET_EXCEEDED): the keys of one commit that do not fit, a row " +
				"larger than the share, and, for the two drivers that pair a commit's images in memory, a Delta commit " +
				"(databricks) or a poll (snowflake) over half of the share. A MySQL transaction the server compressed " +
				"(binlog_transaction_compression) is unpacked by the client before it is counted",
			How: Refused,
		},
		{
			Dimension: DimWorkload,
			Name:      "a slow consumer",
			Inside: "any destination speed: the queue between a producer and each writer holds " +
				"two batches, and the producer blocks when it is full, so at most " +
				"writers x 3 batches are resident between them",
			Outside: "there is no outside. A slow destination slows the source down instead of " +
				"accumulating behind it — a bound by construction rather than one that has to " +
				"be measured",
			How: Refused,
		},
		{
			Dimension: DimWorkload,
			Name:      "the bytes of queued batches",
			Inside: "with a declared budget, the batches dealt to parallel writers (a file target's part " +
				"files, an Iceberg table's data files) and not yet written are held to it in bytes: the " +
				"producer waits while the next batch would take them past the budget",
			Outside: "a single batch larger than the budget by itself is refused (MEMORY_BUDGET_EXCEEDED, " +
				"an oversized batch) rather than held; under the permit policy it is admitted alone. " +
				"What a writer buffers once it has taken a batch (an open Parquet row group) is the " +
				"writer's own and is not counted here",
			How: Refused,
		},
	}
}

// Unbounded lists the boundaries that are measured rather than enforced.
//
// This exists so the shortfall is a value a test and a report can read, rather
// than something a reader has to notice in a table.
func Unbounded() []Boundary {
	var out []Boundary
	for _, b := range Boundaries() {
		if b.How == Detected {
			out = append(out, b)
		}
	}

	return out
}
