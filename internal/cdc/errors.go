package cdc

import (
	"errors"
	"fmt"
)

// Error is a typed failure of a change stream. A stream stops on one and does
// not retry it: each is a fact about the source or the target that waiting
// will not change.
type Error struct {
	Code    string
	Message string
}

func (e *Error) Error() string { return e.Code + ": " + e.Message }

// Errorf builds a typed error.
func Errorf(code, format string, a ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, a...)}
}

// IsFatal says an error is typed, so retrying it is pointless.
func IsFatal(err error) bool {
	var e *Error
	return errors.As(err, &e)
}

// CodeOf is the typed code of err, or "".
func CodeOf(err error) string {
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return ""
}

// The catalogue. Every CDC_* code the core, the nine drivers, the runner and
// the sink raise is a constant here and nowhere else; errors_test.go fails the
// build of any other CDC_ string literal. Code is the stable, user-facing
// identifier: the Meaning is the one line docs/CDC.md prints for it.
//
// The document-level codes at the end (CDC_MIXED_DOCUMENT and its siblings)
// are raised by internal/contract, which this package imports and so cannot be
// imported by; they are listed here so the catalogue is whole, and a test in
// internal/contract keeps the two spellings equal.
const (
	// Positions and the log.
	ErrBadOffset             = "CDC_BAD_OFFSET"
	ErrPositionUnavailable   = "CDC_POSITION_UNAVAILABLE"
	ErrProtocol              = "CDC_PROTOCOL"
	ErrStreamInvalidated     = "CDC_STREAM_INVALIDATED"
	ErrSnapshotTooOld        = "CDC_SNAPSHOT_TOO_OLD"
	ErrSnapshotLock          = "CDC_SNAPSHOT_LOCK"
	ErrUnsupportedDriver     = "CDC_UNSUPPORTED_DRIVER"
	ErrUnsupportedConnection = "CDC_UNSUPPORTED_CONNECTION"

	// Options and the block's declaration.
	ErrOptionMissing      = "CDC_OPTION_MISSING"
	ErrOptionInvalid      = "CDC_OPTION_INVALID"
	ErrColumnTypeRequired = "CDC_COLUMN_TYPE_REQUIRED"
	ErrKeyNotProjected    = "CDC_KEY_NOT_PROJECTED"
	ErrKeyRequired        = "CDC_KEY_REQUIRED"
	ErrNoColumns          = "CDC_NO_COLUMNS"
	ErrNoCDCBlock         = "CDC_NO_CDC_BLOCK"
	ErrRequiresServe      = "CDC_REQUIRES_SERVE"

	// The source object and what it must provide.
	ErrTableNotFound      = "CDC_TABLE_NOT_FOUND"
	ErrTopicNotFound      = "CDC_TOPIC_NOT_FOUND"
	ErrTableDropped       = "CDC_TABLE_DROPPED"
	ErrTableRenamed       = "CDC_TABLE_RENAMED"
	ErrCollectionDropped  = "CDC_COLLECTION_DROPPED"
	ErrNotPublished       = "CDC_NOT_PUBLISHED"
	ErrPublication        = "CDC_PUBLICATION"
	ErrSlotActive         = "CDC_SLOT_ACTIVE"
	ErrReplicaIdentity    = "CDC_REPLICA_IDENTITY"
	ErrToastUnchanged     = "CDC_TOAST_UNCHANGED"
	ErrBinlogDisabled     = "CDC_BINLOG_DISABLED"
	ErrBinlogFormat       = "CDC_BINLOG_FORMAT"
	ErrRowImage           = "CDC_ROW_IMAGE"
	ErrEngine             = "CDC_ENGINE"
	ErrGeneratedColumn    = "CDC_GENERATED_COLUMN"
	ErrPrivilege          = "CDC_PRIVILEGE"
	ErrNotReplicaSet      = "CDC_NOT_REPLICA_SET"
	ErrImagesRequired     = "CDC_IMAGES_REQUIRED"
	ErrBeforeImageMissing = "CDC_BEFORE_IMAGE_MISSING"
	ErrKeyUnavailable     = "CDC_KEY_UNAVAILABLE"
	ErrNoKey              = "CDC_NO_KEY"
	ErrNotEnabled         = "CDC_NOT_ENABLED"
	ErrTableNotEnabled    = "CDC_TABLE_NOT_ENABLED"
	ErrAgentNotRunning    = "CDC_AGENT_NOT_RUNNING"
	ErrCaptureJob         = "CDC_CAPTURE_JOB"
	ErrCaptureInstance    = "CDC_CAPTURE_INSTANCE_NOT_FOUND"
	ErrCaptureNotStarted  = "CDC_CAPTURE_NOT_STARTED"
	ErrCaptureColumns     = "CDC_CAPTURE_COLUMNS"
	ErrCaptureStale       = "CDC_CAPTURE_STALE"

	// Rows and values.
	ErrNullKey         = "CDC_NULL_KEY"
	ErrBadRecord       = "CDC_BAD_RECORD"
	ErrBadValue        = "CDC_BAD_VALUE"
	ErrValueOutOfRange = "CDC_VALUE_OUT_OF_RANGE"
	ErrCharset         = "CDC_CHARSET"
	ErrUnsupportedType = "CDC_UNSUPPORTED_TYPE"
	ErrTypeMismatch    = "CDC_TYPE_MISMATCH"

	// The table changing under the stream.
	ErrTypeChanged    = "CDC_TYPE_CHANGED"
	ErrKeyDropped     = "CDC_KEY_DROPPED"
	ErrColumnDropped  = "CDC_COLUMN_DROPPED"
	ErrColumnNotFound = "CDC_COLUMN_NOT_FOUND"
	ErrSchemaMismatch = "CDC_SCHEMA_MISMATCH"
	ErrDDLUnsupported = "CDC_DDL_UNSUPPORTED"

	// The target and the replay.
	ErrTruncateUnsupported = "CDC_TRUNCATE_UNSUPPORTED"
	ErrReplayHistorized    = "CDC_REPLAY_HISTORIZED"
	ErrTargetNotEmpty      = "CDC_TARGET_NOT_EMPTY"

	// Document-level, raised by internal/contract.
	ErrMixedDocument    = "CDC_MIXED_DOCUMENT"
	ErrStreamJoin       = "CDC_STREAM_JOIN"
	ErrTarget           = "CDC_TARGET"
	ErrUnsupportedBlock = "CDC_UNSUPPORTED_BLOCK"
)

// CodeInfo is one catalogue entry.
type CodeInfo struct {
	Code    string
	Meaning string
}

// Catalogue is every code with its one-line meaning, in the order of the
// constants above.
var Catalogue = []CodeInfo{
	{ErrBadOffset, "text that is not an offset of this driver (wrong shape, or another driver's)"},
	{ErrPositionUnavailable, "the log no longer holds the position to resume from (slot lost, binlog purged, oplog rolled, topic retention); a replay or snapshot when-needed is the way back"},
	{ErrProtocol, "the server sent something the connector cannot read (a malformed message, a value of the wrong width)"},
	{ErrStreamInvalidated, "the source ended the stream (mongodb invalidate: collection dropped, renamed or database dropped)"},
	{ErrSnapshotTooOld, "the snapshot copy outlasted the server's snapshot history (mongodb)"},
	{ErrSnapshotLock, "the brief table lock that fixes the snapshot position could not be taken in time (mysql)"},
	{ErrUnsupportedDriver, "the document names a cdc driver this engine does not have"},
	{ErrUnsupportedConnection, "the connection's URL is not a form this driver opens"},

	{ErrOptionMissing, "a driver option it cannot do without was not given (the message names it)"},
	{ErrOptionInvalid, "a driver option has a value the driver cannot use (the message names it)"},
	{ErrColumnTypeRequired, "a column of a block on a source that cannot be introspected (mongodb, kafka) has no declared type"},
	{ErrKeyNotProjected, "a target merge key is not one of the block's projected columns"},
	{ErrKeyRequired, "the source cannot identify rows without the target's merge keys and none were given (kafka)"},
	{ErrNoColumns, "the block declares no column of a source that cannot be introspected (kafka)"},
	{ErrNoCDCBlock, "`serve` or `cdc status` was given a document with no cdc block"},
	{ErrRequiresServe, "`run` was given a document with a cdc block; a stream runs under `serve`"},

	{ErrTableNotFound, "the table (collection, topic) does not exist, or is not a kind the driver can follow"},
	{ErrTopicNotFound, "the kafka topic does not exist or has no partitions"},
	{ErrTableDropped, "the table was dropped while streaming (mysql)"},
	{ErrTableRenamed, "the table was renamed while streaming (mysql)"},
	{ErrCollectionDropped, "the collection was dropped while streaming (mongodb)"},
	{ErrNotPublished, "the table is not in the publication (postgres)"},
	{ErrPublication, "the publication does not publish every insert, update and delete (postgres)"},
	{ErrSlotActive, "the replication slot is in use by another process (postgres)"},
	{ErrReplicaIdentity, "the replica identity does not give the key on an update or delete (postgres); the message has the ALTER TABLE"},
	{ErrToastUnchanged, "an update left out an unchanged out-of-line value and the old row is not available to fill it (postgres)"},
	{ErrBinlogDisabled, "the server writes no binary log (mysql)"},
	{ErrBinlogFormat, "binlog_format is not ROW (mysql)"},
	{ErrRowImage, "the binlog row image omits columns (binlog_row_image not FULL, or partial JSON) (mysql)"},
	{ErrEngine, "the table is not InnoDB, which a consistent snapshot needs (mysql)"},
	{ErrGeneratedColumn, "a VIRTUAL generated column the binlog does not carry (mysql)"},
	{ErrPrivilege, "the login lacks a privilege the connector needs (REPLICATION SLAVE, REPLICATION CLIENT, SELECT, LOCK TABLES on mysql; read on the change tables on sqlserver); the message has the GRANT"},
	{ErrNotReplicaSet, "the server is a standalone mongod; change streams need a replica set or sharded cluster"},
	{ErrImagesRequired, "fullDocument whenAvailable/required needs changeStreamPreAndPostImages enabled on the collection"},
	{ErrBeforeImageMissing, "an update or delete arrived without the before image the merge key needs and the server did not retain it (mongodb)"},
	{ErrKeyUnavailable, "a merge key other than _id with no pre-images, so a delete cannot be matched (mongodb)"},
	{ErrNoKey, "the table has no primary key and the target names no merge key (sqlserver)"},
	{ErrNotEnabled, "change data capture is not enabled on the database (sqlserver); the message has the EXEC"},
	{ErrTableNotEnabled, "change data capture is not enabled on the table, or it has no usable capture instance (sqlserver)"},
	{ErrAgentNotRunning, "SQL Server Agent is not running, so nothing fills the change tables (sqlserver)"},
	{ErrCaptureJob, "the capture job does not exist or is disabled (sqlserver)"},
	{ErrCaptureInstance, "the capture instance the document names does not exist (sqlserver)"},
	{ErrCaptureNotStarted, "the capture job has not scanned the log past the snapshot's start, so there is no position to stream from (sqlserver)"},
	{ErrCaptureColumns, "the capture instance does not capture a column the block projects (sqlserver)"},
	{ErrCaptureStale, "a column was added or dropped after the capture instance was made; create a second instance (sqlserver)"},

	{ErrNullKey, "a change has a null in a key column, so it cannot be matched to a row"},
	{ErrBadRecord, "a record cannot be decoded (kafka); onBadRecord skip counts it instead of stopping"},
	{ErrBadValue, "a value does not read as its column's type (sqlserver)"},
	{ErrValueOutOfRange, "an unsigned bigint above the largest signed bigint, which the column type cannot hold (mysql)"},
	{ErrCharset, "a text column in a character set the connector does not convert to UTF-8 (mysql)"},
	{ErrUnsupportedType, "a column type the driver does not read; declare it as another type or leave it out of the block"},
	{ErrTypeMismatch, "a field holds a different type than the column declares (mongodb); the message names the document _id"},

	{ErrTypeChanged, "a column changed type mid-stream; the stream stops rather than write a mixed column"},
	{ErrKeyDropped, "a key column the target merges on was dropped from the source"},
	{ErrColumnDropped, "a column the block projects was dropped from the source"},
	{ErrColumnNotFound, "a merge key or declared column is not a column of the table"},
	{ErrSchemaMismatch, "the log's rows have a different shape than the connector knows (mysql)"},
	{ErrDDLUnsupported, "a DDL statement the connector cannot follow because the server logs no column names (binlog_row_metadata is not FULL) (mysql)"},

	{ErrTruncateUnsupported, "a truncate reached a historized (scd2) target, which has no way to close every open version"},
	{ErrReplayHistorized, "a replay into a historized target would open versions out of order"},
	{ErrTargetNotEmpty, "the target holds rows and no committed offset, so the snapshot would overwrite them"},

	{ErrMixedDocument, "a cdc block beside a batch block in one document"},
	{ErrStreamJoin, "a join or aggregate reads a cdc block"},
	{ErrTarget, "a cdc block's target is not an Iceberg merge target, or the block has none or two"},
	{ErrUnsupportedBlock, "a block feature a change stream cannot apply (filters, limit, generator, when, quality, window)"},
}

// The databricks driver's codes.
const (
	ErrCDFDisabled  = "CDC_CDF_DISABLED"
	ErrNoWarehouse  = "CDC_NO_WAREHOUSE"
	ErrNotThreePart = "CDC_NOT_THREE_PART_NAME"
)

func init() {
	Catalogue = append(Catalogue,
		CodeInfo{ErrCDFDisabled, "the Delta table does not have delta.enableChangeDataFeed = true; the message has the ALTER TABLE (databricks)"},
		CodeInfo{ErrNoWarehouse, "the connection names no SQL warehouse (httpPath), which every poll of the change feed is a query on (databricks); a snowflake connection with no warehouse, which every poll needs (snowflake)"},
		CodeInfo{ErrNotThreePart, "the table is not a Unity Catalog three-part name catalog.schema.table; the message has the fix (databricks)"},
	)
}

// The snowflake driver's codes. CDC_NO_WAREHOUSE is shared with the databricks
// driver (ErrNoWarehouse, above): a connection with nothing to run the poll on.
const (
	ErrChangeTrackingOff = "CDC_CHANGE_TRACKING_OFF"
)

func init() {
	Catalogue = append(Catalogue,
		CodeInfo{ErrChangeTrackingOff, "CHANGE_TRACKING is not on for the table, which the CHANGES clause needs; the message has the ALTER TABLE (snowflake)"},
	)
}

// The changetable driver's codes.
const (
	ErrCaptureNotRunning = "CDC_CAPTURE_NOT_RUNNING"
	ErrNotRegistered     = "CDC_NOT_REGISTERED"
)

func init() {
	Catalogue = append(Catalogue,
		CodeInfo{ErrCaptureNotRunning, "the replication capture that fills the change table is not running (changetable, db2-sqlrep layout); the message has the asncap command"},
		CodeInfo{ErrNotRegistered, "the source table is not registered with the replication capture, or the register table is missing, so its change table cannot be found (changetable, db2-sqlrep layout); the message has the ASNCLP steps"},
	)
}

// The oracle driver's codes.
const (
	ErrArchivelog          = "CDC_ARCHIVELOG"
	ErrSupplementalLogging = "CDC_SUPPLEMENTAL_LOGGING"
	ErrContainer           = "CDC_CONTAINER"
)

func init() {
	Catalogue = append(Catalogue,
		CodeInfo{ErrArchivelog, "the database is not in ARCHIVELOG mode, so LogMiner has no archived redo to read; the message has the statements (oracle)"},
		CodeInfo{ErrSupplementalLogging, "minimal supplemental logging is off, or the table does not log every column, so an update or delete does not carry the whole row; the message has the ALTER (oracle)"},
		CodeInfo{ErrContainer, "the connection is not to CDB$ROOT of a container database, or the named pluggable database is missing or closed; the message has the common-user setup (oracle)"},
	)
}
