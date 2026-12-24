package cdc

import (
	"context"
	"iter"
	"log/slog"
	"time"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// The units Distance counts in; the metrics print one as lagUnit.
const (
	LagBytes        = "bytes"        // postgres WAL, mysql file positions
	LagTransactions = "transactions" // mysql GTID sets
	LagRecords      = "records"      // kafka, summed over partitions
	LagSeconds      = "seconds"      // mongodb: oplog cluster time
	LagPositions    = "lsn"          // sqlserver: LSN difference, order only
)

// Config is what a driver needs to open a connector for one block.
type Config struct {
	// Block is the document block the connector serves, for logs and metrics.
	Block      string
	Connection contract.Connection
	// Table is schema.table.
	Table string
	// Publication and Slot are the postgres driver's logical-replication
	// objects; no other driver reads them. Every other setting a driver has
	// is in Options.
	Publication string
	Slot        string
	// Options are the driver's own settings (serverId, captureInstance,
	// fullDocument, topic, startAt.*, ...), see options.go.
	Options Options
	// Keys are the source columns the target's merge keys come from. The
	// connector refuses to start when the table's replica identity cannot
	// provide them on an update or a delete.
	Keys  []string
	Batch BatchOptions
	// Memory is the block's part of the run's budget.
	Memory Memory
	// Heartbeat is how often the connector tells the server it is alive and
	// how far it has got. Zero means 10 seconds.
	Heartbeat time.Duration
	// Retry bounds the reconnection backoff. Zero values mean 250ms to 30s.
	RetryMin, RetryMax time.Duration
	Log                *slog.Logger
	// OnReconnect is called after each reconnection, for the metrics.
	OnReconnect func()
	// StartAfter drops transactions that committed before it, which is how a
	// replay from a timestamp is expressed on a log that has no timestamps in
	// its positions.
	StartAfter time.Time
	// Declared are the block's declared column types by source column name.
	// As on a table read, the declared type wins over what the database
	// reports, so both engines agree on a column the database is vague about.
	Declared map[string]string
}

// Connector is one source's change log, for one table.
type Connector interface {
	// Schema reads the table as it is now.
	Schema(ctx context.Context, table string) (*Schema, error)

	// Snapshot returns every current row of the table together with the exact
	// position Stream must start from, such that rows plus the changes after
	// that position are the table's whole history with no gap and no overlap.
	//
	// The rows are aligned to Schema(table).Fields and must be consumed, once,
	// before Stream is called.
	//
	// A nil stream is a first-class answer: this source has no snapshot phase
	// (a log such as Kafka is its own history), and the offset returned is
	// where Stream starts, possibly nil for "the source's own position".
	Snapshot(ctx context.Context, table string) (frame.Stream, Offset, error)

	// Stream yields batches of changes after from. A batch ends on a
	// transaction boundary. The sequence ends when ctx does, or at the first
	// error it yields: a typed error for what a retry cannot cure (a type
	// change, a lost position), and reconnection with backoff, resuming from
	// the last acknowledged offset, for what it can.
	Stream(ctx context.Context, from Offset) iter.Seq2[ChangeBatch, error]

	// Ack tells the source the consumer holds everything up to the offset.
	// Call it only after the offset is durable in the sink (the Iceberg
	// commit); it is never the offset of record, the table is. Where the
	// source holds the log for the consumer (a postgres slot) Ack lets it
	// recycle it; where the source keeps the log on its own clock (mysql,
	// mongodb, sqlserver, kafka) Ack only advances what the connector resumes
	// from after a reconnect, and a kafka consumer group, if named, is told
	// for observability. It is idempotent and never moves backwards.
	Ack(ctx context.Context, o Offset) error

	// Head is the source's current end of log, for lag.
	Head(ctx context.Context) (Offset, error)
	// Distance is the log between two offsets, in the unit the offsets name
	// (UnitOf), or 0 where the driver cannot say. It is 0 exactly when the
	// two offsets are equal.
	Distance(from, to Offset) int64
	// Resumable reports whether the log still holds from, as a typed error
	// (CDC_POSITION_UNAVAILABLE) when it does not.
	Resumable(ctx context.Context, from Offset) error

	Close() error
}

// Rebaser is a connector whose earlier versions wrote some offsets in a way
// that named another position than the one they had read to. Rebase restates
// such an offset as the position it stood for; any other offset comes back
// equal to itself. The runner calls it on every offset it did not get from the
// connector in this run, before it compares or resumes from it.
type Rebaser interface {
	Rebase(ctx context.Context, o Offset) (Offset, error)
}

// How a connector reaches its source, for the run's evidence.
const (
	// TLSOff: no TLS.
	TLSOff = "off"
	// TLSVerified: TLS with the server's certificate and name verified.
	TLSVerified = "verified"
	// TLSUnverified: TLS without verifying the server, chosen explicitly
	// for the customer's source. Recorded and warned, not refused (ADR 0004).
	TLSUnverified = "unverified"
)

// Transport is how a connector reaches its source.
type Transport struct {
	TLS  string `json:"tls"`
	Note string `json:"note,omitempty"`
}

// TransportReporter is a connector that can say how it reaches its source.
// The serving loop records it in the block's report and warns when the
// server is not verified.
type TransportReporter interface {
	Transport() Transport
}
