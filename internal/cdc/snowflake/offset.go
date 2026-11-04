// Package snowflake is the Snowflake change-data-capture driver. It follows a
// table through Snowflake change tracking, the CHANGES clause, polling it on a
// timer.
//
// # Why CHANGES and not a STREAM
//
// A Snowflake STREAM keeps its own offset inside Snowflake, and that offset
// advances when a DML statement reads the stream, in Snowflake's transaction.
// The engine commits its offset in the Iceberg snapshot, in a different system,
// and the two cannot be made atomic: a crash between the stream's advance and
// the Iceberg commit loses changes, and a crash the other way delivers them
// twice with no way to ask for them again. The CHANGES clause reads the change
// history of a table between two points in time that the caller names, and
// changes nothing in Snowflake, so the offset of record can live in the
// Iceberg table and a restart replays from it. That is the whole reason this
// driver does not use streams.
//
// # What a poll is
//
// Each poll reads the server's CURRENT_TIMESTAMP() as `to`, then runs
//
//	SELECT <columns>, METADATA$ACTION, METADATA$ISUPDATE, METADATA$ROW_ID
//	FROM <table> CHANGES(INFORMATION => DEFAULT)
//	AT(TIMESTAMP => <from>) END(TIMESTAMP => <to>)
//
// and the next poll starts at `to`. CHANGES(INFORMATION => DEFAULT) is the net
// change of each row between the two points: a row inserted and then updated
// inside the window is one insert of its final state, and a row inserted and
// deleted inside it is not there at all. An update arrives as a DELETE and an
// INSERT with METADATA$ISUPDATE true that share a METADATA$ROW_ID; the driver
// pairs them into one update change with a before and an after image.
//
// # Ordering and batches
//
// Snowflake does not expose transaction boundaries in CHANGES, nor a commit
// time for a row. So: a batch boundary is a poll boundary (every change of one
// poll is one unit, and a source transaction that straddles `to` is delivered
// whole by the poll that sees its commit), ordering is guaranteed per key only
// (rows of one poll are not in commit order, and nothing is grouped by
// transaction), and every change carries the poll's `to` as its CommitTime, not
// a time the row was written. End-to-end latency measured from CommitTime is
// therefore measured from the poll, not from the write.
//
// # Offsets
//
// The offset is the `to` of the last poll whose changes were handed over, as
// RFC 3339 with nanoseconds in UTC: "snowflake:2026-11-03T10:15:30.123456789Z".
// Time travel makes it replayable for as long as the table's
// DATA_RETENTION_TIME_IN_DAYS covers it. Lag is a time: now minus the offset,
// in seconds.
package snowflake

import (
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/xogtatech/snook-etl/internal/cdc"
)

// DriverName is the contract's source.driver.
const DriverName = "snowflake"

// Offset is a point in a table's time-travel history: the server timestamp a
// poll ended at. The zero value is "no position".
type Offset struct{ T time.Time }

// At builds an offset, truncated to the nanosecond in UTC.
func At(t time.Time) Offset { return Offset{T: t.UTC()} }

// Driver implements cdc.Offset.
func (Offset) Driver() string { return DriverName }

// LagUnit implements cdc.LagUnitter: a time, in seconds.
func (Offset) LagUnit() string { return cdc.LagSeconds }

// IsZero says there is no position.
func (o Offset) IsZero() bool { return o.T.IsZero() }

// Payload implements cdc.Offset: RFC 3339 with nanoseconds, UTC.
func (o Offset) Payload() string { return o.T.UTC().Format(time.RFC3339Nano) }

// String is the full serialised form.
func (o Offset) String() string { return cdc.Format(o) }

// Compare implements cdc.Offset.
func (o Offset) Compare(other cdc.Offset) int {
	p, ok := other.(Offset)
	if !ok {
		panic(fmt.Sprintf("cdc: comparing a snowflake offset with a %s offset", other.Driver()))
	}
	return o.T.Compare(p.T)
}

// Covers implements cdc.Offset.
func (o Offset) Covers(other cdc.Offset) bool { return o.Compare(other) >= 0 }

// Merge implements cdc.Offset.
func (o Offset) Merge(other cdc.Offset) cdc.Offset {
	if o.Compare(other) >= 0 {
		return o
	}
	return other
}

// Sequence implements cdc.Sequenced: nanoseconds since the Unix epoch, which
// grows with the offset and fits a target's 63-bit sequence column until 2262.
func (o Offset) Sequence() int64 {
	if o.T.IsZero() || o.T.Before(time.Unix(0, 0)) {
		return 0
	}
	if o.T.After(time.Unix(0, math.MaxInt64)) {
		return math.MaxInt64
	}
	return o.T.UnixNano()
}

// ParseOffset reads the payload form.
func ParseOffset(s string) (Offset, error) {
	t, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(s))
	if err != nil {
		return Offset{}, cdc.Errorf(cdc.ErrBadOffset,
			"%q is not a Snowflake offset (expected an RFC 3339 timestamp like 2026-11-03T10:15:30.123456789Z)", s)
	}
	return At(t), nil
}

// distance is the seconds from a to b rounded up, so it is 0 exactly when the
// offsets are equal, and 0 when b is not after a.
func distance(a, b Offset) int64 {
	d := b.T.Sub(a.T)
	if d <= 0 {
		return 0
	}
	return int64((d + time.Second - 1) / time.Second)
}

type snowDriver struct{}

func (snowDriver) Name() string { return DriverName }

func (snowDriver) ParseOffset(payload string) (cdc.Offset, error) { return ParseOffset(payload) }

func (snowDriver) Open(cfg cdc.Config) (cdc.Connector, error) { return open(cfg) }

func init() { cdc.Register(snowDriver{}) }
