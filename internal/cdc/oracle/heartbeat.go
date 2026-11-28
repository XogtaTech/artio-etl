package oracle

import (
	"strings"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
)

// OptHeartbeat is the option that sets how often an idle stream commits its
// position.
const OptHeartbeat = "heartbeatInterval"

const (
	// defaultHeartbeat is how often a stream with nothing to read still
	// commits the SCN it has mined to.
	defaultHeartbeat = time.Minute
	minHeartbeat     = time.Second
)

// heartbeatInterval reads the option: a duration of at least a second, "0" to
// switch the heartbeat off, a minute when not given.
func heartbeatInterval(o cdc.Options) (time.Duration, error) {
	switch strings.TrimSpace(o.Get(OptHeartbeat)) {
	case "0", "0s":
		return 0, nil
	}
	return o.Duration(DriverName, OptHeartbeat, defaultHeartbeat, minHeartbeat)
}

// The problem it solves. A stream's committed offset moves only when a
// transaction on its table commits, and the offset is where a restart mines
// from. A table nobody writes leaves the offset at its last commit while the
// database goes on archiving redo, and once the archived logs that hold that
// SCN are deleted (the retention a DBA keeps is hours or days) the stream
// cannot resume: CDC_POSITION_UNAVAILABLE on a stream that lost nothing. The
// heartbeat commits the SCN the idle cycles have already mined to, so the
// position keeps up with the log.

// beatInput is what the decision looks at.
type beatInput struct {
	// Got is how many changes the cycle found for the table.
	Got int
	// Pending says the batcher holds changes not yet handed over.
	Pending bool
	// Oldest is the START_SCN of the oldest transaction open on the table, 0
	// for none (headInfo.oldest).
	Oldest uint64
	// End is the cycle's end SCN, and Next the floor the next cycle starts at.
	End, Next uint64
	// Delivered is the highest commit SCN handed over (or in the batcher).
	Delivered uint64
	// Since is the time since the stream last committed anything.
	Since time.Duration
	// Interval is the heartbeat interval, 0 for none.
	Interval time.Duration
}

// idleBeat says whether this cycle should commit its position, and which. It
// does when the interval has passed since the last commit and the cycle was
// idle: nothing found, nothing waiting to be delivered, and no transaction
// open that began at or before the position (such a transaction pins the floor
// below it, and committing past its statements is exactly what the floor
// exists to prevent). The offset is the cycle's end SCN with the floor the
// cycle computed, so a transaction that began after the position and is still
// open keeps its floor: the offset is what the next batch's would be.
func idleBeat(in beatInput) (SCN, bool) {
	switch {
	case in.Interval <= 0, in.Got > 0, in.Pending:
		return SCN{}, false
	case in.Since < in.Interval:
		return SCN{}, false
	case in.End <= in.Delivered:
		return SCN{}, false // the position is already there
	case in.Oldest != 0 && in.Oldest <= in.Delivered:
		return SCN{}, false // a transaction older than the position is open
	}
	return mk(in.End, in.Next), true
}
