// Package oracle is the Oracle change-data-capture driver. It reads the redo
// log through LogMiner, driven entirely with SQL: no Oracle client, no
// GoldenGate, no triggers, no change table. The wire library is go-ora (pure
// Go), the same one the estate's artio-extract uses.
//
// # How a change is read
//
// Oracle 19c removed CONTINUOUS_MINE, so LogMiner does not follow the log by
// itself. The connector polls: each cycle it names the redo logs (online and
// archived) that cover the SCNs it has not read yet (DBMS_LOGMNR.ADD_LOGFILE),
// starts a LogMiner session over that range with the online catalog as its
// dictionary and COMMITTED_DATA_ONLY (so transactions come whole, in commit
// order, and rolled-back ones never do), reads V$LOGMNR_CONTENTS for the one
// table, and ends the session. The values of a change come from SQL_REDO,
// the SQL text LogMiner reconstructs; redo.go parses it.
//
// # Latency
//
// A change is visible no sooner than the commit plus one polling cycle: the
// pollInterval (default 1s) plus what a cycle costs. A cycle costs the
// START_LOGMNR (it reads the redo file that holds the first SCN from its
// start, so with large online logs it is the dominant term and grows with
// the log size, not with the change volume) plus the read of the changes. The
// engine's latency metrics start at the commit time, so they include all of
// it; docs/CDC.md has the measured split.
//
// # Offsets
//
// The offset is the SCN of the last transaction handed over (its commit SCN),
// "oracle:<scn>". A transaction can have started long before it committed,
// and LogMiner only returns the changes it reads, so a stream that restarts
// at a commit SCN would miss the early statements of a transaction that was
// open across the restart. When one is, the offset also carries the lowest
// SCN the next cycle must read from, "oracle:<commit>@<floor>"; Covers and
// Compare look at the commit SCN alone.
package oracle

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/xogtatech/artio-etl/internal/cdc"
)

// DriverName is the contract's source.driver.
const DriverName = "oracle"

// OptPDB is the option that names the pluggable database holding the table,
// for a connection made to CDB$ROOT. (The core's Opt* constants are the other
// drivers'; this one is private to this driver and the runner's mapping.)
const OptPDB = "pdb"

// SCN is an Oracle system change number as a cdc.Offset.
type SCN struct {
	// Commit is the commit SCN of the last transaction handed over: every
	// transaction that committed at or below it has been.
	Commit uint64
	// Floor, when non-zero and below Commit, is the lowest SCN a resumed
	// stream must start mining at, because a transaction that had begun by
	// then had not committed.
	Floor uint64
}

// mk builds an SCN, dropping a floor that says nothing.
func mk(commit, floor uint64) SCN {
	if floor >= commit {
		floor = 0
	}
	return SCN{Commit: commit, Floor: floor}
}

// From is the SCN a resumed stream starts reading at.
func (s SCN) From() uint64 {
	if s.Floor != 0 && s.Floor < s.Commit {
		return s.Floor
	}
	return s.Commit
}

// Driver implements cdc.Offset.
func (SCN) Driver() string { return DriverName }

// LagUnit implements cdc.LagUnitter: a difference of two SCNs counts SCNs,
// which Oracle advances once per commit (and on its own clock); it is an
// order, not a size.
func (SCN) LagUnit() string { return "scn" }

// Payload implements cdc.Offset.
func (s SCN) Payload() string {
	if s.Floor != 0 && s.Floor < s.Commit {
		return strconv.FormatUint(s.Commit, 10) + "@" + strconv.FormatUint(s.Floor, 10)
	}
	return strconv.FormatUint(s.Commit, 10)
}

// String is the full serialised form.
func (s SCN) String() string { return cdc.Format(s) }

// Compare implements cdc.Offset: by commit SCN.
func (s SCN) Compare(o cdc.Offset) int {
	t, ok := o.(SCN)
	if !ok {
		panic(fmt.Sprintf("cdc: comparing an oracle offset with a %s offset", o.Driver()))
	}
	switch {
	case s.Commit < t.Commit:
		return -1
	case s.Commit > t.Commit:
		return 1
	}
	return 0
}

// Covers implements cdc.Offset.
func (s SCN) Covers(o cdc.Offset) bool { return s.Compare(o) >= 0 }

// Merge implements cdc.Offset: the later commit, and on a tie the lower floor.
func (s SCN) Merge(o cdc.Offset) cdc.Offset {
	t := o.(SCN)
	switch c := s.Compare(t); {
	case c > 0:
		return s
	case c < 0:
		return t
	}
	return mk(s.Commit, minFloor(s, t))
}

func minFloor(a, b SCN) uint64 {
	fa, fb := a.From(), b.From()
	return min(fa, fb)
}

// Sequence implements cdc.Sequenced. An SCN fits 48 bits, so it is the
// target's sequence number as it is: ordered across keys.
func (s SCN) Sequence() int64 {
	if s.Commit > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(s.Commit)
}

// ParseSCN reads the payload form: digits, optionally @ and more digits.
func ParseSCN(text string) (SCN, error) {
	t := strings.TrimSpace(text)
	bad := cdc.Errorf(cdc.ErrBadOffset, "%q is not an Oracle SCN (expected digits, like 2149537, optionally followed by @ and the floor SCN)", text)
	c, f, hasFloor := strings.Cut(t, "@")
	// Oracle binds an SCN as a signed NUMBER, and a real one is far below
	// 2^63; ParseUint at 63 bits refuses a larger one rather than letting it
	// wrap negative when it is bound into a query.
	commit, err := strconv.ParseUint(c, 10, 63)
	if err != nil || commit == 0 {
		return SCN{}, bad
	}
	var floor uint64
	if hasFloor {
		if floor, err = strconv.ParseUint(f, 10, 63); err != nil {
			return SCN{}, bad
		}
	}
	return mk(commit, floor), nil
}

type driver struct{}

func (driver) Name() string { return DriverName }

func (driver) ParseOffset(payload string) (cdc.Offset, error) { return ParseSCN(payload) }

func (driver) Open(cfg cdc.Config) (cdc.Connector, error) { return open(cfg) }

// StartOffset implements cdc.StartParser: startAt.lsn names an SCN.
func (driver) StartOffset(o cdc.Options) (cdc.Offset, error) {
	v := o.Get(cdc.OptStartLSN)
	if v == "" {
		return nil, nil
	}
	return ParseSCN(strings.TrimPrefix(v, DriverName+":"))
}

func init() { cdc.Register(driver{}) }
