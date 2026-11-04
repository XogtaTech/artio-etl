// Package mysql is the MySQL change-data-capture driver: the binary log read
// as a replica reads it (COM_BINLOG_DUMP_GTID), a snapshot taken inside a
// consistent-snapshot transaction at a known GTID set, and row events decoded
// into the engine's changes.
//
// # Offsets
//
// The offset is the executed GTID set: every transaction the consumer holds,
// serialised as MySQL writes @@gtid_executed ("uuid:1-100:102,uuid2:1-5"), so
// an offset in a table property is one an operator can paste into
// START REPLICA ... or SELECT GTID_SUBSET(...). A set has no total order, only
// containment, which is what Covers (subset) and Merge (union) express.
//
// When the server runs with gtid_mode=OFF the offset is a binary log file and
// position ("file:mysql-bin.000003:157"). That is a weaker guarantee and is
// documented as such on FilePos.
package mysql

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/xogtatech/snook-etl/internal/cdc"
)

// DriverName is the contract's source.driver.
const DriverName = "mysql"

type interval struct{ lo, hi int64 } // inclusive

// GTIDSet is a set of transaction identifiers: for each server UUID, the
// sequence numbers it holds. Treat a set that has been handed out as
// immutable; Clone before Add.
type GTIDSet struct {
	m map[string][]interval // uuid (lower case) -> sorted, merged intervals
}

// NewGTIDSet is the empty set.
func NewGTIDSet() *GTIDSet { return &GTIDSet{m: map[string][]interval{}} }

// ParseGTIDSet reads MySQL's text form. Whitespace (MySQL breaks the text after
// each comma) is ignored. The empty string and "none" are the empty set.
func ParseGTIDSet(s string) (*GTIDSet, error) {
	s = strings.Map(func(r rune) rune {
		if r == ' ' || r == '\n' || r == '\r' || r == '\t' {
			return -1
		}
		return r
	}, s)
	g := NewGTIDSet()
	if s == "" || s == "none" {
		return g, nil
	}
	bad := func(why string) error {
		return cdc.Errorf(cdc.ErrBadOffset, "%q is not a GTID set (%s); expected like 3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5:7", s, why)
	}
	for _, part := range strings.Split(s, ",") {
		fields := strings.Split(part, ":")
		if len(fields) < 2 {
			return nil, bad("a UUID needs at least one interval")
		}
		uuid := strings.ToLower(fields[0])
		if !validUUID(uuid) {
			return nil, bad(fmt.Sprintf("%q is not a UUID", fields[0]))
		}
		for _, iv := range fields[1:] {
			lo, hi, ok := strings.Cut(iv, "-")
			a, err := strconv.ParseInt(lo, 10, 64)
			if err != nil || a < 1 {
				return nil, bad(fmt.Sprintf("%q is not an interval", iv))
			}
			b := a
			if ok {
				if b, err = strconv.ParseInt(hi, 10, 64); err != nil || b < a {
					return nil, bad(fmt.Sprintf("%q is not an interval", iv))
				}
			}
			g.m[uuid] = append(g.m[uuid], interval{a, b})
		}
	}
	for u := range g.m {
		g.m[u] = normalise(g.m[u])
	}
	return g, nil
}

func validUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i, r := range s {
		switch {
		case i == 8 || i == 13 || i == 18 || i == 23:
			if r != '-' {
				return false
			}
		case (r >= '0' && r <= '9') || (r >= 'a' && r <= 'f'):
		default:
			return false
		}
	}
	return true
}

// normalise sorts intervals and merges those that overlap or touch.
func normalise(iv []interval) []interval {
	sort.Slice(iv, func(i, j int) bool { return iv[i].lo < iv[j].lo })
	out := iv[:0]
	for _, x := range iv {
		if n := len(out); n > 0 && x.lo <= out[n-1].hi+1 {
			if x.hi > out[n-1].hi {
				out[n-1].hi = x.hi
			}
			continue
		}
		out = append(out, x)
	}
	return out
}

// Clone copies the set.
func (g *GTIDSet) Clone() *GTIDSet {
	c := &GTIDSet{m: make(map[string][]interval, len(g.m))}
	for u, iv := range g.m {
		c.m[u] = append([]interval(nil), iv...)
	}
	return c
}

// Add puts one transaction in the set.
func (g *GTIDSet) Add(uuid string, gno int64) {
	uuid = strings.ToLower(uuid)
	iv := g.m[uuid]
	// Appending the next number is the common case and stays O(1).
	if n := len(iv); n > 0 && gno == iv[n-1].hi+1 {
		iv[n-1].hi = gno
		return
	}
	g.m[uuid] = normalise(append(iv, interval{gno, gno}))
}

// Contains says the transaction is in the set.
func (g *GTIDSet) Contains(uuid string, gno int64) bool {
	iv := g.m[strings.ToLower(uuid)]
	i := sort.Search(len(iv), func(i int) bool { return iv[i].hi >= gno })
	return i < len(iv) && iv[i].lo <= gno
}

// Count is how many transactions the set holds. It only grows as transactions
// are added, which is what makes it usable as an ordered sequence number along
// one stream.
func (g *GTIDSet) Count() int64 {
	var n int64
	for _, iv := range g.m {
		for _, x := range iv {
			n += x.hi - x.lo + 1
		}
	}
	return n
}

// Empty says no transaction is in the set.
func (g *GTIDSet) Empty() bool { return g.Count() == 0 }

// Subset says every transaction of g is in o.
func (g *GTIDSet) Subset(o *GTIDSet) bool {
	for u, iv := range g.m {
		have := o.m[u]
		for _, x := range iv {
			i := sort.Search(len(have), func(i int) bool { return have[i].hi >= x.hi })
			// Merged intervals: x is inside o iff one interval holds all of it.
			if i == len(have) || have[i].lo > x.lo {
				return false
			}
		}
	}
	return true
}

// Union is the set holding the transactions of either.
func (g *GTIDSet) Union(o *GTIDSet) *GTIDSet {
	c := g.Clone()
	for u, iv := range o.m {
		c.m[u] = normalise(append(c.m[u], iv...))
	}
	return c
}

// Minus is g without the transactions of o.
func (g *GTIDSet) Minus(o *GTIDSet) *GTIDSet {
	c := NewGTIDSet()
	for u, iv := range g.m {
		cur := append([]interval(nil), iv...)
		for _, cut := range o.m[u] {
			var next []interval
			for _, x := range cur {
				if cut.hi < x.lo || cut.lo > x.hi {
					next = append(next, x)
					continue
				}
				if x.lo < cut.lo {
					next = append(next, interval{x.lo, cut.lo - 1})
				}
				if x.hi > cut.hi {
					next = append(next, interval{cut.hi + 1, x.hi})
				}
			}
			cur = next
		}
		if len(cur) > 0 {
			c.m[u] = cur
		}
	}
	return c
}

// Equal says the sets hold the same transactions.
func (g *GTIDSet) Equal(o *GTIDSet) bool { return g.Subset(o) && o.Subset(g) }

// String is the canonical text: UUIDs in order, intervals sorted and merged,
// a single number written without a range. The empty set is "none".
func (g *GTIDSet) String() string {
	if g.Empty() {
		return "none"
	}
	uuids := make([]string, 0, len(g.m))
	for u, iv := range g.m {
		if len(iv) > 0 {
			uuids = append(uuids, u)
		}
	}
	sort.Strings(uuids)
	var b strings.Builder
	for i, u := range uuids {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(u)
		for _, x := range g.m[u] {
			b.WriteByte(':')
			b.WriteString(strconv.FormatInt(x.lo, 10))
			if x.hi != x.lo {
				b.WriteByte('-')
				b.WriteString(strconv.FormatInt(x.hi, 10))
			}
		}
	}
	return b.String()
}

// Driver implements cdc.Offset.
func (*GTIDSet) Driver() string { return DriverName }

// Payload implements cdc.Offset.
func (g *GTIDSet) Payload() string { return g.String() }

// LagUnit implements cdc.LagUnitter: transactions.
func (*GTIDSet) LagUnit() string { return cdc.LagTransactions }

// Sequence implements cdc.Sequenced: the number of transactions in the set,
// which rises with every transaction along a stream.
func (g *GTIDSet) Sequence() int64 { return g.Count() }

// Compare implements cdc.Offset. Sets are ordered by containment; two sets
// neither of which holds the other (a stream that forked, or two servers) are
// ordered by size and then by text, so the answer is stable but means nothing.
func (g *GTIDSet) Compare(o cdc.Offset) int {
	switch x := o.(type) {
	case *GTIDSet:
		a, b := g.Subset(x), x.Subset(g)
		switch {
		case a && b:
			return 0
		case a:
			return -1
		case b:
			return 1
		}
		if c := g.Count() - x.Count(); c != 0 {
			if c < 0 {
				return -1
			}
			return 1
		}
		return strings.Compare(g.String(), x.String())
	case FilePos:
		return -1
	}
	return -1
}

// Covers implements cdc.Offset: g holds every transaction o holds.
func (g *GTIDSet) Covers(o cdc.Offset) bool {
	x, ok := o.(*GTIDSet)
	return ok && x.Subset(g)
}

// Merge implements cdc.Offset: the union.
func (g *GTIDSet) Merge(o cdc.Offset) cdc.Offset {
	if x, ok := o.(*GTIDSet); ok {
		return g.Union(x)
	}
	return g
}

// FilePos is a binary log file and position: the offset when the server has no
// GTIDs. It names a place in one server's log files, so unlike a GTID set it
// does not survive a failover to another server (whose files and positions
// differ), a RESET BINARY LOGS, or restoring from a backup; and a position in
// the middle of a transaction cannot be told from one at its end, so the driver
// only ever reports the position after a commit. With it the exactly-once
// guarantee holds against one server's retained logs and nothing else.
// Serialised "file:<name>:<position>".
type FilePos struct {
	File string
	Pos  uint32
}

// Driver implements cdc.Offset.
func (FilePos) Driver() string { return DriverName }

// Payload implements cdc.Offset.
func (p FilePos) Payload() string {
	return "file:" + p.File + ":" + strconv.FormatUint(uint64(p.Pos), 10)
}

// fileNumber is the numeric suffix of a binary log name (mysql-bin.000003 is 3).
func fileNumber(name string) int64 {
	i := strings.LastIndexByte(name, '.')
	n, err := strconv.ParseInt(name[i+1:], 10, 64)
	if err != nil {
		return 0
	}
	return n
}

// LagUnit implements cdc.LagUnitter: bytes of binary log.
func (FilePos) LagUnit() string { return cdc.LagBytes }

// Sequence implements cdc.Sequenced: file number and position, as one number
// that rises along the log.
func (p FilePos) Sequence() int64 { return fileNumber(p.File)<<32 | int64(p.Pos) }

// Compare implements cdc.Offset.
func (p FilePos) Compare(o cdc.Offset) int {
	x, ok := o.(FilePos)
	if !ok {
		return 1
	}
	a, b := p.Sequence(), x.Sequence()
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// Covers implements cdc.Offset.
func (p FilePos) Covers(o cdc.Offset) bool { x, ok := o.(FilePos); return ok && p.Compare(x) >= 0 }

// Merge implements cdc.Offset.
func (p FilePos) Merge(o cdc.Offset) cdc.Offset {
	if x, ok := o.(FilePos); ok && x.Compare(p) > 0 {
		return x
	}
	return p
}

// ParseFilePos reads "file:<name>:<position>" (the "file:" is what tells it
// from a GTID set, which starts with a UUID).
func ParseFilePos(s string) (FilePos, error) {
	rest, ok := strings.CutPrefix(s, "file:")
	i := strings.LastIndexByte(rest, ':')
	if !ok || i <= 0 {
		return FilePos{}, cdc.Errorf(cdc.ErrBadOffset, "%q is not a binlog position; expected like file:mysql-bin.000003:157", s)
	}
	n, err := strconv.ParseUint(rest[i+1:], 10, 32)
	if err != nil || n < 4 {
		return FilePos{}, cdc.Errorf(cdc.ErrBadOffset, "%q is not a binlog position: %q is not a position in a log file", s, rest[i+1:])
	}
	return FilePos{File: rest[:i], Pos: uint32(n)}, nil
}

// ParseOffset reads either form.
func ParseOffset(payload string) (cdc.Offset, error) {
	payload = strings.TrimSpace(payload)
	if strings.HasPrefix(payload, "file:") {
		return ParseFilePos(payload)
	}
	return ParseGTIDSet(payload)
}

type driver struct{}

func (driver) Name() string { return DriverName }

func (driver) ParseOffset(payload string) (cdc.Offset, error) { return ParseOffset(payload) }

// StartOffset implements cdc.StartParser: startAt names a GTID set, or a
// binlog file:position for a server without GTIDs, or an offset in the
// driver's own text.
func (driver) StartOffset(o cdc.Options) (cdc.Offset, error) {
	switch {
	case o.Has(cdc.OptStartGTID):
		return ParseOffset(o.Get(cdc.OptStartGTID))
	case o.Has(cdc.OptStartBinlog):
		return ParseOffset("file:" + o.Get(cdc.OptStartBinlog))
	case o.Has(cdc.OptStartLSN):
		return ParseOffset(o.Get(cdc.OptStartLSN))
	}
	return nil, nil
}

func (driver) Open(cfg cdc.Config) (cdc.Connector, error) { return open(cfg) }

func init() { cdc.Register(driver{}) }
