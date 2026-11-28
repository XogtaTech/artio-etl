// Package mongo is the MongoDB change-data-capture driver: a change stream
// over one collection, a snapshot read at a cluster time the stream then
// resumes from, and positions that are resume tokens.
//
// # Positions
//
// An offset is a Pos: the cluster time (seconds and increment, the BSON
// Timestamp every oplog entry carries) and, once the stream has delivered an
// event, that event's resume token. It serialises as
//
//	mongodb:<seconds>.<increment>/<hex of the token's raw BSON>
//
// with nothing after the slash for a position that is a bare cluster time (the
// end of a snapshot, a Head). The token is kept verbatim, so it is exactly
// what the server gave and what ResumeAfter takes back.
//
// # Ordering
//
// Two positions order by cluster time first. The cluster time of a token is
// read from the front of its `_data`: a KeyString, which MongoDB's own
// resume-token comparison treats as memcmp-ordered, begins with the 0x82
// timestamp type byte and the 8-byte big-endian timestamp. Positions at the
// same cluster time (the events of one multi-document transaction all share
// it) order by the whole `_data` bytes, memcmp, which is the server's order.
// A bare cluster time ranks after every token at that time: it means "all of
// that instant", which is what a snapshot taken at it has.
//
// When a token's `_data` cannot be read (an old-format token, not produced by
// any server this driver supports) the position is refused rather than
// guessed at; ordering is then by cluster time only for the positions that
// parse.
//
// # Snapshot without gap or overlap
//
// See Snapshot in conn.go: a snapshot read at one cluster time, then a change
// stream that starts at the very next increment.
package mongo

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/xogtatech/artio-etl/internal/cdc"
)

// DriverName is the contract's source.driver.
const DriverName = "mongodb"

// Pos is a position in a collection's change stream, and a cdc.Offset.
// It is comparable: its token fields are strings.
type Pos struct {
	T, I uint32
	// tok is the raw BSON of the resume token document, or "" for a bare
	// cluster time; data is the token's decoded `_data` bytes, for ordering.
	tok  string
	data string
}

// ClusterTime is the position's cluster time.
func (p Pos) ClusterTime() bson.Timestamp { return bson.Timestamp{T: p.T, I: p.I} }

// Token is the resume token, nil for a bare cluster time.
func (p Pos) Token() bson.Raw {
	if p.tok == "" {
		return nil
	}
	return bson.Raw(p.tok)
}

// HasToken says the position is an event's resume token.
func (p Pos) HasToken() bool { return p.tok != "" }

// AtTime is a bare cluster-time position.
func AtTime(ts bson.Timestamp) Pos { return Pos{T: ts.T, I: ts.I} }

// FromToken reads a resume token document, as the server returns it in an
// event's `_id` or as a post-batch resume token.
func FromToken(tok bson.Raw) (Pos, error) {
	v, err := tok.LookupErr("_data")
	if err != nil {
		return Pos{}, cdc.Errorf(cdc.ErrBadOffset, "a resume token has no _data")
	}
	var raw []byte
	switch v.Type {
	case bson.TypeString:
		s, _ := v.StringValueOK()
		if raw, err = hex.DecodeString(s); err != nil {
			return Pos{}, cdc.Errorf(cdc.ErrBadOffset, "a resume token's _data is not hex")
		}
	case bson.TypeBinary:
		_, b, _ := v.BinaryOK()
		raw = b
	default:
		return Pos{}, cdc.Errorf(cdc.ErrBadOffset, "a resume token's _data is a %s", v.Type)
	}
	// 0x82 is KeyString's timestamp type byte; the 8 bytes after it are the
	// cluster time, big endian: seconds then increment.
	if len(raw) < 9 || raw[0] != 0x82 {
		return Pos{}, cdc.Errorf(cdc.ErrBadOffset, "a resume token's _data does not begin with a cluster time; this driver reads MongoDB 4.2 and later tokens")
	}
	p := Pos{
		T:    uint32(raw[1])<<24 | uint32(raw[2])<<16 | uint32(raw[3])<<8 | uint32(raw[4]),
		I:    uint32(raw[5])<<24 | uint32(raw[6])<<16 | uint32(raw[7])<<8 | uint32(raw[8]),
		tok:  string(tok),
		data: string(raw),
	}
	return p, nil
}

// Driver implements cdc.Offset.
func (Pos) Driver() string { return DriverName }

// Payload implements cdc.Offset.
func (p Pos) Payload() string {
	return strconv.FormatUint(uint64(p.T), 10) + "." + strconv.FormatUint(uint64(p.I), 10) + "/" + hex.EncodeToString([]byte(p.tok))
}

// String is the full serialised form.
func (p Pos) String() string { return cdc.Format(p) }

// LagUnit implements cdc.LagUnitter: seconds of oplog.
func (Pos) LagUnit() string { return cdc.LagSeconds }

// Sequence implements cdc.Sequenced: the cluster time as one number, seconds
// in the high 32 bits.
func (p Pos) Sequence() int64 { return int64(p.T)<<32 | int64(p.I) }

// Compare implements cdc.Offset.
func (p Pos) Compare(o cdc.Offset) int {
	q, ok := o.(Pos)
	if !ok {
		panic(fmt.Sprintf("cdc: comparing a mongodb offset with a %s offset", o.Driver()))
	}
	switch {
	case p.T != q.T:
		return cmpU(p.T, q.T)
	case p.I != q.I:
		return cmpU(p.I, q.I)
	}
	switch {
	case p.tok == "" && q.tok == "":
		return 0
	case p.tok == "": // a bare time is all of that instant: after any token in it
		return 1
	case q.tok == "":
		return -1
	}
	return bytes.Compare([]byte(p.data), []byte(q.data))
}

func cmpU(a, b uint32) int {
	if a < b {
		return -1
	}
	return 1
}

// Covers implements cdc.Offset.
func (p Pos) Covers(o cdc.Offset) bool { return p.Compare(o) >= 0 }

// Merge implements cdc.Offset.
func (p Pos) Merge(o cdc.Offset) cdc.Offset {
	if p.Compare(o) >= 0 {
		return p
	}
	return o
}

// ParsePos reads the payload form.
func ParsePos(s string) (Pos, error) {
	bad := func() (Pos, error) {
		return Pos{}, cdc.Errorf(cdc.ErrBadOffset, "%q is not a mongodb offset (expected <seconds>.<increment>/<hex token>)", s)
	}
	ts, tokHex, ok := strings.Cut(strings.TrimSpace(s), "/")
	if !ok {
		return bad()
	}
	secs, incs, ok := strings.Cut(ts, ".")
	if !ok {
		return bad()
	}
	t, err1 := strconv.ParseUint(secs, 10, 32)
	i, err2 := strconv.ParseUint(incs, 10, 32)
	if err1 != nil || err2 != nil {
		return bad()
	}
	if tokHex == "" {
		return Pos{T: uint32(t), I: uint32(i)}, nil
	}
	raw, err := hex.DecodeString(tokHex)
	if err != nil {
		return bad()
	}
	p, err := FromToken(bson.Raw(raw))
	if err != nil {
		return bad()
	}
	if p.T != uint32(t) || p.I != uint32(i) {
		return Pos{}, cdc.Errorf(cdc.ErrBadOffset, "%q: the cluster time does not match the token's", s)
	}
	return p, nil
}

type driver struct{}

func (driver) Name() string { return DriverName }

func (driver) ParseOffset(payload string) (cdc.Offset, error) { return ParsePos(payload) }

func (driver) Open(cfg cdc.Config) (cdc.Connector, error) { return open(cfg) }

func init() { cdc.Register(driver{}) }
