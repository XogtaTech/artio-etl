package kafka

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/xogtatech/artio-etl/internal/cdc"
)

// Driver is the name the contract's `driver` field carries.
const Driver = "kafka"

// Vec is a Kafka offset: for each partition the NEXT offset to read, which is
// one past the last record applied. A partition that is absent has not been
// read yet and reads as 0 in every comparison, which is also where a fresh
// partition of a topic starts.
//
// It is a value: methods never modify the receiver.
//
// Payload form. A JSON array of per-partition entries, the same shape the
// estate's existing Kafka extract writes as its watermark (artio-extract's
// kafka.offsets, value `[{"partition":0,"first":0,"last":100}]`), so
// artio-load's watermark stays readable by the tooling that reads that one:
//
//	[{"partition":0,"last":1200},{"partition":1,"last":1187},{"partition":2,"last":1204}]
//
// "last" is exclusive, as in the extract: the next offset. A "first" member,
// which the extract writes, is accepted and ignored.
type Vec struct {
	parts []int32
	next  []int64
	// src is a note on where a single record came from (a Debezium source
	// position such as "lsn=123;txId=4"), carried by the per-change position
	// and absent from a batch's offset. It takes no part in comparison.
	src string
}

// NewVec builds an offset from a partition -> next offset map.
func NewVec(m map[int32]int64) Vec {
	v := Vec{parts: make([]int32, 0, len(m)), next: make([]int64, 0, len(m))}
	for p := range m {
		v.parts = append(v.parts, p)
	}
	sort.Slice(v.parts, func(i, j int) bool { return v.parts[i] < v.parts[j] })
	for _, p := range v.parts {
		v.next = append(v.next, m[p])
	}
	return v
}

// Map is the offset as a map. The result is a copy.
func (v Vec) Map() map[int32]int64 {
	m := make(map[int32]int64, len(v.parts))
	for i, p := range v.parts {
		m[p] = v.next[i]
	}
	return m
}

// Partitions lists the partitions the offset names, ascending.
func (v Vec) Partitions() []int32 { return append([]int32(nil), v.parts...) }

// Next is the next offset of a partition and whether the offset names it.
func (v Vec) Next(p int32) (int64, bool) {
	i := sort.Search(len(v.parts), func(i int) bool { return v.parts[i] >= p })
	if i < len(v.parts) && v.parts[i] == p {
		return v.next[i], true
	}
	return 0, false
}

// Driver implements cdc.Offset.
func (Vec) Driver() string { return Driver }

type wireEntry struct {
	Partition int32  `json:"partition"`
	First     *int64 `json:"first,omitempty"`
	Last      int64  `json:"last"`
}

// Payload implements cdc.Offset.
func (v Vec) Payload() string {
	var b strings.Builder
	b.WriteByte('[')
	for i, p := range v.parts {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `{"partition":%d,"last":%d}`, p, v.next[i])
	}
	b.WriteByte(']')
	return b.String()
}

// String is the formatted offset with the record's source note, for logs.
func (v Vec) String() string {
	s := cdc.Format(v)
	if v.src != "" {
		s += " (" + v.src + ")"
	}
	return s
}

// Source is the note of where the record came from, if it has one.
func (v Vec) Source() string { return v.src }

// ParseVec reads a payload written by Payload.
func ParseVec(payload string) (Vec, error) {
	var entries []wireEntry
	dec := json.NewDecoder(strings.NewReader(payload))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&entries); err != nil {
		return Vec{}, cdc.Errorf(cdc.ErrBadOffset,
			"%q is not a kafka offset; it is a JSON array of {\"partition\":n,\"last\":next} entries: %v", payload, err)
	}
	if dec.More() {
		return Vec{}, cdc.Errorf(cdc.ErrBadOffset, "%q has text after the array", payload)
	}
	m := make(map[int32]int64, len(entries))
	for _, e := range entries {
		if e.Partition < 0 || e.Last < 0 {
			return Vec{}, cdc.Errorf(cdc.ErrBadOffset, "%q has a negative partition or offset", payload)
		}
		if _, dup := m[e.Partition]; dup {
			return Vec{}, cdc.Errorf(cdc.ErrBadOffset, "%q names partition %d twice", payload, e.Partition)
		}
		m[e.Partition] = e.Last
	}
	return NewVec(m), nil
}

func asVec(o cdc.Offset) (Vec, bool) {
	switch t := o.(type) {
	case Vec:
		return t, true
	case *Vec:
		if t != nil {
			return *t, true
		}
	}
	return Vec{}, false
}

// Compare implements cdc.Offset. A vector has no total order: when one offset
// covers the other the answer is exact, and for two that each lead in some
// partition it falls back to comparing how many records each has consumed, so
// that sorting is at least stable. Callers that mean "has this reached that"
// use Covers.
func (v Vec) Compare(other cdc.Offset) int {
	o, ok := asVec(other)
	if !ok {
		return 0
	}
	a, b := v.Covers(o), o.Covers(v)
	switch {
	case a && b:
		return 0
	case a:
		return 1
	case b:
		return -1
	}
	switch ta, tb := v.total(), o.total(); {
	case ta < tb:
		return -1
	case ta > tb:
		return 1
	}
	return 0
}

func (v Vec) total() (n int64) {
	for _, x := range v.next {
		n += x
	}
	return n
}

// Covers implements cdc.Offset: every partition of other is at least as far
// along here.
func (v Vec) Covers(other cdc.Offset) bool {
	o, ok := asVec(other)
	if !ok {
		return false
	}
	for i, p := range o.parts {
		have, _ := v.Next(p)
		if have < o.next[i] {
			return false
		}
	}
	return true
}

// Merge implements cdc.Offset: the per-partition maximum.
func (v Vec) Merge(other cdc.Offset) cdc.Offset {
	o, ok := asVec(other)
	if !ok {
		return v
	}
	m := v.Map()
	for i, p := range o.parts {
		if cur, has := m[p]; !has || o.next[i] > cur {
			m[p] = o.next[i]
		}
	}
	return NewVec(m)
}

// LagUnit implements cdc.LagUnitter: records, summed over partitions.
func (Vec) LagUnit() string { return cdc.LagRecords }

// Sequence reduces the offset to one number so the target's sequence column
// has something to hold. For the single-record position a change carries it is
// that record's offset in its partition, which is strictly increasing for the
// changes of one key (one key lives in one partition). For a batch's vector it
// is the largest component; no engine decision rests on it.
func (v Vec) Sequence() int64 {
	var m int64
	for _, x := range v.next {
		if x > m {
			m = x
		}
	}
	return m
}

// recordPos is the position of one record: after it, the partition's next
// offset is offset+1.
func recordPos(partition int32, offset int64, src string) Vec {
	return Vec{parts: []int32{partition}, next: []int64{offset}, src: src}
}

// distance is the number of records between two vectors, where to is ahead.
func distance(from, to Vec) int64 {
	var n int64
	for i, p := range to.parts {
		have, _ := from.Next(p)
		if d := to.next[i] - have; d > 0 {
			n += d
		}
	}
	return n
}

var _ cdc.Offset = Vec{}
var _ cdc.Sequenced = Vec{}
