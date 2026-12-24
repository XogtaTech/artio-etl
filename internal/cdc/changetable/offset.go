package changetable

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"math"
	"math/big"
	"regexp"
	"strings"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
)

// LagRows is the unit the lag of a numeric or binary sequence counts: change
// rows past the offset. A timestamp sequence counts cdc.LagSeconds.
const LagRows = "rows"

// kind is how a sequence column compares, chosen once from its column type.
type kind uint8

const (
	kindNum  kind = iota + 1 // an integer, or a numeric with scale 0
	kindTime                 // a timestamp
	kindBin                  // binary: DB2's IBMSNAP_COMMITSEQ, compared as an unsigned big-endian number
)

func (k kind) String() string {
	switch k {
	case kindNum:
		return "an integer"
	case kindTime:
		return "a timestamp"
	case kindBin:
		return "binary"
	}
	return "unknown"
}

// Offset is a position in a change table: the value of its sequence column,
// carried as the opaque text "changetable:<seq>". The text names its own
// comparator: digits (an integer, possibly negative), 0x and hex digits
// (binary, compared as an unsigned big-endian number, so shorter is smaller
// only when it is numerically smaller after padding on the left), or an RFC
// 3339 timestamp. The comparator the column needs is chosen at startup from
// the column's type, and an offset of another kind than the column's is
// refused as CDC_BAD_OFFSET.
type Offset struct {
	k   kind
	num *big.Int
	tm  time.Time
	bin []byte
	// legacy says a time was read from text that ends in Z, the form versions
	// before v1.7.5 wrote. They read a MySQL TIMESTAMP as the server's wall
	// clock and called that UTC, so there it is not the instant it says; see
	// conn.Rebase.
	legacy bool
}

// timeLayout is how a time offset is written: an instant in UTC. The offset is
// spelled +00:00 and not Z to tell it from the legacy form.
const timeLayout = "2006-01-02T15:04:05.999999999-07:00"

var (
	digits = regexp.MustCompile(`^-?[0-9]+$`)
	// The floor of each kind: the offset of a change table with no row yet,
	// before which nothing exists.
	floorNum  = "-9223372036854775808"
	floorTime = "1000-01-01T00:00:00Z"
	floorBin  = "0x"
)

// ParseOffset reads the payload of an offset.
func ParseOffset(s string) (Offset, error) {
	t := strings.TrimSpace(s)
	switch {
	case strings.HasPrefix(t, "0x") || strings.HasPrefix(t, "0X"):
		b, err := hex.DecodeString(t[2:])
		if err != nil {
			break
		}
		return Offset{k: kindBin, bin: b}, nil
	case digits.MatchString(t):
		n, ok := new(big.Int).SetString(t, 10)
		if !ok {
			break
		}
		return Offset{k: kindNum, num: n}, nil
	default:
		if tm, err := time.Parse(time.RFC3339Nano, t); err == nil {
			return Offset{k: kindTime, tm: tm.UTC(), legacy: strings.HasSuffix(t, "Z")}, nil
		}
	}
	return Offset{}, cdc.Errorf(cdc.ErrBadOffset,
		"%q is not a changetable offset; it is the sequence column's value: an integer, 0x and hex digits, or an RFC 3339 timestamp", s)
}

func numOffset(n *big.Int) Offset { return Offset{k: kindNum, num: n} }

func floorOf(k kind) Offset {
	var text string
	switch k {
	case kindNum:
		text = floorNum
	case kindTime:
		text = floorTime
	default:
		text = floorBin
	}
	o, _ := ParseOffset(text)
	return o
}

// Driver implements cdc.Offset.
func (Offset) Driver() string { return DriverName }

// Payload implements cdc.Offset: the sequence value as text.
func (o Offset) Payload() string {
	switch o.k {
	case kindNum:
		return o.num.String()
	case kindTime:
		return o.tm.UTC().Format(timeLayout)
	case kindBin:
		return "0x" + strings.ToUpper(hex.EncodeToString(o.bin))
	}
	return ""
}

// String is the full serialised form.
func (o Offset) String() string { return cdc.Format(o) }

// IsZero says the offset is the zero value (no position).
func (o Offset) IsZero() bool { return o.k == 0 }

// LagUnit implements cdc.LagUnitter.
func (o Offset) LagUnit() string {
	if o.k == kindTime {
		return cdc.LagSeconds
	}
	return LagRows
}

// cmpBin compares binary values as unsigned big-endian numbers: the zero
// bytes in front do not count, as DB2 compares a CHAR FOR BIT DATA of one
// width with another's.
func cmpBin(a, b []byte) int {
	a, b = bytes.TrimLeft(a, "\x00"), bytes.TrimLeft(b, "\x00")
	if len(a) != len(b) {
		if len(a) < len(b) {
			return -1
		}
		return 1
	}
	return bytes.Compare(a, b)
}

// Compare implements cdc.Offset. Offsets of different kinds order by kind;
// the connector never mixes them.
func (o Offset) Compare(other cdc.Offset) int {
	p, ok := other.(Offset)
	if !ok {
		panic(fmt.Sprintf("cdc: comparing a changetable offset with a %s offset", other.Driver()))
	}
	if o.k != p.k {
		return int(o.k) - int(p.k)
	}
	switch o.k {
	case kindNum:
		return o.num.Cmp(p.num)
	case kindTime:
		return o.tm.Compare(p.tm)
	}
	return cmpBin(o.bin, p.bin)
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

// Sequence implements cdc.Sequenced: an integer is itself (clamped to the
// non-negative int64s), a timestamp is its microseconds since the epoch, and a
// binary value is its leading 63 bits. All are monotonic in the offset, which
// is all a target's sequence column needs.
func (o Offset) Sequence() int64 {
	switch o.k {
	case kindNum:
		switch {
		case o.num.Sign() < 0:
			return 0
		case !o.num.IsInt64():
			return math.MaxInt64
		}
		return o.num.Int64()
	case kindTime:
		if us := o.tm.UnixMicro(); us > 0 {
			return us
		}
		return 0
	case kindBin:
		b := bytes.TrimLeft(o.bin, "\x00")
		var v uint64
		if len(b) > 8 {
			v = ^uint64(0)
		} else {
			for _, c := range b {
				v = v<<8 | uint64(c)
			}
		}
		return int64(v >> 1)
	}
	return 0
}

// next is the smallest offset above o for a numeric sequence.
func (o Offset) next() Offset { return numOffset(new(big.Int).Add(o.num, big.NewInt(1))) }

// bind is the offset as a query parameter.
func (o Offset) bind() any {
	switch o.k {
	case kindNum:
		if o.num.IsInt64() {
			return o.num.Int64()
		}
		return o.num.String()
	case kindTime:
		return o.tm
	}
	if o.bin == nil {
		return []byte{}
	}
	return o.bin
}

// offsetOf reads a sequence column's value as the driver returned it.
func offsetOf(k kind, raw any) (Offset, error) {
	bad := func() (Offset, error) {
		return Offset{}, cdc.Errorf(cdc.ErrBadValue, "a sequence value of type %T does not read as %s", raw, k)
	}
	switch k {
	case kindNum:
		switch v := raw.(type) {
		case int64:
			return numOffset(big.NewInt(v)), nil
		case int32:
			return numOffset(big.NewInt(int64(v))), nil
		case int16:
			return numOffset(big.NewInt(int64(v))), nil
		case uint64:
			return numOffset(new(big.Int).SetUint64(v)), nil
		case float64:
			if v == math.Trunc(v) && math.Abs(v) < 1<<53 {
				return numOffset(big.NewInt(int64(v))), nil
			}
		case string:
			return numText(v)
		case []byte:
			return numText(string(v))
		}
	case kindTime:
		switch v := raw.(type) {
		case time.Time:
			return Offset{k: kindTime, tm: v.UTC()}, nil
		case string:
			return timeText(v)
		case []byte:
			return timeText(string(v))
		}
	case kindBin:
		switch v := raw.(type) {
		case []byte:
			return Offset{k: kindBin, bin: append([]byte(nil), v...)}, nil
		case string:
			return Offset{k: kindBin, bin: []byte(v)}, nil
		}
	}
	return bad()
}

func numText(s string) (Offset, error) {
	t := strings.TrimSpace(s)
	if i := strings.IndexByte(t, '.'); i >= 0 {
		if strings.Trim(t[i+1:], "0") != "" {
			return Offset{}, cdc.Errorf(cdc.ErrBadValue, "the sequence value %q is not a whole number", t)
		}
		t = t[:i]
	}
	n, ok := new(big.Int).SetString(t, 10)
	if !ok {
		return Offset{}, cdc.Errorf(cdc.ErrBadValue, "the sequence value %q is not a whole number", s)
	}
	return numOffset(n), nil
}

func timeText(s string) (Offset, error) {
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02 15:04:05.999999999", "2006-01-02 15:04:05"} {
		if tm, err := time.Parse(layout, strings.TrimSpace(s)); err == nil {
			return Offset{k: kindTime, tm: tm.UTC()}, nil
		}
	}
	return Offset{}, cdc.Errorf(cdc.ErrBadValue, "the sequence value %q is not a timestamp", s)
}

// seqKindOf is the comparator for a sequence column of a database type.
func seqKindOf(column, typeName string, scale int64, hasScale bool) (kind, error) {
	t := strings.ToUpper(typeName)
	switch {
	case strings.Contains(t, "TIMESTAMP") || strings.Contains(t, "DATETIME") || t == "DATE":
		return kindTime, nil
	case strings.Contains(t, "BYTEA") || strings.Contains(t, "BINARY") || strings.Contains(t, "BLOB") || t == "RAW" || strings.Contains(t, "FOR BIT DATA"):
		return kindBin, nil
	case strings.Contains(t, "NUMERIC") || strings.Contains(t, "DECIMAL") || strings.Contains(t, "NUMBER"):
		if hasScale && scale == 0 {
			return kindNum, nil
		}
		return 0, seqTypeError(column, typeName)
	case strings.Contains(t, "INT") || strings.Contains(t, "SERIAL") || t == "OID":
		return kindNum, nil
	}
	return 0, seqTypeError(column, typeName)
}

func seqTypeError(column, typeName string) error {
	return cdc.Errorf(cdc.ErrUnsupportedType,
		"the sequence column %q is %s; it must be an integer (or a numeric with no decimals), a timestamp or a binary value, which are the types with an order a poll can resume from", column, typeName)
}

type driver struct{}

func (driver) Name() string { return DriverName }

func (driver) ParseOffset(payload string) (cdc.Offset, error) {
	o, err := ParseOffset(payload)
	if err != nil {
		return nil, err
	}
	return o, nil
}

func (driver) Open(cfg cdc.Config) (cdc.Connector, error) { return open(cfg) }

func init() { cdc.Register(driver{}) }
