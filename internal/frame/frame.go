// Package frame holds the in-memory dataframe the Go engine computes on.
//
// The representation is row-oriented on purpose. This engine materialises every
// step (a block, a join) rather than building a lazy plan, so a frame is always
// a finished result that something else is about to consume. Row-major keeps the
// join and transform code obvious, and the fixtures it is verified against are
// small. A columnar Arrow representation is the production path and is why
// `Field` carries an explicit `Kind`: the schema is already separated from the
// values, so swapping the storage does not change the operator signatures.
//
// The one thing that is not a prototype shortcut is null handling. SQL null
// semantics are the whole reason the join answer key looks the way it does — a
// null key never matches, so an anti join finds the order whose customer is
// null. Every operator here goes through Value.Null rather than a sentinel.
package frame

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Kind is the logical type of a column. It is deliberately small: these are the
// types the pipeline contract can express, not everything a database can hold.
type Kind int

const (
	KindString Kind = iota
	KindInt
	KindFloat
	KindBool
	KindDate
	KindTimestamp
)

func (k Kind) String() string {
	switch k {
	case KindInt:
		return "bigint"
	case KindFloat:
		return "double"
	case KindBool:
		return "boolean"
	case KindDate:
		return "date"
	case KindTimestamp:
		return "timestamp"
	default:
		return "string"
	}
}

// KindFromContract maps a declared column type onto a Kind.
func KindFromContract(t string) Kind {
	switch strings.ToLower(strings.TrimSpace(t)) {
	case "bigint", "int", "integer", "long", "smallint":
		return KindInt
	case "double", "float", "decimal", "numeric", "real":
		return KindFloat
	case "boolean", "bool":
		return KindBool
	case "date":
		return KindDate
	case "timestamp", "timestamptz", "datetime":
		return KindTimestamp
	default:
		return KindString
	}
}

// Value is a single cell. Null is checked before Kind everywhere: a null carries
// its column's Kind so an all-null column still has a type to write out.
type Value struct {
	Null bool
	Kind Kind
	I    int64
	F    float64
	S    string
	B    bool
	T    time.Time
}

// Null builds a typed null.
func NullOf(k Kind) Value { return Value{Null: true, Kind: k} }

func Int(i int64) Value      { return Value{Kind: KindInt, I: i} }
func Float(f float64) Value  { return Value{Kind: KindFloat, F: f} }
func Str(s string) Value     { return Value{Kind: KindString, S: s} }
func Bool(b bool) Value      { return Value{Kind: KindBool, B: b} }
func Date(t time.Time) Value { return Value{Kind: KindDate, T: t} }
func Time(t time.Time) Value { return Value{Kind: KindTimestamp, T: t} }

// Key is the comparable form used for hash joins and grouping.
//
// It returns ok=false for a null. Callers must treat that as "never matches",
// which is what keeps a null join key out of an inner join's output and inside
// an anti join's. Encoding a null as a distinct string would silently make two
// nulls equal to each other, which SQL says they are not.
func (v Value) Key() (string, bool) {
	if v.Null {
		return "", false
	}
	switch v.Kind {
	case KindInt:
		return "i:" + strconv.FormatInt(v.I, 10), true
	case KindFloat:
		return "f:" + strconv.FormatFloat(v.F, 'g', -1, 64), true
	case KindBool:
		return "b:" + strconv.FormatBool(v.B), true
	case KindDate:
		return "d:" + v.T.UTC().Format("2006-01-02"), true
	case KindTimestamp:
		return "t:" + v.T.UTC().Format(time.RFC3339Nano), true
	default:
		return "s:" + v.S, true
	}
}

// String renders a value for display and for the CSV/JSON writers. A null is
// the empty string there, distinguished from an empty string by the writers
// that care (JSON emits a real null).
func (v Value) String() string {
	if v.Null {
		return ""
	}
	switch v.Kind {
	case KindInt:
		return strconv.FormatInt(v.I, 10)
	case KindFloat:
		return strconv.FormatFloat(v.F, 'f', -1, 64)
	case KindBool:
		return strconv.FormatBool(v.B)
	case KindDate:
		return v.T.UTC().Format("2006-01-02")
	case KindTimestamp:
		// Sessions are pinned to UTC so a run gives the same instants anywhere.
		return v.T.UTC().Format(time.RFC3339)
	default:
		return v.S
	}
}

// AsFloat coerces a numeric value for arithmetic transforms.
func (v Value) AsFloat() (float64, bool) {
	if v.Null {
		return 0, false
	}
	switch v.Kind {
	case KindInt:
		return float64(v.I), true
	case KindFloat:
		return v.F, true
	case KindString:
		f, err := strconv.ParseFloat(v.S, 64)
		return f, err == nil
	default:
		return 0, false
	}
}

// Field is one column of a frame's schema.
type Field struct {
	Name string
	Kind Kind
}

// Frame is a materialised result: a schema and its rows.
type Frame struct {
	Fields []Field
	Rows   [][]Value
}

// New builds an empty frame with the given schema.
func New(fields []Field) *Frame {
	return &Frame{Fields: fields, Rows: nil}
}

// Names returns the column names in order.
func (f *Frame) Names() []string {
	out := make([]string, len(f.Fields))
	for i, fl := range f.Fields {
		out[i] = fl.Name
	}
	return out
}

// Index finds a column by name, case-sensitively.
func (f *Frame) Index(name string) int {
	for i, fl := range f.Fields {
		if fl.Name == name {
			return i
		}
	}
	return -1
}

// NullRow builds a row of typed nulls matching this frame's schema, used to pad
// the unmatched side of an outer join.
func (f *Frame) NullRow() []Value {
	row := make([]Value, len(f.Fields))
	for i, fl := range f.Fields {
		row[i] = NullOf(fl.Kind)
	}
	return row
}

// Append adds a row, checking arity so a malformed operator fails here rather
// than at write time.
func (f *Frame) Append(row []Value) error {
	if len(row) != len(f.Fields) {
		return fmt.Errorf("row has %d values, schema has %d columns", len(row), len(f.Fields))
	}
	f.Rows = append(f.Rows, row)
	return nil
}

// NumRows is the row count.
func (f *Frame) NumRows() int { return len(f.Rows) }
