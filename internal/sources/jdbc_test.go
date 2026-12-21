package sources

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// The table a document names reaches a FROM clause. Columns have always gone
// through quoteIdent; the table went in raw. A name that could close the
// identifier is refused rather than interpolated.
func TestTableNamesThatCouldCloseTheClauseAreRefused(t *testing.T) {
	for _, bad := range []string{
		`customers; DROP TABLE audit`,
		`customers" UNION SELECT 1 --`,
		"customers`",
		"customers WHERE 1=1",
		"(SELECT 1)",
		"",
		"schema..table",
	} {
		if _, err := safeTable("pgx", bad); err == nil {
			t.Errorf("safeTable(%q) was accepted", bad)
		}
	}
	for _, ok := range []string{"customers", "retail.customers", "RAW.Customer_Profile"} {
		if got, err := safeTable("pgx", ok); err != nil || got != ok {
			t.Errorf("safeTable(%q) = %q, %v", ok, got, err)
		}
	}
}

// What the ClickHouse and Trino drivers hand back, as their live runs showed
// it. Each integer width is its own Go type in clickhouse-go; before convert
// knew them, a non-int64 integer fell through to text, and text staged into
// an integer column landed as 0 — Int8 -128 read as 0, with no error.
func TestConvertTakesEveryDriverIntegerWidth(t *testing.T) {
	for _, c := range []struct {
		v    any
		want int64
	}{
		{int8(-128), -128}, {int16(-32768), -32768}, {int32(-2147483648), -2147483648},
		{uint8(255), 255}, {uint16(65535), 65535}, {uint32(4294967295), 4294967295},
		{uint64(math.MaxInt64), math.MaxInt64}, {*big.NewInt(-5), -5}, {big.NewInt(7), 7},
	} {
		if got := convert(c.v, frame.KindInt, 0); got.Null || got.I != c.want {
			t.Errorf("%T %v as an integer: %+v", c.v, c.v, got)
		}
		got := convert(c.v, frame.KindDecimal, 2)
		if c.want > math.MaxInt64/100 {
			// 2^63-1 at scale 2 needs more than an int64: both words.
			if got.Null || got.String() != "9223372036854775807.00" {
				t.Errorf("%T %v as decimal(_,2) landed as %+v", c.v, c.v, got)
			}
		} else if got.Null || got.I != c.want*100 {
			t.Errorf("%T %v as decimal(_,2): %+v", c.v, c.v, got)
		}
	}
	huge, _ := new(big.Int).SetString("-170141183460469231731687303715884105728", 10)
	for _, v := range []any{uint64(math.MaxInt64) + 1, *huge} {
		if got := convert(v, frame.KindInt, 0); !got.Null {
			t.Errorf("%T %v does not fit an int64 and landed as %d; want a null", v, v, got.I)
		}
	}
	if got := convert(*huge, frame.KindString, 0); got.S != "-170141183460469231731687303715884105728" {
		t.Errorf("an Int128 as text: %q", got.S)
	}
}

// LowCardinality(Nullable(String)) arrives as a *string; a nil one is a null.
// It landed as the pointer's address.
func TestConvertDereferencesANullableDriverValue(t *testing.T) {
	s := "lc"
	if got := convert(&s, frame.KindString, 0); got.Null || got.S != "lc" {
		t.Errorf("*string: %+v", got)
	}
	if got := convert((*string)(nil), frame.KindString, 0); !got.Null {
		t.Errorf("nil *string: %+v, want a null", got)
	}
}

type stringerArray [2]byte

func (a stringerArray) String() string { return "ab" }

// An array, map or row declared string lands as JSON text, not Go's %v.
func TestConvertRendersContainersAsJSON(t *testing.T) {
	for _, c := range []struct {
		v    any
		want string
	}{
		{[]int64{1, 2}, "[1,2]"},
		{map[string]int64{"b": 2, "a": 1}, `{"a":1,"b":2}`},
		{[]any{int64(1), "a", nil, 1.5}, `[1,"a",null,1.5]`},
		{map[string]any{"k": []any{true}}, `{"k":[true]}`},
		{map[int64]string{2: "x"}, `{"2":"x"}`},
		{stringerArray{1, 2}, "ab"}, // a UUID is an array with a String
	} {
		if got := convert(c.v, frame.KindString, 0); got.S != c.want {
			t.Errorf("%T %v: %q, want %q", c.v, c.v, got.S, c.want)
		}
	}
}

// A zone-less Trino value parsed in the machine's zone is the same wall clock
// in UTC.
func TestWallClockUTCKeepsTheFields(t *testing.T) {
	kolkata := time.FixedZone("IST", 5*3600+1800)
	in := time.Date(1900, 1, 1, 0, 0, 0, 123456000, kolkata)
	got := wallClockUTC(in)
	if got != time.Date(1900, 1, 1, 0, 0, 0, 123456000, time.UTC) {
		t.Errorf("%v -> %v", in, got)
	}
	if d := convert(got, frame.KindDate, 0); d.T.Format("2006-01-02") != "1900-01-01" {
		t.Errorf("as a date: %v", d.T)
	}
}

// A missing table or column is named from the document, never by quoting the
// driver. The messages are the servers' own, as the live runs returned them.
func TestMissingObjectsAreRecognised(t *testing.T) {
	for msg, want := range map[string]string{
		"code: 60, message: Unknown table expression identifier 'nosuch'. In scope SELECT id FROM nosuch":     "table",
		"code: 47, message: Unknown expression identifier `nope`. In scope SELECT nope FROM probe":            "column",
		`trino: query failed (200 OK): "USER_ERROR: line 1:16: Table 'memory.default.nosuch' does not exist"`: "table",
		`trino: query failed (200 OK): "USER_ERROR: line 1:16: Catalog 'nocat' not found"`:                    "table",
		`trino: query failed (200 OK): "USER_ERROR: line 1:16: Schema 'nosch' does not exist"`:                "table",
		`trino: query failed (200 OK): "USER_ERROR: line 1:8: Column 'nope' cannot be resolved"`:              "column",
		`ERROR: column "nope" does not exist (SQLSTATE 42703)`:                                                "column",
		`ERROR: relation "nosuch" does not exist (SQLSTATE 42P01)`:                                            "table",
		"code: 516, message: artio: Authentication failed":                                                    "",
	} {
		if got := missingObject(errors.New(msg)); got != want {
			t.Errorf("%q: %q, want %q", msg, got, want)
		}
	}
	err := readFailure(contract.Source{Table: "live_err"}, errors.New("code: 60, message: Unknown table 'secret-row-value'"))
	if !strings.Contains(err.Error(), `"live_err" does not exist`) || strings.Contains(err.Error(), "secret") {
		t.Errorf("%v", err)
	}
}

// go-sql-driver/mysql 1.11 sends a BIGINT UNSIGNED past 2^63-1 as decimal
// text. Read back into a uint64 it converts as it did when the driver sent a
// uint64: a null wherever the declared type cannot hold it, never a false
// from a bool column's text rules.
func TestUnsignedTextConvertsAsTheUint64ItIs(t *testing.T) {
	const max = "18446744073709551615"
	for _, raw := range []any{[]byte(max), max} {
		v := unsignedFromText(raw)
		if _, ok := v.(uint64); !ok {
			t.Fatalf("unsignedFromText(%T) = %T, want uint64", raw, v)
		}
		for _, k := range []frame.Kind{frame.KindInt, frame.KindFloat, frame.KindBool, frame.KindDecimal} {
			if got := convert(v, k, 0); !got.Null {
				t.Errorf("%s of %s = %v, want null", k, max, got)
			}
		}
		if got := convert(v, frame.KindString, 0); got.String() != max {
			t.Errorf("string of %s = %v", max, got)
		}
	}
	for _, other := range []any{[]byte("-1"), []byte("1.5"), int64(7), nil} {
		if got := unsignedFromText(other); fmt.Sprint(got) != fmt.Sprint(other) {
			t.Errorf("unsignedFromText(%v) = %v, want it unchanged", other, got)
		}
	}
}
