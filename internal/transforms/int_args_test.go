package transforms

import (
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// An argument Spark types as INT (a rounding scale, a number of decimal
// places, a bit position) is refused when it is out of range, never narrowed:
// narrowing wrapped 4294967297 to 1 and answered a valid-looking result Spark
// would not give.
func TestOutOfRangeIntArgumentsAreRefusedNotWrapped(t *testing.T) {
	for _, tc := range []struct {
		fn   string
		args []Arg
		in   frame.Value
		want string // a fragment of the error
	}{
		{"round", []Arg{lit(int64(4294967297))}, frame.Decimal(12345, 2), "outside the INT range"},
		{"bround", []Arg{lit(int64(-4294967297))}, frame.Decimal(12345, 2), "outside the INT range"},
		{"floor", []Arg{lit(int64(-4294967296))}, frame.Decimal(12345, 2), "outside the INT range"},
		{"ceil", []Arg{lit(int64(4294967296))}, frame.Float(1.5), "outside the INT range"},
		{"format_number", []Arg{lit(int64(4294967298))}, frame.Decimal(15, 1), "outside the INT range"},
		{"bit_get", []Arg{lit(int64(64))}, frame.Int(5), "BIT_POSITION_RANGE"},
		{"bit_get", []Arg{lit(int64(-1))}, frame.Int(5), "BIT_POSITION_RANGE"},
		{"getbit", []Arg{lit(int64(4294967296))}, frame.Int(5), "BIT_POSITION_RANGE"},
		{"hash", nil, frame.Date(time.Date(6_000_000, 1, 1, 0, 0, 0, 0, time.UTC)), "DATETIME_OVERFLOW"},
	} {
		got, err := Apply(Call{Fn: tc.fn, Args: tc.args}, tc.in, nil, map[string]int{})
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s(%s, %v) = %s, %v; want an error containing %q", tc.fn, tc.in.String(), tc.args, got.String(), err, tc.want)
		}
	}
}

// A scale at the edge of INT still answers exactly: the powers of ten are
// bounded by what the value can hold, not computed (and wrapped) at the
// requested width.
func TestExtremeRoundingScalesAnswerExactly(t *testing.T) {
	for _, tc := range []struct {
		fn   string
		args []Arg
		in   frame.Value
		want string
	}{
		// 123.45 floored to the nearest 10^2147483648 is 0.
		{"floor", []Arg{lit(int64(-2147483648))}, frame.Decimal(12345, 2), "0"},
		{"floor", []Arg{lit(int64(-2147483648))}, frame.Int(12345), "0"},
		// 1.5 rounded to the nearest 10^2147483648 is 0.
		{"round", []Arg{lit(int64(-2147483648))}, frame.Float(1.5), "0"},
		{"round", []Arg{lit(int64(2147483647))}, frame.Float(1.5), "1.5"},
		{"bit_get", []Arg{lit(int64(63))}, frame.Int(-1), "1"},
	} {
		got, err := Apply(Call{Fn: tc.fn, Args: tc.args}, tc.in, nil, map[string]int{})
		if err != nil {
			t.Errorf("%s(%s, %v): %v", tc.fn, tc.in.String(), tc.args, err)
			continue
		}
		if got.String() != tc.want {
			t.Errorf("%s(%s, %v) = %s, want %s", tc.fn, tc.in.String(), tc.args, got.String(), tc.want)
		}
	}
}

// A date's day count comes from its Unix seconds. Through a time.Duration it
// saturated about 292 years from 1970, so 9999-12-31 and 0001-01-01 hashed
// and unix_date'd as 2262-04-11 and 1677-09-21.
func TestDateDayCountsReachTheWholeDateRange(t *testing.T) {
	for _, tc := range []struct {
		d    time.Time
		days int64
	}{
		{time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC), 2932896},
		{time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC), -719162},
		{time.Date(1969, 12, 31, 0, 0, 0, 0, time.UTC), -1},
	} {
		got, err := Apply(Call{Fn: "unix_date"}, frame.Date(tc.d), nil, map[string]int{})
		if err != nil || got.String() != frame.Int(tc.days).String() {
			t.Errorf("unix_date(%s) = %s, %v; want %d", tc.d.Format("2006-01-02"), got.String(), err, tc.days)
		}
		h, err := Apply(Call{Fn: "hash"}, frame.Date(tc.d), nil, map[string]int{})
		want := sparkHashInt(sparkHashSeed, int32(tc.days))
		if err != nil || h.String() != frame.Int(int64(want)).String() {
			t.Errorf("hash(%s) = %s, %v; want %d (Spark hashes the int day count)", tc.d.Format("2006-01-02"), h.String(), err, want)
		}
	}
}
