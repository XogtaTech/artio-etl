package transforms

import (
	"fmt"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/frame"
)

func tsFrame(r *rand.Rand, n int, kind frame.Kind) (*frame.Frame, frame.Field) {
	fl := frame.Field{Name: "x", Kind: kind}
	f := frame.New([]frame.Field{fl})
	edges := []int64{0, -1, 1, 86400_000_000 - 1, -86400_000_000, 951782400_000_000 /*2000-02-29*/, 4107542400_000_000, -62135596800_000_000, 253402300799_999_999, 1710498645123000, 1709251200_000_000 - 1}
	for i := 0; i < n; i++ {
		var v int64
		switch {
		case i%11 == 10:
			_ = f.Append([]frame.Value{frame.NullOf(kind)})
			continue
		case i < len(edges):
			v = edges[i]
		case i%7 == 0:
			v = r.Int63n(253402300799_999_999)
		default:
			v = (r.Int63n(60*365)-20*365)*86400_000_000 + r.Int63n(86400_000_000)
		}
		if kind == frame.KindDate {
			v = floorDiv(v, microsPerDay) * microsPerDay
		}
		t := frame.Value{Kind: kind}
		t.T = unixMicroUTC(v)
		_ = f.Append([]frame.Value{t})
	}
	return f, fl
}

func TestKernelsDatetime(t *testing.T) {
	r := rand.New(rand.NewSource(11))
	for _, kind := range []frame.Kind{frame.KindTimestamp, frame.KindDate} {
		f, fl := tsFrame(r, 6000, kind)
		for _, fn := range []string{"year", "month", "dayofmonth", "day", "quarter", "dayofweek", "weekday", "dayofyear", "hour", "minute", "second", "weekofyear", "last_day", "unix_timestamp", "to_unix_timestamp"} {
			compareCols(t, fn, fn, nil, f, fl)
		}
		if kind == frame.KindTimestamp {
			for _, fn := range []string{"unix_seconds", "unix_millis", "unix_micros"} {
				compareCols(t, fn, fn, nil, f, fl)
			}
		}
		for _, n := range []int{0, 1, -1, 10, 400, -4000, 3999999} {
			compareCols(t, "date_add", "date_add", lit1(n), f, fl)
			compareCols(t, "date_sub", "date_sub", lit1(n), f, fl)
		}
		for _, n := range []int{0, 1, -1, 3, 12, -13, 25, 119, 100000} {
			compareCols(t, "add_months", "add_months", lit1(n), f, fl)
		}
		for _, u := range []string{"year", "YYYY", "quarter", "month", "MM", "week", "day", "hour", "minute", "second", "millisecond", "microsecond", "bogus", " Month "} {
			compareCols(t, "date_trunc "+u, "date_trunc", lit1(u), f, fl)
			compareCols(t, "trunc "+u, "trunc", lit1(u), f, fl)
		}
		for _, u := range []string{"YEAR", "QUARTER", "MONTH", "WEEK", "DAY", "HOUR", "MINUTE", "SECOND", "MILLISECOND", "MICROSECOND"} {
			for _, n := range []int{0, 1, -7, 36, 1000, -100000} {
				compareCols(t, "timestampadd "+u, "timestampadd", lit1(u, n), f, fl)
			}
		}
		for _, p := range []string{"yyyy-MM-dd", "yyyy-MM-dd HH:mm:ss", "yyyy-MM-dd HH:mm", "yyyy-MM-dd'T'HH:mm:ss.SSS", "yy/M/d h:mm a", "EEEE, MMM d, yyyy", "D yyyy", "QQQ QQQQ yy", "yyyyMMddHHmmssSSSSSS", "HH:mm:ss.SSSSSSSSS", "kk KK hh", "EEE E", "MMMM L LLL"} {
			compareCols(t, "date_format "+p, "date_format", lit1(p), f, fl)
		}
		// two-column datediff
		f2 := frame.New([]frame.Field{fl, {Name: "y", Kind: kind}})
		for i := 0; i < f.NumRows(); i++ {
			j := (i*7 + 3) % f.NumRows()
			_ = f2.Append([]frame.Value{f.At(i, 0), f.At(j, 0)})
		}
		compareCols(t, "datediff", "datediff", []Arg{{Kind: ArgColumn, Value: "y"}}, f2, fl, frame.Field{Name: "y", Kind: kind})
	}
	// parsing
	pats := []string{"yyyy-MM-dd", "yyyy-MM-dd HH:mm:ss", "yyyy-MM-dd HH:mm:ss.SSS", "yyyy/MM/dd", "yyyyMMdd", "dd-MM-yyyy HH:mm", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS", "yyyy-M-d", "yy-MM-dd", "HH:mm:ss"}
	parts := []string{"2026", "1999", "0001", "9999", "02", "29", "30", "13", "00", "31", "-", "/", " ", ":", ".", "T", "t", "12", "5", "999", "123456", "x", "é", "20260315", "1", "1710498645"}
	vals := randStrings(r, 5000, parts, 8)
	vals = append(vals, "2026-03-15", "2024-02-29", "2023-02-29", "2026-03-15 12:34:56", "2026-03-15t12:34:56", "2026-03-15 24:00:00", "2026-03-15 12:34:56.789", "2026-03-15 ", " 2026-03-15", "", "20260315", "12:34:56", "10000-01-01")
	g, gf := stringFrame(vals, 13)
	_ = gf
	for _, p := range pats {
		for _, fn := range []string{"to_date", "to_timestamp", "try_to_date", "try_to_timestamp", "to_timestamp_ntz"} {
			lbl := fn + " " + p
			if p == "yyyyMMdd" || p == "yyyy-M-d" || p == "yy-MM-dd" || p == "HH:mm:ss" {
				lbl += " fallback"
			}
			compareCols(t, lbl, fn, lit1(p), g)
		}
	}
	// valid-heavy input, to exercise the fast accept path
	good := make([]string, 4000)
	for i := range good {
		good[i] = fmt.Sprintf("%04d-%02d-%02d %02d:%02d:%02d", 1900+r.Intn(250), 1+r.Intn(12), 1+r.Intn(31), r.Intn(24), r.Intn(60), r.Intn(60))
	}
	g2, _ := stringFrame(good, 9)
	for _, p := range []string{"yyyy-MM-dd", "yyyy-MM-dd HH:mm:ss"} {
		for _, fn := range []string{"to_date", "to_timestamp", "try_to_timestamp"} {
			compareCols(t, fn+" good "+p, fn, lit1(p), g2)
		}
	}
}

func unixMicroUTC(v int64) time.Time { return time.UnixMicro(v).UTC() }
