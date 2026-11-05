package transforms

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/snook-etl/internal/frame"
)

// compareCols is compareToPerCell over a frame of several columns: the owner is
// column 0, named "x"; other columns are referenced by their names.
func compareCols(t *testing.T, label, fn string, args []Arg, f *frame.Frame, fields ...frame.Field) {
	t.Helper()
	if len(fields) == 0 {
		fields = []frame.Field{{Name: "x", Kind: frame.KindString}}
	}
	index := map[string]int{}
	for i, fl := range fields {
		index[fl.Name] = i
	}
	owner := f.Col(0)
	call := Call{Fn: fn, Args: args}
	hits := kernelHits.Load()
	schema := func(name string) (frame.Field, bool) {
		if j, ok := index[name]; ok {
			return fields[j], true
		}
		return frame.Field{}, false
	}
	out, err := FieldFor(fn, fields[0], args, schema)
	if err != nil {
		t.Fatalf("%s: %v", label, err)
	}
	want, werr := perCell(call, owner, f, index, out)
	got, gerr := EvalColumn(call, owner, f, index, out)
	if (werr != nil) != (gerr != nil) {
		t.Fatalf("%s: error mismatch: kernel %v, per-cell %v", label, gerr, werr)
	}
	if werr != nil {
		if werr.Error() != gerr.Error() {
			t.Fatalf("%s: error text: kernel %q, per-cell %q", label, gerr, werr)
		}
		return
	}
	sameColumns(t, label, got, want)
	if kernelHits.Load() == hits && !strings.Contains(label, "fallback") {
		t.Errorf("%s: no kernel answered", label)
	}
}

func randText(r *rand.Rand, alpha []string, maxLen int) string {
	n := r.Intn(maxLen + 1)
	var b strings.Builder
	for i := 0; i < n; i++ {
		b.WriteString(alpha[r.Intn(len(alpha))])
	}
	return b.String()
}

var textAlpha = []string{"a", "b", "A", "Z", "0", "1", "9", "5", " ", "-", "=", "#", "é", "日", "ref=", "AB-", "@", ".", "_", "\n", "x", "xx"}

func randStrings(r *rand.Rand, n int, alpha []string, maxLen int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = randText(r, alpha, maxLen)
	}
	return out
}

func TestKernelsRegex(t *testing.T) {
	r := rand.New(rand.NewSource(7))
	vals := randStrings(r, 3000, textAlpha, 24)
	vals = append(vals, "", "ref=AB-1234", "  order #12 SHIPPED to Lima; ref=AB-0042  ", "ref=AB-", "ref=ab-12", "abc\n", "日本12語")
	f, _ := stringFrame(vals, 9)
	patterns := []string{
		"[0-9]+", "[0-9]", `\d+`, `\d{2,3}`, `\d{2}`, "ref=([A-Z]+-[0-9]+)", "ref=AB-[0-4]", "ref=", "AB", "a+b", "a*b", "ab*", "x+",
		"^a", "^[a-z]+", "[0-9]+$", "a$", "(a)(b)?", "(a+)(b+)", `[A-Z][A-Z]-`, "a?b?", "(?i)ab", "[^a]+", ".", "a.b", "a|b", "(ab)+",
		`\s+`, `\w+`, "[a-c]+[b-d]", "é", "[a-z]{1,2}-", "-+", "=+", `\.`, `a\.b`, "x*", "(", "[a-", "a{2}b", "b{0,2}A", "(?:ab)", "(AB)-([0-9])",
	}
	for _, pat := range patterns {
		fallback := ""
		if pat == "(" || pat == "[a-" {
			fallback = " fallback"
		}
		compareCols(t, "regexp_count "+pat+fallback, "regexp_count", lit1(pat), f)
		compareCols(t, "regexp_like "+pat+fallback, "regexp_like", lit1(pat), f)
		compareCols(t, "rlike "+pat+fallback, "rlike", lit1(pat), f)
		for _, rep := range []string{"#", "", "<$1>", `\$`, "xx"} {
			compareCols(t, "regexp_replace "+pat+" "+rep+fallback, "regexp_replace", lit1(pat, rep), f)
		}
		for _, idx := range []int{0, 1, 2, 3} {
			compareCols(t, "regexp_extract "+pat+fallback, "regexp_extract", lit1(pat, idx), f)
		}
		compareCols(t, "regexp_extract default "+pat+fallback, "regexp_extract", lit1(pat), f)
	}
}

// noteFrame is a column shaped like the benchmark's note: padded order text
// with digits and a reference, one null in seventeen.
func noteFrame(n int) *frame.Frame {
	cities := []string{"berlin", "Paris", "tokyo", "Lima", "cairo", "Oslo"}
	vals := make([]string, n)
	for i := range vals {
		d := func(k int) string { return string(rune('0' + (i/k)%10)) }
		vals[i] = "  order #" + itoa(i) + " SHIPPED to " + cities[i%6] + "; ref=AB-" + d(1000) + d(100) + d(10) + d(1) + "  "
	}
	f, _ := stringFrame(vals, 17)
	return f
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var b [20]byte
	p := len(b)
	for ; i > 0; i /= 10 {
		p--
		b[p] = byte('0' + i%10)
	}
	return string(b[p:])
}

// benchKernel times one call over f's column 0, kernel and generic path.
func benchKernel(b *testing.B, fn string, args []Arg, f *frame.Frame, fields ...frame.Field) {
	if len(fields) == 0 {
		fields = []frame.Field{{Name: "x", Kind: frame.KindString}}
	}
	index := map[string]int{}
	for i, fl := range fields {
		index[fl.Name] = i
	}
	schema := func(name string) (frame.Field, bool) {
		if j, ok := index[name]; ok {
			return fields[j], true
		}
		return frame.Field{}, false
	}
	out, err := FieldFor(fn, fields[0], args, schema)
	if err != nil {
		b.Fatal(err)
	}
	call := Call{Fn: fn, Args: args}
	for _, mode := range []string{"kernel", "generic"} {
		b.Run(mode, func(b *testing.B) {
			kernelsOff.Store(mode == "generic")
			defer kernelsOff.Store(false)
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := EvalColumn(call, f.Col(0), f, index, out); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(f.NumRows()), "ns/row")
		})
	}
}

func BenchmarkRegex(b *testing.B) {
	f := noteFrame(100000)
	for _, c := range []struct {
		name, fn string
		args     []Arg
	}{
		{"replace_class", "regexp_replace", lit1("[0-9]+", "#")},
		{"replace_literal", "regexp_replace", lit1("SHIPPED", "sent")},
		{"extract_group", "regexp_extract", lit1(`ref=([A-Z]+-[0-9]+)`, 1)},
		{"count_class", "regexp_count", lit1("[0-9]")},
		{"like_prefix_class", "regexp_like", lit1("ref=AB-[0-4]")},
		{"like_literal", "regexp_like", lit1("Lima")},
		{"count_nonplan", "regexp_count", lit1("(a|e)")},
	} {
		b.Run(c.name, func(b *testing.B) { benchKernel(b, c.fn, c.args, f) })
	}
}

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

func TestKernelsStrings(t *testing.T) {
	r := rand.New(rand.NewSource(21))
	alpha := []string{"a", "b", "C", "Z", "0", "9", " ", "-", "@", ".", "|", "ab", "é", "日", "ß", "İ", "Σ", "\x00", "x y", "||", "@@", "cd"}
	vals := randStrings(r, 4000, alpha, 12)
	vals = append(vals, "", " ", "a", "User1@Example.COM", "  padded  ", "hello world foo", "ÉVE", "ab|cd|ef", "|||", "a@b@c")
	f, _ := stringFrame(vals, 10)
	one := func(fn string, args ...any) { compareCols(t, fn, fn, lit1(args...), f) }
	for _, fn := range []string{"upper", "lower", "initcap", "length", "char_length", "reverse", "ascii", "hex", "base64", "md5", "sha1", "crc32"} {
		compareCols(t, fn, fn, nil, f)
	}
	for _, b := range []int{0, 224, 256, 384, 512} {
		one("sha2", b)
	}
	for _, w := range []int{-1, 0, 1, 3, 8, 20} {
		for _, fill := range []string{"*", "ab", " ", "xyz"} {
			one("lpad", w, fill)
			one("rpad", w, fill)
		}
		one("lpad", w)
		one("rpad", w)
		one("left", w)
		one("right", w)
		one("repeat", w)
	}
	for _, p := range [][]int{{1, 3}, {2, 5}, {0, 2}, {-3, 2}, {-3}, {5}, {100, 1}, {1, 0}, {1, -1}} {
		if len(p) == 2 {
			one("substring", p[0], p[1])
		} else {
			one("substring", p[0])
		}
	}
	for _, c := range [][2]string{{"aeiou", "AEIOU"}, {"ab", "x"}, {"aa", "xy"}, {"a", ""}, {"é", "e"}, {"", "x"}, {"ab", "é"}} {
		lbl := "translate " + c[0]
		if c[0] == "é" || c[1] == "é" {
			lbl += " fallback"
		}
		compareCols(t, lbl, "translate", lit1(c[0], c[1]), f)
	}
	for _, c := range [][2]string{{"a", "X"}, {"ab", ""}, {"@", "@@"}, {"", "x"}, {"é", "e"}, {"|", "-"}} {
		one("replace", c[0], c[1])
	}
	one("replace", "a")
	for _, d := range []string{"|", "@", "ab", "", ".", "||"} {
		for _, n := range []int{1, 2, 3, -1, -2, -5, 7} {
			one("split_part", d, n)
			one("substring_index", d, n)
		}
		compareCols(t, "split_part0 fallback", "split_part", lit1(d, 0), f)
		one("substring_index", d, 0)
		one("instr", d)
		one("contains", d)
		one("startswith", d)
		one("endswith", d)
	}
	// concat and concat_ws over columns
	g := frame.New([]frame.Field{{Name: "x", Kind: frame.KindString}, {Name: "y", Kind: frame.KindString}, {Name: "z", Kind: frame.KindString}})
	for i := range vals {
		row := make([]frame.Value, 3)
		for c := range row {
			s := vals[(i*(c+3)+c)%len(vals)]
			if (i+c)%9 == 0 {
				row[c] = frame.NullOf(frame.KindString)
			} else {
				row[c] = frame.Str(s)
			}
		}
		_ = g.Append(row)
	}
	fields := []frame.Field{{Name: "x", Kind: frame.KindString}, {Name: "y", Kind: frame.KindString}, {Name: "z", Kind: frame.KindString}}
	cy, cz := Arg{Kind: ArgColumn, Value: "y"}, Arg{Kind: ArgColumn, Value: "z"}
	for _, fn := range []string{"concat_ws", "concat"} {
		compareCols(t, fn+" yz", fn, []Arg{cy, cz}, g, fields...)
		compareCols(t, fn+" y", fn, []Arg{cy}, g, fields...)
		compareCols(t, fn+" lit y", fn, []Arg{{Kind: ArgLiteral, Value: "-"}, cy}, g, fields...)
		compareCols(t, fn+" y lit z", fn, []Arg{cy, {Kind: ArgLiteral, Value: "+"}, cz}, g, fields...)
	}
}

func numFrame(r *rand.Rand, n int) (*frame.Frame, []frame.Field) {
	fields := []frame.Field{
		{Name: "x", Kind: frame.KindInt}, {Name: "y", Kind: frame.KindInt},
		{Name: "f", Kind: frame.KindFloat}, {Name: "g", Kind: frame.KindFloat},
		{Name: "b", Kind: frame.KindBool}, {Name: "s", Kind: frame.KindString},
		{Name: "t", Kind: frame.KindTimestamp},
	}
	fr := frame.New(fields)
	ints := []int64{0, 1, -1, 2, 7, -7, 20, 21, 63, 64, 1 << 53, 1<<53 + 1, math.MaxInt64, math.MinInt64, math.MinInt64 + 1, 100000, -50000}
	floats := []float64{0, math.Copysign(0, -1), 1, -1, 0.5, 2.5, -2.5, 2.675, 1e19, -1e19, 9.3e18, math.NaN(), math.Inf(1), math.Inf(-1), 1e-9, 123456.789, 0.05, 3}
	pickI := func() int64 {
		if r.Intn(3) == 0 {
			return ints[r.Intn(len(ints))]
		}
		return int64(r.Intn(200000)) - 100000
	}
	pickF := func() float64 {
		if r.Intn(3) == 0 {
			return floats[r.Intn(len(floats))]
		}
		return float64(r.Intn(1000000))/8 - 5000
	}
	for i := 0; i < n; i++ {
		row := []frame.Value{frame.Int(pickI()), frame.Int(pickI()), frame.Float(pickF()), frame.Float(pickF()),
			frame.Bool(r.Intn(2) == 0), frame.Str(strconv.Itoa(r.Intn(100000) - 20000)), frame.Time(time.UnixMicro(r.Int63n(4e15) - 1e15).UTC())}
		for c := range row {
			if r.Intn(8) == 0 {
				row[c] = frame.NullOf(fields[c].Kind)
			}
		}
		if i%13 == 0 && r.Intn(2) == 0 {
			row[5] = frame.Str([]string{"abc", " 12 ", "9999999999999999999", "1.5", "", "-0", "+7"}[r.Intn(7)])
		}
		_ = fr.Append(row)
	}
	return fr, fields
}

func TestKernelsMath(t *testing.T) {
	r := rand.New(rand.NewSource(33))
	f, fields := numFrame(r, 6000)
	// the owner is column 0 of the frame handed to compareCols; reorder by building views
	view := func(owner string) (*frame.Frame, []frame.Field) {
		idx := 0
		for i, fl := range fields {
			if fl.Name == owner {
				idx = i
			}
		}
		order := []int{idx}
		for i := range fields {
			if i != idx {
				order = append(order, i)
			}
		}
		fs := make([]frame.Field, len(order))
		for j, o := range order {
			fs[j] = fields[o]
		}
		g := frame.New(fs)
		for i := 0; i < f.NumRows(); i++ {
			row := make([]frame.Value, len(order))
			for j, o := range order {
				row[j] = f.At(i, o)
			}
			_ = g.Append(row)
		}
		return g, fs
	}
	col := func(n string) Arg { return Arg{Kind: ArgColumn, Value: n} }
	for _, owner := range []string{"x", "f"} {
		g, fs := view(owner)
		for _, fn := range []string{"acos", "asin", "atan", "cbrt", "cos", "sin", "tan", "tanh", "exp", "degrees", "radians", "rint", "ln", "log10", "log2", "log1p", "sqrt", "signum", "sign", "ceil", "floor", "round", "bround", "nullifzero", "zeroifnull", "isnull", "isnotnull"} {
			lbl := fn + " " + owner
			if (fn == "round" || fn == "bround") && owner == "x" {
				lbl = lbl + ""
			}
			compareCols(t, lbl, fn, nil, g, fs...)
		}
		for _, sc := range []int{0, 1, 2, 5, 17, -1, -2} {
			sfx := ""
			if sc < 0 && owner == "x" {
				sfx = " fallback"
			}
			compareCols(t, "round scale"+sfx, "round", lit1(sc), g, fs...)
			compareCols(t, "bround scale"+sfx, "bround", lit1(sc), g, fs...)
		}
		other := "y"
		if owner == "f" {
			other = "g"
		}
		for _, fn := range []string{"atan2", "hypot", "pow", "power", "try_divide"} {
			compareCols(t, fn+" col "+owner, fn, []Arg{col(other)}, g, fs...)
			compareCols(t, fn+" col other kind "+owner, fn, []Arg{col("g")}, g, fs...)
			compareCols(t, fn+" lit "+owner, fn, lit1(2), g, fs...)
			compareCols(t, fn+" litf "+owner, fn, lit1(0.5), g, fs...)
			compareCols(t, fn+" zero "+owner, fn, lit1(0), g, fs...)
		}
		for _, fn := range []string{"greatest", "least"} {
			compareCols(t, fn+" "+owner, fn, []Arg{col(other)}, g, fs...)
			if owner == "x" { // a mixed row of all-Int survivors answers Int per cell and the column's Double either way
				compareCols(t, fn+" 3 "+owner, fn, []Arg{col(other), col("y")}, g, fs...)
			}
			if owner == "x" {
				compareCols(t, fn+" lit "+owner, fn, lit1(3), g, fs...)
			} else {
				compareCols(t, fn+" lit "+owner, fn, lit1(3.0), g, fs...)
			}
		}
		var nine, zero any = 9, 0
		if owner == "f" {
			nine, zero = 9.5, 0.0
		}
		compareCols(t, "coalesce "+owner, "coalesce", lit1(zero), g, fs...)
		compareCols(t, "nvl "+owner, "nvl", lit1(nine), g, fs...)
		compareCols(t, "ifnull "+owner, "ifnull", lit1(nine), g, fs...)
		compareCols(t, "nvl2 "+owner, "nvl2", lit1("has", "none"), g, fs...)
		compareCols(t, "nvl2 int "+owner, "nvl2", lit1(1, 2), g, fs...)
	}
	g, fs := view("x")
	for _, n := range []int{7, -7, 1, -1, 3, 1000000007, math.MinInt64, math.MaxInt64, 0} {
		lbl := "mod"
		if n == 0 {
			lbl += " fallback"
		}
		compareCols(t, lbl, "mod", lit1(n), g, fs...)
		compareCols(t, lbl, "pmod", lit1(n), g, fs...)
		compareCols(t, lbl, "div", lit1(n), g, fs...)
	}
	for _, n := range []int{0, 1, 2, 31, 63, 64, 70, -1} {
		for _, fn := range []string{"shiftleft", "shiftright", "shiftrightunsigned"} {
			compareCols(t, fn, fn, lit1(n), g, fs...)
		}
	}
	for _, fn := range []string{"bit_count", "factorial", "bin"} {
		compareCols(t, fn, fn, nil, g, fs...)
	}
	// if over a bool owner
	gb, fb := view("b")
	compareCols(t, "if", "if", lit1("vip", "std"), gb, fb...)
	compareCols(t, "if int", "if", lit1(1, 2), gb, fb...)
	compareCols(t, "isnull b", "isnull", nil, gb, fb...)
	// nullif over strings
	gs, fss := view("s")
	for _, v := range []string{"5", "-1", "abc", ""} {
		compareCols(t, "nullif", "nullif", lit1(v), gs, fss...)
	}
	compareCols(t, "coalesce s", "coalesce", lit1("zz"), gs, fss...)
	compareCols(t, "nvl2 s", "nvl2", lit1("a", "b"), gs, fss...)
	// casts
	for _, owner := range []string{"x", "f", "b", "s", "t"} {
		gg, ff := view(owner)
		for _, ty := range []string{"string", "double", "bigint", "int", "smallint", "tinyint", "boolean", "date", "float", "long"} {
			for _, fn := range []string{"cast", "try_cast"} {
				lbl := fn + " " + owner + " " + ty
				compareCols(t, lbl+" fallback", fn, lit1(ty), gg, ff...)
			}
		}
	}
}

func TestJSONValidFastNeverOvershoots(t *testing.T) {
	r := rand.New(rand.NewSource(5))
	atoms := []string{"{", "}", "[", "]", ",", ":", `"`, `"a"`, `"k"`, "1", "-", "0", "01", "1.5", "1e5", "1e", ".", "true", "tru", "null", "false", " ", "\n", `\`, `é`, `\u00g9`, `\n`, "\t", `"a\"b"`, "é", "\x00", "+", "E", "-0", "2.", `{"k":1}`, `[1,2]`}
	n, valid := 0, 0
	for i := 0; i < 400000; i++ {
		var b strings.Builder
		for j, m := 0, r.Intn(10); j < m; j++ {
			b.WriteString(atoms[r.Intn(len(atoms))])
		}
		s := b.String()
		n++
		if jsonValidFast(s) {
			valid++
			if !json.Valid([]byte(s)) {
				t.Fatalf("jsonValidFast accepts %q that json.Valid rejects", s)
			}
		}
	}
	for _, s := range []string{`{"id":1,"k":"gold","v":3.25,"n":{"d":2}}`, `[]`, `{}`, ` [1 , {"a" : [null,true,false]}] `, `"x"`, `-0.5e-3`, strings.Repeat("[", 70) + strings.Repeat("]", 70)} {
		if jsonValidFast(s) && !json.Valid([]byte(s)) {
			t.Fatalf("accepts %q", s)
		}
	}
	if valid == 0 {
		t.Fatal("random corpus never produced a valid document")
	}
}

func TestKernelsLevenshtein(t *testing.T) {
	r := rand.New(rand.NewSource(8))
	vals := randStrings(r, 3000, []string{"a", "b", "c", "kitten", "sit", "é", "x"}, 6)
	g := frame.New([]frame.Field{{Name: "x", Kind: frame.KindString}, {Name: "y", Kind: frame.KindString}})
	for i, s := range vals {
		o := vals[(i*7+1)%len(vals)]
		row := []frame.Value{frame.Str(s), frame.Str(o)}
		if i%11 == 0 {
			row[0] = frame.NullOf(frame.KindString)
		}
		if i%13 == 0 {
			row[1] = frame.NullOf(frame.KindString)
		}
		_ = g.Append(row)
	}
	fs := []frame.Field{{Name: "x", Kind: frame.KindString}, {Name: "y", Kind: frame.KindString}}
	compareCols(t, "lev col", "levenshtein", []Arg{{Kind: ArgColumn, Value: "y"}}, g, fs...)
	compareCols(t, "lev col th", "levenshtein", []Arg{{Kind: ArgColumn, Value: "y"}, {Kind: ArgLiteral, Value: 2}}, g, fs...)
	compareCols(t, "lev lit", "levenshtein", lit1("kitten"), g, fs...)
	compareCols(t, "lev lit th", "levenshtein", lit1("sit", 1), g, fs...)
}

func TestKernelArraySortLongLists(t *testing.T) {
	r := rand.New(rand.NewSource(3))
	ef := &frame.Field{Kind: frame.KindString}
	fl := frame.Field{Name: "x", Kind: frame.KindList, Elem: ef}
	lists := frame.New([]frame.Field{fl})
	for i := 0; i < 600; i++ {
		if i%17 == 0 {
			_ = lists.Append([]frame.Value{frame.NullOf(frame.KindList)})
			continue
		}
		n := r.Intn(30)
		c := make([]frame.Value, n)
		for j := range c {
			if r.Intn(9) == 0 {
				c[j] = frame.NullOf(frame.KindString)
			} else {
				c[j] = frame.Str(randText(r, []string{"a", "b", "é", "Z", "0"}, 3))
			}
		}
		_ = lists.Append([]frame.Value{ListOf(c)})
	}
	compareCols(t, "array_sort long", "array_sort", nil, lists, fl)
}
