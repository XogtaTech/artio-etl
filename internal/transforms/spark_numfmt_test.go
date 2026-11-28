package transforms

import (
	"math"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/frame"
)

func applyFn(t *testing.T, fn string, owner frame.Value, args ...any) (frame.Value, error) {
	t.Helper()
	call := Call{Fn: fn}
	for _, a := range args {
		call.Args = append(call.Args, Arg{Kind: ArgLiteral, Value: a})
	}
	ResetRandom()
	return Apply(call, owner, nil, map[string]int{})
}

// Every expectation here is what Spark 4.2 answered for the same call.
func TestToCharNumberFormats(t *testing.T) {
	cases := []struct {
		v    frame.Value
		fmt  string
		want string
	}{
		{frame.Int(454), "999", "454"}, {frame.Int(454), "9", "#"}, {frame.Int(454), "9999", " 454"},
		{frame.Int(454), "0000", "0454"}, {frame.Decimal(4545, 1), "999.99", "454.50"},
		{frame.Int(0), "9", " "}, {frame.Int(0), "90", "  "}, {frame.Int(0), "09", "00"},
		{frame.Int(0), "9,9,0,9", "    0, "}, {frame.Int(0), "S99", "  +"}, {frame.Int(0), "99S", "+  "},
		{frame.Decimal(5, 1), "9.9", "0.5"}, {frame.Decimal(5, 1), "S9.9", " +.5"},
		{frame.Decimal(-5, 1), "9.9PR", " <.5>"}, {frame.Decimal(-5, 1), "$99.9", "$ 0.5"},
		{frame.Int(-1234), "9999", "1234"}, {frame.Int(-1234), "S9999", "-1234"},
		{frame.Int(1234), "9999MI", "1234 "}, {frame.Int(-1234), "9999PR", "<1234>"},
		{frame.Int(1234567), "9G999G999", "1,234,567"}, {frame.Int(1234), "9,99", "# ##"},
		{frame.Int(12), "9,999", "   12"}, {frame.Int(12), "0,000", "0,012"},
		{frame.Int(-12345), "S$9,99", "-$# ##"}, {frame.Decimal(123456, 3), "999.9", "###.#"},
		{frame.Float(1234.5), "9999.9", "1234.5"}, {frame.Float(1.0 / 3), "9.99999999999999999999", "0.33333333333333300000"},
		{frame.Str("12"), "99", "12"}, {frame.Str("12.5"), "99", "##"}, {frame.Int(-5), "$9.PR", "<$5> "},
		{frame.Int(5), "s99", " +5"},
	}
	for _, c := range cases {
		got, err := applyFn(t, "to_char", c.v, c.fmt)
		if err != nil || got.S != c.want {
			t.Errorf("to_char(%v, %q) = %q, %v; want %q", c.v, c.fmt, got.S, err, c.want)
		}
	}
	for _, f := range []string{"", "abc", "99.99.9", "$$99", "9,,9", ",99", "99,", "9.9,9", "9$9", "99$", "S99S",
		"MI99MI", "99PRS", "PR99", "99 ", "$S99", "9,.9", "G99"} {
		if _, err := applyFn(t, "to_char", frame.Int(12), f); err == nil {
			t.Errorf("to_char(12, %q) was accepted; Spark rejects the format", f)
		}
	}
	if got, err := applyFn(t, "to_char", frame.Float(math.NaN()), "9"); err != nil || !got.Null {
		t.Errorf("to_char(NaN, '9') = %v, %v; want null", got, err)
	}
	if _, err := applyFn(t, "to_char", frame.Float(1e20), "9"); err == nil {
		t.Error("a double beyond DECIMAL(30,15) was accepted")
	}
	if got, err := applyFn(t, "to_char", frame.Int(12), nil); err != nil || !got.Null {
		t.Errorf("a null format must answer null, got %v, %v", got, err)
	}
	if _, err := applyFn(t, "to_char", frame.NullOf(frame.KindInt), "abc"); err == nil {
		t.Error("a bad format must fail even when the value is null")
	}
}

func TestToNumber(t *testing.T) {
	ok := []struct {
		in, fmt, want string
		scale         int32
	}{
		{"454", "999", "454", 0}, {"45", "999", "45", 0}, {"0454", "9999", "454", 0}, {"0454", "0999", "454", 0},
		{" 454", "999", "454", 0}, {"4 54", "999", "454", 0}, {"454.5", "999.99", "45450", 2},
		{".5", ".9", "5", 1}, {"0.5", "9.9", "5", 1}, {"1,234", "9,999", "1234", 0}, {"1,4", "9,99", "14", 0},
		{"01,234", "09,999", "1234", 0}, {"$ 454", "$999", "454", 0}, {"-454", "S999", "-454", 0},
		{"454-", "999MI", "-454", 0}, {"<454>", "999PR", "-454", 0}, {"-4-", "S9MI", "4", 0},
		{"<$454>", "$999PR", "-454", 0}, {"005", "909", "5", 0}, {"1.5", "99.90", "150", 2},
		{"１２", "99", "12", 0}, {"0", ".9", "0", 1},
	}
	for _, c := range ok {
		got, err := applyFn(t, "to_number", frame.Str(c.in), c.fmt)
		if err != nil || got.Kind != frame.KindDecimal || got.Scale != c.scale || got.String() == "" {
			t.Errorf("to_number(%q, %q) = %v, %v", c.in, c.fmt, got, err)
			continue
		}
		if want := mustDecimal(t, c.want, c.scale); got.I != want {
			t.Errorf("to_number(%q, %q) = %d at scale %d, want %s", c.in, c.fmt, got.I, got.Scale, c.want)
		}
	}
	for _, c := range [][2]string{
		{"454", "9"}, {"454", "99"}, {"0454", "999"}, {"454", "0999"}, {"454.50", "999.9"}, {"0.5", ".9"},
		{"1234", "9,999"}, {"1,234", "9999"}, {"454", "$999"}, {" $454", "$999"}, {"-454", "999"}, {"454+", "999MI"},
		{"<454", "999PR"}, {"454>", "999PR"}, {"$-454", "S$999"}, {"abc", "999"}, {"", "999"}, {"   ", "999"},
		{"4 5 4 5", "999"}, {"1e3", "9999"}, {"5", "09"}, {"454", "abc"}, {"454", ""}, {"<454> ", "999PR"},
	} {
		if got, err := applyFn(t, "to_number", frame.Str(c[0]), c[1]); err == nil {
			t.Errorf("to_number(%q, %q) = %v; Spark raises", c[0], c[1], got)
		}
		// try_to_number answers null for the input, but a bad format still raises.
		got, err := applyFn(t, "try_to_number", frame.Str(c[0]), c[1])
		if _, fmtErr := parseNumFormat(c[1]); fmtErr == nil && (err != nil || !got.Null) {
			t.Errorf("try_to_number(%q, %q) = %v, %v; want null", c[0], c[1], got, err)
		}
	}
	if got, err := applyFn(t, "try_to_number", frame.Str("1,234.56"), "9,999.9"); err != nil || !got.Null || got.Scale != 1 {
		t.Errorf("a null try_to_number keeps the format's scale: %v, %v", got, err)
	}
}

func mustDecimal(t *testing.T, s string, _ int32) int64 {
	t.Helper()
	var n int64
	neg := false
	for _, c := range s {
		if c == '-' {
			neg = true
			continue
		}
		n = n*10 + int64(c-'0')
	}
	if neg {
		n = -n
	}
	return n
}

// The (length, seed) pairs below are the strings Spark 4.2 returned, so this is
// the generator's sequence byte for byte, not just its alphabet.
func TestRandstrMatchesSpark(t *testing.T) {
	for _, c := range []struct {
		n, seed int64
		want    string
	}{
		{10, 42, "pll6YOIJNn"}, {10, 0, "ceV0PXaR2I"}, {10, -7, "Depr54llfL"}, {1, 42, "p"},
		{100, 123456789, "Ee1VA1qLz1uZMuabZKb3bWGXepTvmxFb858S7SHWYRh9dag1vo5XV6T53XHX7yKxgrE4c9cJrjrJb7oRprH6tVOgTKr5t6nFwawt"},
		{16, math.MaxInt64, "UnjRqN4fHzptTvDt"}, {16, math.MinInt64, "kfFXHJBu6ZUSSlbp"},
	} {
		got, err := applyFn(t, "randstr", frame.Int(c.n), c.seed)
		if err != nil || got.S != c.want {
			t.Errorf("randstr(%d, %d) = %q, %v; want %q", c.n, c.seed, got.S, err, c.want)
		}
	}
	if _, err := applyFn(t, "randstr", frame.Int(10)); err == nil {
		t.Error("randstr without a seed must be refused")
	}
	if _, err := applyFn(t, "randstr", frame.Int(-1), int64(42)); err == nil {
		t.Error("a negative length must fail")
	}
	if got, err := applyFn(t, "randstr", frame.NullOf(frame.KindInt), int64(42)); err != nil || got.Null || got.S != "" {
		t.Errorf("a null length is an empty string in Spark, got %v, %v", got, err)
	}
}

// The expectations are what Spark 4.2's sentences() answered, abbreviation
// quirks included: the JDK breaks after "Dr." because a capital follows, and
// not after "p.m." because a lower-case word does.
func TestSentencesMatchesSpark(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"Hi there! Good morning.", "[['Hi','there'],['Good','morning']]"},
		{"Dr. Smith went to Washington. He arrived at 5 p.m. yesterday.",
			"[['Dr'],['Smith','went','to','Washington'],['He','arrived','at','5','p.m','yesterday']]"},
		{"", "[]"}, {"...", "[[]]"}, {"!?.,;:", "[[],[]]"}, {"   ", "[[]]"},
		{"Don't stop. It's John's book.", "[['Don't','stop'],['It's','John's','book']]"},
		{"I have 3 apples and 4.5 pears. 100% sure.", "[['I','have','3','apples','and','4.5','pears','100%','sure']]"},
		{"Hello!world", "[['Hello'],['world']]"}, {"x. y", "[['x','y']]"},
		{"emoji \U0001F600 here. \U0001F600", "[['emoji','here'],[],[]]"},
	} {
		got, err := applyFn(t, "sentences", frame.Str(c.in))
		if err != nil || listCanon(got) != c.want {
			t.Errorf("sentences(%q) = %s, %v; want %s", c.in, listCanon(got), err, c.want)
		}
	}
	if got, _ := applyFn(t, "sentences", frame.NullOf(frame.KindString)); !got.Null {
		t.Error("sentences(NULL) must be null")
	}
	if got, err := applyFn(t, "sentences", frame.Str("Hello world"), nil, nil); err != nil || listCanon(got) != "[['Hello','world']]" {
		t.Errorf("a null language and country is the default locale, got %s, %v", listCanon(got), err)
	}
}

func listCanon(v frame.Value) string {
	if v.Kind != frame.KindList {
		return "'" + v.String() + "'"
	}
	s := "["
	for i := 0; i < v.ListLen(); i++ {
		if i > 0 {
			s += ","
		}
		s += listCanon(v.ListAt(i))
	}
	return s + "]"
}

func TestThreeArgumentDateAddAndDiff(t *testing.T) {
	ts := frame.Time(mustTime(t, "2026-01-31 10:00:00"))
	for _, name := range []string{"dateadd", "date_add"} {
		got, err := applyFn(t, name, ts, "MONTH", int64(1))
		if err != nil || got.Kind != frame.KindTimestamp || got.T.Format("2006-01-02 15:04:05") != "2026-02-28 10:00:00" {
			t.Errorf("%s(MONTH, 1, ts) = %v, %v", name, got, err)
		}
		if k, _ := KindFor(name, frame.KindTimestamp, Arg{Kind: ArgLiteral, Value: "MONTH"}, Arg{Kind: ArgLiteral, Value: int64(1)}); k != frame.KindTimestamp {
			t.Errorf("%s with a unit answers %v, want a timestamp", name, k)
		}
		if k, _ := KindFor(name, frame.KindDate, Arg{Kind: ArgLiteral, Value: int64(1)}); k != frame.KindDate {
			t.Errorf("%s(date, 1) answers %v, want a date", name, k)
		}
	}
	end := frame.Time(mustTime(t, "2026-03-31 09:59:59"))
	for _, name := range []string{"datediff", "date_diff"} {
		got, err := applyFn(t, name, ts, "MONTH", end)
		if err != nil || got.I != 1 {
			t.Errorf("%s(MONTH, a, b) = %v, %v; want 1", name, got, err)
		}
	}
	// Spark's keywords only: no plurals, and DAYOFYEAR adds but does not diff.
	for _, unit := range []string{"DAYS", "YEARS", "FORTNIGHT"} {
		if _, err := applyFn(t, "dateadd", ts, unit, int64(1)); err == nil {
			t.Errorf("dateadd accepted the unit %s", unit)
		}
	}
	if _, err := applyFn(t, "datediff", ts, "DAYOFYEAR", end); err == nil {
		t.Error("datediff accepted DAYOFYEAR, which Spark's TimestampDiff does not")
	}
	if _, err := applyFn(t, "dateadd", ts, "YEAR", int64(100000)); err == nil {
		t.Error("a result beyond year 9999 must be an error")
	}
	if _, err := applyFn(t, "date_sub", ts, "MONTH", int64(1)); err == nil {
		t.Error("date_sub has no three-argument form")
	}
}

func mustTime(t *testing.T, s string) time.Time {
	t.Helper()
	v, err := time.Parse("2006-01-02 15:04:05", s)
	if err != nil {
		t.Fatal(err)
	}
	return v
}
