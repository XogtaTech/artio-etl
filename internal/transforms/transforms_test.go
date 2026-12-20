package transforms

import (
	"crypto/md5"
	"encoding/hex"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/frame"
)

func lit(v any) Arg    { return Arg{Kind: ArgLiteral, Value: v} }
func col(n string) Arg { return Arg{Kind: ArgColumn, Value: n} }

func apply(t *testing.T, fn string, owner frame.Value, args ...Arg) frame.Value {
	t.Helper()
	got, err := Apply(Call{Fn: fn, Args: args}, owner, nil, map[string]int{})
	if err != nil {
		t.Fatalf("%s: %v", fn, err)
	}
	return got
}

// The guide is explicit that a null must survive a transform rather than
// becoming a string. This is the single most common way to get it wrong.
func TestNullPropagatesRatherThanStringifying(t *testing.T) {
	null := frame.NullOf(frame.KindString)
	for _, fn := range []string{"upper", "lower", "trim", "md5", "substring", "length"} {
		var args []Arg
		if fn == "substring" {
			args = []Arg{lit(1), lit(3)}
		}
		got := apply(t, fn, null, args...)
		if !got.Null {
			t.Errorf("%s(null) produced %q, want null", fn, got.String())
		}
		if got.String() == "NONE" || got.String() == "NULL" {
			t.Errorf("%s(null) stringified the null", fn)
		}
	}
}

func TestCoalesceObservesTheNullItIsGiven(t *testing.T) {
	// coalesce is one of the few functions allowed to look inside a null.
	got := apply(t, "coalesce", frame.NullOf(frame.KindString), lit("unknown@example.com"))
	if got.Null || got.String() != "unknown@example.com" {
		t.Errorf("coalesce should fill the null email, got %q (null=%v)", got.String(), got.Null)
	}
	// A present value is left alone.
	got = apply(t, "coalesce", frame.Str("ada@example.com"), lit("unknown@example.com"))
	if got.String() != "ada@example.com" {
		t.Errorf("coalesce overwrote a present value: %q", got.String())
	}
}

// A width shorter than the value truncates, as SQL does; a zero or negative
// width truncates to nothing. Before the floor was explicit, r[:width] on a
// negative width was a panic that took the run down.
func TestPadTruncatesAndNeverPanicsOnANonPositiveWidth(t *testing.T) {
	for _, fn := range []string{"lpad", "rpad"} {
		for _, w := range []int{0, -1} {
			if got := apply(t, fn, frame.Str("abc"), lit(w)).String(); got != "" {
				t.Errorf("%s(x, %d) = %q, want empty", fn, w, got)
			}
		}
	}
	if got := apply(t, "lpad", frame.Str("abcdef"), lit(3)).String(); got != "abc" {
		t.Errorf("lpad(abcdef, 3) = %q, want abc", got)
	}
}

func TestNullifBlanksOnlyTheMatch(t *testing.T) {
	if got := apply(t, "nullif", frame.Str("EU"), lit("EU")); !got.Null {
		t.Errorf("nullif should blank the matching region, got %q", got.String())
	}
	if got := apply(t, "nullif", frame.Str("US"), lit("EU")); got.Null {
		t.Error("nullif blanked a non-matching region")
	}
}

func TestGreatestAndLeastAgainstTheFixtureBalances(t *testing.T) {
	// From the verification matrix: a floor of 100 and a cap of 100 applied to
	// the balances 99 and 1250.
	if got := apply(t, "greatest", frame.Float(99), lit(100)); got.F != 100 {
		t.Errorf("greatest(99,100) = %v, want 100", got.F)
	}
	if got := apply(t, "greatest", frame.Float(1250), lit(100)); got.F != 1250 {
		t.Errorf("greatest(1250,100) = %v, want 1250", got.F)
	}
	if got := apply(t, "least", frame.Float(1250), lit(100)); got.F != 100 {
		t.Errorf("least(1250,100) = %v, want 100", got.F)
	}
	if got := apply(t, "least", frame.Float(99), lit(100)); got.F != 99 {
		t.Errorf("least(99,100) = %v, want 99", got.F)
	}
}

// Customer 5's balance is -17.25. Rounding a negative is where half-up and
// half-away-from-zero disagree, so it is worth pinning.
func TestRoundANegativeBalanceWithAndWithoutScale(t *testing.T) {
	if got := apply(t, "round", frame.Float(-17.25)); got.F != -17 {
		t.Errorf("round(-17.25) = %v, want -17", got.F)
	}
	if got := apply(t, "round", frame.Float(-17.25), lit(1)); got.F != -17.3 {
		t.Errorf("round(-17.25, 1) = %v, want -17.3", got.F)
	}
	if got := apply(t, "round", frame.Float(42000.50), lit(1)); got.F != 42000.5 {
		t.Errorf("round(42000.50, 1) = %v, want 42000.5", got.F)
	}
}

func TestMd5MatchesTheStandardDigest(t *testing.T) {
	const in = "ada@example.com"
	sum := md5.Sum([]byte(in)) // nosemgrep: go.lang.security.audit.crypto.use_of_weak_crypto.use-of-md5 -- test code
	want := hex.EncodeToString(sum[:])
	if got := apply(t, "md5", frame.Str(in)); got.String() != want {
		t.Errorf("md5 = %s, want %s", got.String(), want)
	}
}

func TestUnicodeSurvivesStringFunctions(t *testing.T) {
	// `Éve Ådams` is 9 characters but more than 9 bytes.
	if got := apply(t, "length", frame.Str("Éve Ådams")); got.I != 9 {
		t.Errorf("length = %d, want 9 characters", got.I)
	}
	if got := apply(t, "upper", frame.Str("Éve Ådams")); got.String() != "ÉVE ÅDAMS" {
		t.Errorf("upper = %q", got.String())
	}
	if got := apply(t, "substring", frame.Str("Éve Ådams"), lit(1), lit(3)); got.String() != "Éve" {
		t.Errorf("substring(1,3) = %q, want %q", got.String(), "Éve")
	}
}

func TestSubstringIsOneBasedLikeSQL(t *testing.T) {
	if got := apply(t, "substring", frame.Str("ada@example.com"), lit(1), lit(3)); got.String() != "ada" {
		t.Errorf("substring = %q, want %q", got.String(), "ada")
	}
}

// A negative start counts from the end, as SQL and Spark do. Clamping it to
// one instead made substring('abcdef', -2, 2) answer "ab" — the two characters
// furthest from what was asked for.
func TestSubstringNegativeStartCountsFromTheEnd(t *testing.T) {
	if got := apply(t, "substring", frame.Str("abcdef"), lit(-2), lit(2)); got.String() != "ef" {
		t.Errorf("substring(-2, 2) = %q, want %q", got.String(), "ef")
	}
	// Spark: the window starts before the string does, so the two characters it
	// asks for are both off the front and nothing is left.
	if got := apply(t, "substring", frame.Str("abc"), lit(-5), lit(2)); got.String() != "" {
		t.Errorf("substring(-5, 2) = %q, want empty", got.String())
	}
}

// A numeric fallback must arrive as a number, not as a string that looks like
// one. nvl(int_col, 0) used to produce the *string* "0" under whatever field
// declared it.
func TestNvlKeepsTheLiteralKind(t *testing.T) {
	got := apply(t, "nvl", frame.NullOf(frame.KindInt), lit(0))
	if got.Null || got.Kind != frame.KindInt || got.I != 0 {
		t.Errorf("nvl(null_int, 0) = %+v (kind %v), want integer 0", got, got.Kind)
	}
	got = apply(t, "coalesce", frame.NullOf(frame.KindInt), lit(42))
	if got.Null || got.Kind != frame.KindInt || got.I != 42 {
		t.Errorf("coalesce(null_int, 42) = %+v (kind %v), want integer 42", got, got.Kind)
	}
	// A literal NULL fallback yields a null of the owner's kind.
	got = apply(t, "nvl", frame.NullOf(frame.KindInt), Arg{Kind: ArgLiteral, Value: nil})
	if !got.Null || got.Kind != frame.KindInt {
		t.Errorf("nvl(null_int, NULL) = %+v, want a null of the int kind", got)
	}
}

// greatest and least skip a null argument and answer null only when every
// argument is null. (An earlier reading of Spark had a null poison the whole
// comparison; Spark 4.2 answers greatest(1, NULL, 3) as 3.)
func TestGreatestAndLeastSkipANullArgument(t *testing.T) {
	for fn, want := range map[string]float64{"greatest": 5, "least": 3} {
		got := apply(t, fn, frame.Float(5), Arg{Kind: ArgLiteral, Value: nil}, lit(3))
		if got.Null || got.F != want {
			t.Errorf("%s(5, NULL, 3) = %v, want %v", fn, got.String(), want)
		}
		if got := apply(t, fn, frame.NullOf(frame.KindFloat), Arg{Kind: ArgLiteral, Value: nil}); !got.Null {
			t.Errorf("%s(NULL, NULL) = %v, want null", fn, got.String())
		}
	}
}

func TestDatetimeFunctionsWorkInUTC(t *testing.T) {
	d := frame.Date(time.Date(2026, 8, 31, 0, 0, 0, 0, time.UTC))
	if got := apply(t, "year", d); got.I != 2026 {
		t.Errorf("year = %d", got.I)
	}
	if got := apply(t, "month", d); got.I != 8 {
		t.Errorf("month = %d", got.I)
	}
	if got := apply(t, "dayofmonth", d); got.I != 31 {
		t.Errorf("dayofmonth = %d", got.I)
	}
	if got := apply(t, "last_day", frame.Date(time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC))); got.String() != "2026-08-31" {
		t.Errorf("last_day of August = %s, want 2026-08-31", got.String())
	}
	// date_add crosses the month boundary; date_sub crosses back into July.
	if got := apply(t, "date_add", frame.Date(time.Date(2026, 7, 30, 0, 0, 0, 0, time.UTC)), lit(3)); got.String() != "2026-08-02" {
		t.Errorf("date_add = %s, want 2026-08-02", got.String())
	}
	if got := apply(t, "date_sub", frame.Date(time.Date(2026, 8, 2, 0, 0, 0, 0, time.UTC)), lit(3)); got.String() != "2026-07-30" {
		t.Errorf("date_sub = %s, want 2026-07-30", got.String())
	}
	if got := apply(t, "trunc", d, lit("MM")); got.String() != "2026-08-01" {
		t.Errorf("trunc to month = %s", got.String())
	}
}

// A column argument must be resolved against the row and validated even when the
// referenced column is not itself projected.
func TestDatediffAgainstAColumnArgument(t *testing.T) {
	row := []frame.Value{
		frame.Date(time.Date(2026, 8, 2, 0, 0, 0, 0, time.UTC)),
		frame.Date(time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC)),
	}
	index := map[string]int{"placed_on": 0, "changed_on": 1}

	got, err := Apply(Call{Fn: "datediff", Args: []Arg{col("changed_on")}}, row[0], row, index)
	if err != nil {
		t.Fatalf("datediff: %v", err)
	}
	if got.I != 1 {
		t.Errorf("datediff = %d, want 1", got.I)
	}

	_, err = Apply(Call{Fn: "datediff", Args: []Arg{col("missing")}}, row[0], row, index)
	if err == nil {
		t.Fatal("a column argument naming an unknown column must be an error")
	}
}

func TestAnUnknownFunctionIsATypedError(t *testing.T) {
	_, err := Apply(Call{Fn: "not_a_function"}, frame.Str("x"), nil, map[string]int{})
	if err == nil {
		t.Fatal("expected an error for an unknown function")
	}
}

func TestConcatWithANullYieldsNull(t *testing.T) {
	row := []frame.Value{frame.NullOf(frame.KindString)}
	got, err := Apply(Call{Fn: "concat", Args: []Arg{col("email")}}, frame.Str("x"), row, map[string]int{"email": 0})
	if err != nil {
		t.Fatal(err)
	}
	if !got.Null {
		t.Errorf("concat with a null argument = %q, want null", got.String())
	}
}
