package transforms

// The functions brought in to complete Spark SQL's portable scalar surface,
// each pinned against the semantics documented for Spark rather than what was
// convenient to implement. Where Spark's answer is surprising — dayofweek is
// Sunday-first, add_months clamps to month end, hex of an integer reads its
// digits — the surprise is asserted, because that is where a plausible
// implementation drifts.

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/frame"
)

func d(s string) frame.Value {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return frame.Date(t)
}

func ts(s string) frame.Value {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		panic(err)
	}
	return frame.Time(t)
}

func TestSparkDatetimeParts(t *testing.T) {
	mon := d("2026-08-24T00:00:00Z") // a Monday
	if got := apply(t, "quarter", mon).I; got != 3 {
		t.Errorf("quarter(August) = %d, want 3", got)
	}
	// Spark numbers the week Sunday-first: Monday is 2.
	if got := apply(t, "dayofweek", mon).I; got != 2 {
		t.Errorf("dayofweek(Monday) = %d, want 2", got)
	}
	// weekday is the ISO form: Monday is zero.
	if got := apply(t, "weekday", mon).I; got != 0 {
		t.Errorf("weekday(Monday) = %d, want 0", got)
	}
	// 2026-01-01 is a Thursday and lands in ISO week 1 of its year.
	if got := apply(t, "weekofyear", d("2026-01-01T00:00:00Z")).I; got != 1 {
		t.Errorf("weekofyear(2026-01-01) = %d, want 1", got)
	}
	if got := apply(t, "dayofyear", d("2026-02-01T00:00:00Z")).I; got != 32 {
		t.Errorf("dayofyear(2026-02-01) = %d, want 32", got)
	}
}

func TestSparkTimeParts(t *testing.T) {
	at := ts("2026-08-24T13:14:15Z")
	for fn, want := range map[string]int64{
		"hour": 13, "minute": 14, "second": 15,
	} {
		if got := apply(t, fn, at).I; got != want {
			t.Errorf("%s = %d, want %d", fn, got, want)
		}
	}
}

func TestMakeDateRefusesAnImpossibleDateRatherThanNormalising(t *testing.T) {
	// Under ANSI an impossible date raises; it is neither null nor normalised to
	// March 2nd.
	if _, err := Apply(Call{Fn: "make_date", Args: []Arg{lit(2), lit(30)}}, frame.Int(2026), nil, map[string]int{}); err == nil {
		t.Error("make_date(2026, 2, 30) should raise")
	}
	got := apply(t, "make_date", frame.Int(2026), lit(2), lit(28))
	if got.Null || got.String() != "2026-02-28" {
		t.Errorf("make_date(2026, 2, 28) = %v, want 2026-02-28", got.String())
	}
}

// Go's AddDate normalises January 31st plus one month into March 2nd; Spark
// clamps to February 28th. Users expect the clamp.
func TestAddMonthsClampsToMonthEnd(t *testing.T) {
	jan31 := d("2026-01-31T10:30:00Z")
	if got := apply(t, "add_months", jan31, lit(1)).String(); got != "2026-02-28" {
		t.Errorf("add_months(Jan 31, 1) = %s, want 2026-02-28", got)
	}
	if got := apply(t, "add_months", d("2026-03-31T00:00:00Z"), lit(-1)).String(); got != "2026-02-28" {
		t.Errorf("add_months(Mar 31, -1) = %s, want 2026-02-28", got)
	}
	if got := apply(t, "add_months", d("2024-01-31T00:00:00Z"), lit(1)).String(); got != "2024-02-29" {
		t.Errorf("add_months into a leap February = %s, want 2024-02-29", got)
	}
}

func TestMonthsBetweenCountsWholeMonthsPlusADayFraction(t *testing.T) {
	a := d("2026-03-15T00:00:00Z")
	b := d("2026-01-15T00:00:00Z")
	if got := apply(t, "months_between", a, lit(b.String())).F; got < 1.999 || got > 2.001 {
		t.Errorf("months_between two months apart = %v, want 2", got)
	}
	// Halfway through the month shows up as the .5 Spark documents.
	c := d("2026-03-30T12:00:00Z")
	if got := apply(t, "months_between", c, lit(b.String())).F; got < 2.49 || got > 2.51 {
		t.Errorf("months_between with half a day over = %v, want ~2.5", got)
	}
}

func TestNextDayFindsTheFollowingNamedWeekday(t *testing.T) {
	mon := d("2026-08-24T00:00:00Z") // Monday
	if got := apply(t, "next_day", mon, lit("friday")).String(); got != "2026-08-28" {
		t.Errorf("next_day(Monday, friday) = %s, want 2026-08-28", got)
	}
	// Strictly after: naming Monday from a Monday skips a week.
	if got := apply(t, "next_day", mon, lit("Monday")).String(); got != "2026-08-31" {
		t.Errorf("next_day(Monday, Monday) = %s, want 2026-08-31", got)
	}
	if _, err := Apply(Call{Fn: "next_day", Args: []Arg{lit("nonesuch")}}, mon, nil, map[string]int{}); err == nil {
		t.Error("next_day with an unknown day name should raise ILLEGAL_DAY_OF_WEEK")
	}
}

func TestUnixConversionsRoundTripThroughTheEpoch(t *testing.T) {
	if got := apply(t, "unix_timestamp", frame.Str("1970-01-02 00:00:00")).I; got != 86400 {
		t.Errorf("unix_timestamp = %d, want 86400", got)
	}
	if got := apply(t, "from_unixtime", frame.Int(86400)).String(); got != "1970-01-02 00:00:00" {
		t.Errorf("from_unixtime(86400) = %q", got)
	}
	if got := apply(t, "unix_seconds", ts("2026-01-02T03:04:05Z")).I; got <= 0 {
		t.Errorf("unix_seconds = %d, want a positive epoch count", got)
	}
	if got := apply(t, "timestamp_millis", frame.Int(1000)).String(); !strings.HasPrefix(got, "1970-01-01T00:00:01") {
		t.Errorf("timestamp_millis(1000) = %s, want the epoch second", got)
	}
	if got := apply(t, "unix_date", d("1970-01-02T00:00:00Z")).I; got != 1 {
		t.Errorf("unix_date(day one) = %d, want 1", got)
	}
	if got := apply(t, "date_from_unix_date", frame.Int(1)).String(); got != "1970-01-02" {
		t.Errorf("date_from_unix_date(1) = %s, want 1970-01-02", got)
	}
}

func TestZoneConversionReadsAndWritesUTC(t *testing.T) {
	noon := ts("2026-06-01T12:00:00Z")
	got := apply(t, "from_utc_timestamp", noon, lit("America/New_York")).String()
	// June is daylight time in New York: four hours behind.
	if !strings.HasPrefix(got, "2026-06-01T08:00") {
		t.Errorf("from_utc_timestamp(noon, New York) = %s, want 08:00", got)
	}
	back := apply(t, "to_utc_timestamp", frame.Str("2026-06-01 12:00:00"), lit("America/New_York")).String()
	if !strings.Contains(back, "16:00") {
		t.Errorf("to_utc_timestamp(noon wall clock in New York) = %s, want 16:00Z", back)
	}
	// An unknown zone is an error rather than a guess.
	if _, err := Apply(Call{Fn: "convert_tz", Args: []Arg{lit("Mars/Olympus"), lit("UTC")}}, noon, nil, map[string]int{}); err == nil {
		t.Error("an unknown zone should raise")
	}
}

func TestIfChoosesOnTruthyAndNullGoesToElse(t *testing.T) {
	if got := apply(t, "if", frame.Bool(true), lit("high"), lit("low")).String(); got != "high" {
		t.Errorf("if(true, high, low) = %q", got)
	}
	if got := apply(t, "if", frame.Bool(false), lit("high"), lit("low")).String(); got != "low" {
		t.Errorf("if(false, high, low) = %q", got)
	}
	// Spark refuses a number where a boolean belongs.
	if _, err := Apply(Call{Fn: "if", Args: []Arg{lit("high"), lit("low")}}, frame.Float(150), nil, map[string]int{}); err == nil {
		t.Error("if(150, ...) should raise a type error")
	}
	// if(null, a, b) is b in Spark: null is not true.
	got := apply(t, "if", frame.NullOf(frame.KindBool), lit(1), lit(2))
	if got.I != 2 {
		t.Errorf("if(null, 1, 2) = %+v, want 2", got)
	}
}

func TestTypeofNamesSparkTypes(t *testing.T) {
	for _, c := range []struct {
		v    frame.Value
		want string
	}{
		{frame.Int(1), "int"},
		{frame.Float(1), "double"},
		{frame.Bool(true), "boolean"},
		{frame.Str("x"), "string"},
		{d("2026-01-01T00:00:00Z"), "date"},
		{frame.NullOf(frame.KindInt), "void"},
	} {
		if got := apply(t, "typeof", c.v).String(); got != c.want {
			t.Errorf("typeof = %q, want %q", got, c.want)
		}
	}
}

func TestRegexpExtractionFamily(t *testing.T) {
	s := frame.Str("order 12345 shipped")
	// The default index is capture group one, so the pattern must group — an
	// ungrouped pattern with idx=1 has no such group and answers "".
	if got := apply(t, "regexp_extract", s, lit(`([0-9]+)`)).String(); got != "12345" {
		t.Errorf("regexp_extract default group = %q, want 12345", got)
	}
	if got := apply(t, "regexp_extract", frame.Str("ab"), lit("(a)(b)"), lit(2)).String(); got != "b" {
		t.Errorf("regexp_extract group 2 = %q, want b", got)
	}
	if got := apply(t, "regexp_count", frame.Str("a1b22c333"), lit(`[0-9]+`)).I; got != 3 {
		t.Errorf("regexp_count = %d, want 3", got)
	}
	if got := apply(t, "regexp_instr", s, lit("[0-9]+")).I; got != 7 {
		t.Errorf("regexp_instr = %d, want 7 (1-based)", got)
	}
	if got := apply(t, "regexp_substr", s, lit("([0-9]+)")).String(); got != "12345" {
		t.Errorf("regexp_substr = %q", got)
	}
}

func TestParseURLExtractsEachPart(t *testing.T) {
	u := frame.Str("https://user:pass@example.com:8080/path/page?q=hello#frag")
	for arg, want := range map[string]string{
		"HOST":      "example.com",
		"PROTOCOL":  "https",
		"PATH":      "/path/page",
		"QUERY":     "q=hello",
		"REF":       "frag",
		"AUTHORITY": "user:pass@example.com:8080",
		"USERINFO":  "user:pass",
		"FILE":      "/path/page?q=hello",
	} {
		if got := apply(t, "parse_url", u, lit(arg)).String(); got != want {
			t.Errorf("parse_url(%s) = %q, want %q", arg, got, want)
		}
	}
	if got := apply(t, "parse_url", u, lit("QUERY"), lit("q")).String(); got != "hello" {
		t.Errorf("parse_url(QUERY, q) = %q, want hello", got)
	}
	// Spark's part names are case-sensitive and PORT is not one of them.
	for _, part := range []string{"host", "PORT"} {
		if got := apply(t, "parse_url", u, lit(part)); !got.Null {
			t.Errorf("parse_url(%s) = %q, want null", part, got.String())
		}
	}
}

func TestMaskHidesShapeByCharacterClass(t *testing.T) {
	if got := apply(t, "mask", frame.Str("Ada-42")).String(); got != "Xxx-nn" {
		t.Errorf("mask(Ada-42) = %q, want Xxx-nn", got)
	}
	if got := apply(t, "mask", frame.Str("a1"), lit("#"), lit("#"), lit("#")).String(); got != "##" {
		t.Errorf("mask with explicit characters = %q, want ##", got)
	}
}

func TestSha1MatchesTheKnownDigest(t *testing.T) {
	want := "a9993e364706816aba3e25717850c26c9cd0d89d"
	for _, fn := range []string{"sha", "sha1"} {
		if got := apply(t, fn, frame.Str("abc")).String(); got != want {
			t.Errorf("%s(abc) = %s, want %s", fn, got, want)
		}
	}
}

func TestHexOfAnIntegerReadsItsDigitsNotItsBytes(t *testing.T) {
	if got := apply(t, "hex", frame.Int(255)).String(); got != "FF" {
		t.Errorf("hex(255) = %s, want FF", got)
	}
	if got := apply(t, "hex", frame.Str("AB")).String(); got != "4142" {
		t.Errorf("hex('AB') = %s, want 4142 (each byte)", got)
	}
}

func TestModFollowsTheDividendAndShiftsAreInteger(t *testing.T) {
	if got := apply(t, "mod", frame.Int(-7), lit(3)).I; got != -1 {
		t.Errorf("mod(-7, 3) = %d, want -1", got)
	}
	if got := apply(t, "shiftleft", frame.Int(1), lit(3)).I; got != 8 {
		t.Errorf("shiftleft(1, 3) = %d, want 8", got)
	}
	if got := apply(t, "shiftrightunsigned", frame.Int(-1), lit(60)).I; got != 15 {
		t.Errorf("shiftrightunsigned(-1, 60) = %d, want 15", got)
	}
	// .String() rather than .F: pmod of two integers is an integer now, and
	// reading the float field of an integer value gives zero whatever the
	// answer was. The value is what this asserts; which field carries it is
	// the thing that changed.
	if got := apply(t, "pmod", frame.Int(-7), lit(3)).String(); got != "2" {
		t.Errorf("pmod(-7, 3) = %s, want 2", got)
	}
	if got := apply(t, "pmod", frame.Int(-7), lit(3)).Kind; got != frame.KindInt {
		t.Errorf("pmod of two integers answered %v, want an integer", got)
	}
}

// The generators are nondeterministic by design; only their shape is asserted.
func TestGeneratorsProduceWellFormedValues(t *testing.T) {
	u := apply(t, "uuid", frame.NullOf(frame.KindString)).String()
	if len(u) != 36 || strings.Count(u, "-") != 4 {
		t.Errorf("uuid() = %q, which is not a v4 rendering", u)
	}
	// rand needs a seed, and a seeded rand is Spark's own sequence: rand(42) is
	// 0.619189370225301 for the first row, as the conformance suite also pins.
	if _, err := Apply(Call{Fn: "rand"}, frame.NullOf(frame.KindInt), nil, map[string]int{}); err == nil {
		t.Error("rand() without a seed should be refused")
	}
	ResetRandom()
	first := apply(t, "rand", frame.NullOf(frame.KindInt), lit(42)).F
	if math.Abs(first-0.619189370225301) > 1e-12 {
		t.Errorf("rand(42) = %v, want Spark's 0.619189370225301", first)
	}
	if second := apply(t, "rand", frame.NullOf(frame.KindInt), lit(42)).F; second == first {
		t.Errorf("rand(42) repeated %v instead of advancing", second)
	}
	ResetRandom()
	if again := apply(t, "rand", frame.NullOf(frame.KindInt), lit(42)).F; again != first {
		t.Errorf("rand(42) after a reset = %v, want %v", again, first)
	}
}

// The try_ family turns an arithmetic edge into a filterable null instead of
// an infinity or a failed run.
func TestTryArithmeticNullsTheEdgeCases(t *testing.T) {
	if got := apply(t, "try_divide", frame.Float(1), lit(0)); !got.Null {
		t.Errorf("try_divide(1, 0) = %v, want null", got.String())
	}
	if got := apply(t, "try_divide", frame.Float(1), lit(4)).F; got != 0.25 {
		t.Errorf("try_divide(1, 4) = %v, want 0.25", got)
	}
	if got := apply(t, "try_multiply", frame.Float(3), lit(2)).F; got != 6 {
		t.Errorf("try_multiply(3, 2) = %v, want 6", got)
	}
	if got := apply(t, "try_to_timestamp", frame.Str("not a date")); !got.Null {
		t.Errorf("try_to_timestamp(garbage) = %v, want null", got.String())
	}
	if got := apply(t, "timestamp_seconds", frame.Int(86400)).String(); !strings.HasPrefix(got, "1970-01-02") {
		t.Errorf("timestamp_seconds(86400) = %s, want the epoch's second day", got)
	}
	if got := apply(t, "current_timezone", frame.NullOf(frame.KindString)).String(); got != "UTC" {
		t.Errorf("current_timezone = %q, want UTC (the pinned session zone)", got)
	}
}

// ---- tier one -------------------------------------------------------------

func TestCastRoutesToTheNamedTypeConversion(t *testing.T) {
	if got := apply(t, "cast", frame.Str("42"), lit("bigint")).I; got != 42 {
		t.Errorf("cast('42', 'bigint') = %v", got)
	}
	if got := apply(t, "cast", frame.Int(7), lit("string")).String(); got != "7" {
		t.Errorf("cast(7, 'string') = %q", got)
	}
	// An unknown type is a typed refusal naming the type, not a silent string.
	if _, err := Apply(Call{Fn: "cast", Args: []Arg{lit("wibble")}},
		frame.Str("x"), nil, map[string]int{}); err == nil ||
		!strings.Contains(err.Error(), "UNKNOWN_TYPE") {
		t.Errorf("expected UNKNOWN_TYPE, got %v", err)
	}
}

func TestDateAndMonthNamesAreShortForms(t *testing.T) {
	mon := d("2026-08-24T00:00:00Z")
	if got := apply(t, "dayname", mon).String(); got != "Mon" {
		t.Errorf("dayname(Monday) = %q, want Mon", got)
	}
	if got := apply(t, "monthname", mon).String(); got != "Aug" {
		t.Errorf("monthname(August) = %q, want Aug", got)
	}
}

func TestDateTruncTruncatesDownToEachUnit(t *testing.T) {
	at := ts("2026-08-24T13:14:15Z")
	cases := []struct{ unit, want string }{
		{"YEAR", "2026-01-01"}, {"QUARTER", "2026-07-01"},
		{"MONTH", "2026-08-01"}, {"WEEK", "2026-08-24"},
		{"DAY", "2026-08-24"},
	}
	for _, c := range cases {
		got := apply(t, "date_trunc", at, lit(c.unit)).String()
		if !strings.HasPrefix(got, c.want) {
			t.Errorf("date_trunc(%s) = %s, want %s", c.unit, got, c.want)
		}
	}
	// The week containing Monday 24 Aug starts that day.
	hourly := apply(t, "date_trunc", at, lit("HOUR")).String()
	if !strings.Contains(hourly, "13:00") {
		t.Errorf("date_trunc(HOUR) = %s, want the hour floor", hourly)
	}
}

func TestRegexpLikeFamilyAnswersBooleanPresence(t *testing.T) {
	s := frame.Str("order 12345")
	for _, fn := range []string{"regexp_like", "rlike", "regexp"} {
		if !apply(t, fn, s, lit("[0-9]+")).B {
			t.Errorf("%s did not match digits", fn)
		}
		if apply(t, fn, frame.Str("none"), lit("[0-9]+")).B {
			t.Errorf("%s matched where there was nothing to match", fn)
		}
	}
}

func TestConvertTimezoneBothArgumentForms(t *testing.T) {
	at := ts("2026-06-01T12:00:00Z")
	// Two-argument form: the timestamp reads as UTC, answered in the target.
	got := apply(t, "convert_timezone", at, lit("America/New_York")).String()
	if !strings.HasPrefix(got, "2026-06-01T08:00") {
		t.Errorf("convert_timezone(noon UTC → New York) = %s, want 08:00", got)
	}
	// Three-argument form: the wall clock reads as being in the source zone.
	local := frame.Str("2026-06-01 12:00:00")
	got = apply(t, "convert_timezone", local, lit("America/New_York"), lit("UTC")).String()
	if !strings.HasPrefix(got, "2026-06-01T16:00") {
		t.Errorf("convert_timezone(noon NY → UTC) = %s, want 16:00", got)
	}
}

func TestAssertTrueAndRaiseErrorStopTheRunOnDemand(t *testing.T) {
	if got := apply(t, "assert_true", frame.Bool(true)); !got.Null {
		t.Error("assert_true(true) should answer null")
	}
	if _, err := Apply(Call{Fn: "assert_true"}, frame.Bool(false), nil, map[string]int{}); err == nil ||
		!strings.Contains(err.Error(), "ASSERT_FAILED") {
		t.Errorf("assert_true(false): expected ASSERT_FAILED, got %v", err)
	}
	if _, err := Apply(Call{Fn: "raise_error"}, frame.Str("bad row"), nil, map[string]int{}); err == nil ||
		!strings.Contains(err.Error(), "bad row") {
		t.Errorf("raise_error should carry its message, got %v", err)
	}
}

// Spark 4 runs ANSI on by default: cast('abc' as int) is an error and only
// try_cast tolerates it. The two answer the same for input they can both read.
func TestCastRaisesAndTryCastAnswersNullOnMalformedInput(t *testing.T) {
	for _, fn := range []string{"cast", "try_cast"} {
		if got := apply(t, fn, frame.Str("42"), lit("int")); got.I != 42 {
			t.Errorf("%s('42','int') = %v, want 42", fn, got)
		}
	}
	for _, bad := range []struct{ in, to string }{
		{"abc", "int"}, {"42", "boolean"}, {"nonsense", "date"}, {"99999999999", "int"},
	} {
		if _, err := Apply(Call{Fn: "cast", Args: []Arg{lit(bad.to)}}, frame.Str(bad.in), nil, map[string]int{}); err == nil {
			t.Errorf("cast(%q as %s) should raise", bad.in, bad.to)
		}
		if got := apply(t, "try_cast", frame.Str(bad.in), lit(bad.to)); !got.Null {
			t.Errorf("try_cast(%q as %s) = %v, want NULL", bad.in, bad.to, got)
		}
	}
}

// The group check this replaced refused a date: to_date lives in the datetime
// group, so cast(x,'date') was an unknown type while every numeric was fine.
func TestCastReachesDateAndTimestampAndTheSpellingPairs(t *testing.T) {
	if got := apply(t, "try_cast", frame.Str("2026-09-02"), lit("date")); got.Null {
		t.Error("try_cast to date = NULL, want a date")
	}
	if got := apply(t, "try_cast", frame.Str("nonsense"), lit("date")); !got.Null {
		t.Errorf("try_cast('nonsense','date') = %v, want NULL", got)
	}
	if got := apply(t, "try_cast", frame.Str("2026-09-02 10:11:12"), lit("timestamp")); got.Null {
		t.Error("try_cast to timestamp = NULL, want a timestamp")
	}
	// Spark treats each pair as one type.
	for _, pair := range [][2]string{{"int", "integer"}, {"bigint", "long"}, {"boolean", "bool"}} {
		a := apply(t, "cast", frame.Str("1"), lit(pair[0]))
		b := apply(t, "cast", frame.Str("1"), lit(pair[1]))
		if a.Kind != b.Kind || a.I != b.I {
			t.Errorf("cast to %q and %q disagree: %v vs %v", pair[0], pair[1], a, b)
		}
	}
}

// A cast's result type is its argument, not its name. Registered as a string
// function, cast reported every target as a string, so a document casting to
// bigint got an integer value in a column the schema called a string.
func TestCastReportsTheKindItActuallyProduces(t *testing.T) {
	for _, c := range []struct {
		typeName string
		want     frame.Kind
	}{
		{"int", frame.KindInt},
		{"bigint", frame.KindInt},
		{"double", frame.KindFloat},
		{"boolean", frame.KindBool},
		{"date", frame.KindDate},
		{"timestamp", frame.KindTimestamp},
		{"string", frame.KindString},
	} {
		for _, fn := range []string{"cast", "try_cast"} {
			got, ok := KindFor(fn, frame.KindString, lit(c.typeName))
			if !ok {
				t.Errorf("%s to %q: not resolvable", fn, c.typeName)
				continue
			}
			if got != c.want {
				t.Errorf("%s to %q reports %v, want %v", fn, c.typeName, got, c.want)
			}
		}
	}
}

func TestCastStillRefusesATypeItHasNoConversionFor(t *testing.T) {
	if _, err := Apply(Call{Fn: "try_cast", Args: []Arg{lit("wibble")}},
		frame.Str("x"), nil, map[string]int{}); err == nil {
		t.Error("try_cast to an unknown type must be refused")
	}
}
