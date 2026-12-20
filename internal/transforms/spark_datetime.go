package transforms

// Dates and timestamps, held to Spark 4.2 in ANSI mode.
//
// What changed from the first datetime tier, and why it is here and not in
// datetime.go: a string that is not a date is an error (to_date('2026-02-30')
// stops the run, try_to_date answers null), a pattern is a java.time pattern
// (spark_javatime.go), make_date and next_day raise on bad input rather than
// answering null, and the clock functions are fixed at run start.
//
// The session zone is pinned to UTC, so every timestamp here is an instant
// read in UTC. current_date, current_timestamp and now answer the time the run
// started, not the time the row was reached: Spark evaluates them once per
// query, and a document that stamped each row with the moment it was
// processed would produce rows that disagree about when "now" was.

import (
	"fmt"
	"math"
	"math/big"
	"math/bits"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/xogtatech/artio-etl/internal/frame"
)

var (
	runClockMu sync.RWMutex
	runClock   = time.Now().UTC().Truncate(time.Microsecond)
)

// SetRunStart pins the instant current_timestamp, now and current_date answer.
// A runner calls it once as a run begins; until it does, the clock is the
// moment the process started, which is the same for every row and every
// function in it.
func SetRunStart(t time.Time) {
	runClockMu.Lock()
	runClock = t.UTC().Truncate(time.Microsecond)
	runClockMu.Unlock()
}

// RunStart is the instant the clock functions answer.
func RunStart() time.Time {
	runClockMu.RLock()
	defer runClockMu.RUnlock()
	return runClock
}

// timeArg is the implicit cast a datetime function makes of its first
// argument: dates and timestamps pass, a string is read the way CAST reads it
// and refused when Spark would refuse it, and anything else is a type error.
func timeArg(v frame.Value) (time.Time, error) {
	switch v.Kind {
	case frame.KindDate, frame.KindTimestamp, frame.KindString:
		return needTimestamp(v)
	}
	return time.Time{}, fmt.Errorf("DATATYPE_MISMATCH: expected a date or timestamp, found %s", v.Kind)
}

func timeFromResolved(a resolved) (time.Time, error) {
	return timeArg(a.value())
}

func dateArg(v frame.Value) (time.Time, error) {
	switch v.Kind {
	case frame.KindDate, frame.KindTimestamp:
		return dateOnly(v.T), nil
	case frame.KindString:
		return needDate(v)
	}
	return time.Time{}, fmt.Errorf("DATATYPE_MISMATCH: expected a date, found %s", v.Kind)
}

func isLastDayOfMonth(t time.Time) bool { return t.AddDate(0, 0, 1).Day() == 1 }

// sparkMonthsBetween is DateTimeUtils.monthsBetween.
func sparkMonthsBetween(a, b time.Time, roundOff bool) float64 {
	a, b = a.UTC(), b.UTC()
	monthDiff := float64((a.Year()-b.Year())*12 + int(a.Month()) - int(b.Month()))
	if a.Day() == b.Day() || (isLastDayOfMonth(a) && isLastDayOfMonth(b)) {
		return monthDiff
	}
	micros := func(t time.Time) int64 {
		return int64(t.Hour())*3600e6 + int64(t.Minute())*60e6 + int64(t.Second())*1e6 + int64(t.Nanosecond()/1000)
	}
	secondsInMonth := float64(31 * 86400)
	diff := float64(a.Day()-b.Day())*86400 + float64(micros(a)-micros(b))/1e6
	r := monthDiff + diff/secondsInMonth
	if roundOff {
		return math.Round(r*1e8) / 1e8
	}
	return r
}

func addMonthsClamped(t time.Time, n int) time.Time {
	y, m, d := t.Date()
	first := time.Date(y, m+time.Month(n), 1, t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
	last := time.Date(first.Year(), first.Month()+1, 0, 0, 0, 0, 0, time.UTC).Day()
	if d > last {
		d = last
	}
	return time.Date(first.Year(), first.Month(), d, t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
}

// timestampAdd applies a timestampadd unit. The units are the eleven Spark
// takes as bare keywords (plurals are not among them), and the arithmetic is
// checked the way Spark checks it: a quantity whose microseconds overflow, or a
// result outside years 1..9999, is an error rather than a wrapped answer.
func timestampAdd(t time.Time, unit string, n int64) (time.Time, error) {
	overflow := func() (time.Time, error) {
		return time.Time{}, fmt.Errorf("DATETIME_OVERFLOW: datetime operation overflow: add %dL %s to TIMESTAMP '%s'",
			n, strings.ToUpper(unit), t.UTC().Format("2006-01-02 15:04:05"))
	}
	micros := func(per int64) (time.Time, error) {
		hi, lo := bits.Mul64(uint64(abs64(n)), uint64(per)) // #nosec G115 -- magnitudes in uint64 (abs64 of MinInt64 is exactly 2^63) into a checked 128-bit product
		if hi != 0 || lo > math.MaxInt64 {
			return overflow()
		}
		delta := int64(lo)
		if n < 0 {
			delta = -delta
		}
		base := t.UnixMicro()
		sum := base + delta
		if (delta > 0 && sum < base) || (delta < 0 && sum > base) {
			return overflow()
		}
		r := time.UnixMicro(sum).UTC()
		if r.Year() < 1 || r.Year() > 9999 {
			return overflow()
		}
		return r, nil
	}
	months := func(per int64) (time.Time, error) {
		if abs64(n) > 12*10000/per+1 {
			return overflow()
		}
		r := addMonthsClamped(t, int(n*per))
		if r.Year() < 1 || r.Year() > 9999 {
			return overflow()
		}
		return r, nil
	}
	switch strings.ToUpper(unit) {
	case "YEAR":
		return months(12)
	case "QUARTER":
		return months(3)
	case "MONTH":
		return months(1)
	case "WEEK":
		return micros(7 * 86400e6)
	case "DAY", "DAYOFYEAR":
		return micros(86400e6)
	case "HOUR":
		return micros(3600e6)
	case "MINUTE":
		return micros(60e6)
	case "SECOND":
		return micros(1e6)
	case "MILLISECOND":
		return micros(1e3)
	case "MICROSECOND":
		return micros(1)
	}
	return time.Time{}, fmt.Errorf("INVALID_PARAMETER_VALUE.DATETIME_UNIT: %q is not a unit timestampadd takes", unit)
}

func abs64(n int64) int64 {
	if n < 0 {
		return -n
	}
	return n
}

func packedMonth(t time.Time) int64 { return (int64(t.Year())*12 + int64(t.Month()) - 1) }

// timestampDiff counts whole units from a to b, truncating toward zero, as
// java.time's LocalDateTime.until does.
func timestampDiff(a, b time.Time, unit string) (int64, error) {
	a, b = a.UTC(), b.UTC()
	timeOfDay := func(t time.Time) int64 {
		return int64(t.Hour())*3600e6 + int64(t.Minute())*60e6 + int64(t.Second())*1e6 + int64(t.Nanosecond()/1000)
	}
	endDate := dateOnly(b)
	startDate := dateOnly(a)
	if endDate.After(startDate) && timeOfDay(b) < timeOfDay(a) {
		endDate = endDate.AddDate(0, 0, -1)
	} else if endDate.Before(startDate) && timeOfDay(b) > timeOfDay(a) {
		endDate = endDate.AddDate(0, 0, 1)
	}
	months := func() int64 {
		p1 := packedMonth(startDate)*32 + int64(startDate.Day())
		p2 := packedMonth(endDate)*32 + int64(endDate.Day())
		return (p2 - p1) / 32
	}
	days := func() int64 { return int64(math.Round(endDate.Sub(startDate).Hours() / 24)) }
	micros := b.UnixMicro() - a.UnixMicro()
	switch strings.ToUpper(unit) {
	case "YEAR":
		return months() / 12, nil
	case "QUARTER":
		return months() / 3, nil
	case "MONTH":
		return months(), nil
	case "WEEK":
		return days() / 7, nil
	case "DAY":
		return days(), nil
	case "HOUR":
		return micros / 3600e6, nil
	case "MINUTE":
		return micros / 60e6, nil
	case "SECOND":
		return micros / 1e6, nil
	case "MILLISECOND":
		return micros / 1e3, nil
	case "MICROSECOND":
		return micros, nil
	}
	return 0, fmt.Errorf("INVALID_PARAMETER_VALUE.DATETIME_UNIT: %q is not a unit timestampdiff takes", unit)
}

// truncDate is the shared core of trunc and date_trunc for the date-sized
// units; the time-sized ones are date_trunc's alone.
func truncTo(t time.Time, unit string, allowTime bool) (time.Time, bool) {
	u := t.UTC()
	switch strings.ToUpper(strings.TrimSpace(unit)) {
	case "YEAR", "YYYY", "YY":
		return time.Date(u.Year(), 1, 1, 0, 0, 0, 0, time.UTC), true
	case "QUARTER":
		return time.Date(u.Year(), time.Month((int(u.Month())-1)/3*3+1), 1, 0, 0, 0, 0, time.UTC), true
	case "MONTH", "MM", "MON":
		return time.Date(u.Year(), u.Month(), 1, 0, 0, 0, 0, time.UTC), true
	case "WEEK":
		d := u.AddDate(0, 0, -((int(u.Weekday()) + 6) % 7))
		return time.Date(d.Year(), d.Month(), d.Day(), 0, 0, 0, 0, time.UTC), true
	}
	if !allowTime {
		return time.Time{}, false
	}
	switch strings.ToUpper(strings.TrimSpace(unit)) {
	case "DAY", "DD":
		return time.Date(u.Year(), u.Month(), u.Day(), 0, 0, 0, 0, time.UTC), true
	case "HOUR":
		return time.Date(u.Year(), u.Month(), u.Day(), u.Hour(), 0, 0, 0, time.UTC), true
	case "MINUTE":
		return time.Date(u.Year(), u.Month(), u.Day(), u.Hour(), u.Minute(), 0, 0, time.UTC), true
	case "SECOND":
		return time.Date(u.Year(), u.Month(), u.Day(), u.Hour(), u.Minute(), u.Second(), 0, time.UTC), true
	case "MILLISECOND":
		return u.Truncate(time.Millisecond), true
	case "MICROSECOND":
		return u.Truncate(time.Microsecond), true
	}
	return time.Time{}, false
}

// secondsOf reads a seconds argument (an integer, decimal or double) as
// microseconds.
func microsOfSeconds(v frame.Value) (int64, bool) {
	r, ok := ratOf(v)
	if !ok {
		return 0, false
	}
	r.Mul(r, big.NewRat(1_000_000, 1))
	if !r.IsInt() {
		q := new(big.Int).Div(r.Num(), r.Denom())
		return q.Int64(), true
	}
	return r.Num().Int64(), true
}

// makeTimestamp is make_timestamp's field arithmetic.
func makeTimestamp(o frame.Value, args []resolved, ntz bool) (frame.Value, error) {
	if len(args) < 5 {
		return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: make_timestamp needs year, month, day, hour, minute and second")
	}
	ints := make([]int64, 5)
	vals := append([]frame.Value{o}, make([]frame.Value, 0, 5)...)
	for _, a := range args[:5] {
		vals = append(vals, a.value())
	}
	for i := 0; i < 5; i++ {
		n, ok := argInt(resolved{val: vals[i]})
		if !ok {
			return frame.Value{}, fmt.Errorf("ARGUMENT_TYPE: make_timestamp needs integer fields")
		}
		ints[i] = n
	}
	year, month, day, hour, minute := ints[0], ints[1], ints[2], ints[3], ints[4]
	micros, ok := microsOfSeconds(vals[5])
	if !ok {
		return frame.Value{}, fmt.Errorf("ARGUMENT_TYPE: make_timestamp needs a numeric seconds field")
	}
	bad := func(field string, v int64) error {
		return fmt.Errorf("DATETIME_FIELD_OUT_OF_BOUNDS: invalid value for %s: %d", field, v)
	}
	switch {
	case month < 1 || month > 12:
		return frame.Value{}, bad("MonthOfYear", month)
	case day < 1 || day > 31:
		return frame.Value{}, bad("DayOfMonth", day)
	case hour < 0 || hour > 23:
		return frame.Value{}, bad("HourOfDay", hour)
	case minute < 0 || minute > 59:
		return frame.Value{}, bad("MinuteOfHour", minute)
	case micros < 0 || micros > 60_000_000 || (micros == 60_000_000 && false):
		return frame.Value{}, bad("SecondOfMinute", micros/1_000_000)
	}
	extra := time.Duration(0)
	if micros >= 60_000_000 {
		if micros != 60_000_000 {
			return frame.Value{}, bad("SecondOfMinute", micros/1_000_000)
		}
		extra, micros = time.Minute, 0
	}
	if year < 1 {
		return frame.Value{}, fmt.Errorf("DATETIME_FIELD_OUT_OF_BOUNDS: invalid value for Year: %d", year)
	}
	d := time.Date(int(year), time.Month(month), int(day), 0, 0, 0, 0, time.UTC)
	if d.Day() != int(day) {
		return frame.Value{}, fmt.Errorf("DATETIME_FIELD_OUT_OF_BOUNDS: invalid date '%d-%02d-%02d'", year, month, day)
	}
	loc := time.UTC
	if !ntz && len(args) > 5 && !args[5].isNull() {
		l, err := time.LoadLocation(strings.TrimSpace(args[5].asString()))
		if err != nil {
			return frame.Value{}, fmt.Errorf("INVALID_TIMEZONE: %q is not a time zone", args[5].asString())
		}
		loc = l
	}
	wall := time.Date(int(year), time.Month(month), int(day), int(hour), int(minute), 0, 0, loc)
	return frame.Time(wall.Add(time.Duration(micros)*time.Microsecond + extra).UTC()), nil
}

func init() {
	// ---- reading ------------------------------------------------------------
	// to_date and to_timestamp read a string with a pattern when given one and
	// as a CAST otherwise, and raise on text that does not fit. The try_ forms
	// answer null instead.
	parseWith := func(o frame.Value, args []resolved, toDate bool) (frame.Value, error) {
		kind := frame.KindTimestamp
		if toDate {
			kind = frame.KindDate
		}
		// An integer read with a pattern is read as its digits: Spark casts the
		// operand to string before parsing it, and a mainframe PIC 9(8) date
		// (20260315) arrives as an integer. Without a pattern the cast below
		// is the date cast, which refuses a number.
		if len(args) > 0 && o.Kind == frame.KindInt {
			o = frame.Str(strconv.FormatInt(o.I, 10))
		}
		if len(args) > 0 && o.Kind == frame.KindString {
			t, err := parseJava(o.S, args[0].asString())
			if err != nil {
				return frame.Value{}, err
			}
			if toDate {
				return frame.Date(dateOnly(t)), nil
			}
			return frame.Time(t), nil
		}
		target, _ := parseCastTarget(map[bool]string{true: "date", false: "timestamp"}[toDate])
		if o.Kind == frame.KindInt || o.Kind == frame.KindFloat || o.Kind == frame.KindDecimal || o.Kind == frame.KindBool {
			if toDate {
				return frame.Value{}, fmt.Errorf("DATATYPE_MISMATCH: to_date cannot read a %s", o.Kind)
			}
		}
		v, err := castValue(o, target)
		if err != nil {
			return frame.NullOf(kind), err
		}
		return v, nil
	}
	lenient := func(f func(frame.Value, []resolved) (frame.Value, error), kind frame.Kind) Fn {
		return func(o frame.Value, args []resolved) (frame.Value, error) {
			v, err := f(o, args)
			if err != nil {
				return frame.NullOf(kind), nil
			}
			return v, nil
		}
	}
	toDate := func(o frame.Value, args []resolved) (frame.Value, error) { return parseWith(o, args, true) }
	toTS := func(o frame.Value, args []resolved) (frame.Value, error) { return parseWith(o, args, false) }
	register("to_date", "datetime", frame.KindDate, false, toDate)
	register("try_to_date", "datetime", frame.KindDate, false, lenient(toDate, frame.KindDate))
	register("to_timestamp", "datetime", frame.KindTimestamp, false, toTS)
	register("to_timestamp_ltz", "datetime", frame.KindTimestamp, false, toTS)
	register("to_timestamp_ntz", "datetime", frame.KindTimestamp, false, toTS)
	register("try_to_timestamp", "datetime", frame.KindTimestamp, false, lenient(toTS, frame.KindTimestamp))

	// ---- writing ------------------------------------------------------------
	register("date_format", "datetime", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: date_format needs a pattern")
		}
		t, err := timeArg(o)
		if err != nil {
			return frame.Value{}, err
		}
		s, err := formatJava(t, args[0].asString())
		if err != nil {
			return frame.Value{}, err
		}
		return frame.Str(s), nil
	})
	register("from_unixtime", "datetime", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		sec, ok := argInt(resolved{val: o})
		if !ok {
			return frame.Value{}, fmt.Errorf("DATATYPE_MISMATCH: from_unixtime needs a number of seconds")
		}
		pattern := "yyyy-MM-dd HH:mm:ss"
		if len(args) > 0 {
			pattern = args[0].asString()
		}
		s, err := formatJava(time.Unix(sec, 0).UTC(), pattern)
		if err != nil {
			return frame.Value{}, err
		}
		return frame.Str(s), nil
	})

	unixTimestamp := func(o frame.Value, args []resolved) (frame.Value, error) {
		switch o.Kind {
		case frame.KindDate, frame.KindTimestamp:
			return frame.Int(o.T.UTC().Unix()), nil
		case frame.KindString:
			pattern := "yyyy-MM-dd HH:mm:ss"
			if len(args) > 0 {
				pattern = args[0].asString()
			}
			t, err := parseJava(o.S, pattern)
			if err != nil {
				return frame.Value{}, err
			}
			return frame.Int(t.Unix()), nil
		}
		return frame.Value{}, fmt.Errorf("DATATYPE_MISMATCH: unix_timestamp cannot read a %s", o.Kind)
	}
	register("unix_timestamp", "datetime", frame.KindInt, false, unixTimestamp)
	register("to_unix_timestamp", "datetime", frame.KindInt, false, unixTimestamp)

	// unix_seconds, unix_millis and unix_micros want a timestamp; Spark refuses
	// a string here even though most datetime functions would read one.
	needTS := func(name string, f func(time.Time) int64) {
		register(name, "datetime", frame.KindInt, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
			if o.Kind != frame.KindTimestamp {
				return frame.Value{}, fmt.Errorf("DATATYPE_MISMATCH: %s needs a timestamp, found %s", name, o.Kind)
			}
			return frame.Int(f(o.T.UTC())), nil
		})
	}
	needTS("unix_seconds", func(t time.Time) int64 { return t.Unix() })
	needTS("unix_millis", func(t time.Time) int64 { return t.UnixMilli() })
	needTS("unix_micros", func(t time.Time) int64 { return t.UnixMicro() })
	register("unix_date", "datetime", frame.KindInt, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		if o.Kind != frame.KindDate {
			return frame.Value{}, fmt.Errorf("DATATYPE_MISMATCH: unix_date needs a date, found %s", o.Kind)
		}
		// Floor division of Unix seconds: a time.Duration (Sub) saturates
		// about 292 years from 1970.
		return frame.Int(floorDiv(o.T.Unix(), 86400)), nil
	})

	// ---- the clock ----------------------------------------------------------
	nowFn := func(_ frame.Value, _ []resolved) (frame.Value, error) { return frame.Time(RunStart()), nil }
	register("current_timestamp", "datetime", frame.KindTimestamp, true, nowFn)
	register("now", "datetime", frame.KindTimestamp, true, nowFn)
	register("localtimestamp", "datetime", frame.KindTimestamp, true, nowFn)
	dateNow := func(_ frame.Value, _ []resolved) (frame.Value, error) { return frame.Date(dateOnly(RunStart())), nil }
	register("current_date", "datetime", frame.KindDate, true, dateNow)
	register("curdate", "datetime", frame.KindDate, true, dateNow)

	// ---- fields -------------------------------------------------------------
	datePart := func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) == 0 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: date_part needs a field name")
		}
		t, err := timeArg(o)
		if err != nil {
			return frame.Value{}, err
		}
		field := strings.ToUpper(strings.TrimSpace(args[0].asString()))
		switch field {
		case "YEAR", "Y", "YEARS", "YR", "YRS":
			return frame.Int(int64(t.Year())), nil
		case "YEAROFWEEK":
			y, _ := t.ISOWeek()
			return frame.Int(int64(y)), nil
		case "QUARTER", "QTR":
			return frame.Int(int64((int(t.Month())-1)/3 + 1)), nil
		case "MONTH", "MON", "MONS", "MONTHS":
			return frame.Int(int64(t.Month())), nil
		case "WEEK", "W", "WEEKS":
			_, w := t.ISOWeek()
			return frame.Int(int64(w)), nil
		case "DAY", "D", "DAYS":
			return frame.Int(int64(t.Day())), nil
		case "DAYOFWEEK", "DOW":
			return frame.Int(int64(t.Weekday()) + 1), nil
		case "DAYOFWEEK_ISO", "DOW_ISO":
			return frame.Int((int64(t.Weekday())+6)%7 + 1), nil
		case "DOY":
			return frame.Int(int64(t.YearDay())), nil
		case "HOUR", "H", "HOURS", "HR", "HRS":
			return frame.Int(int64(t.Hour())), nil
		case "MINUTE", "M", "MIN", "MINS", "MINUTES":
			return frame.Int(int64(t.Minute())), nil
		case "SECOND", "S", "SEC", "SECONDS", "SECS":
			return frame.Decimal(int64(t.Second())*1_000_000+int64(t.Nanosecond()/1000), 6), nil
		}
		return frame.Value{}, fmt.Errorf("INVALID_EXTRACT_FIELD: %q is not a field date_part extracts", args[0].asString())
	}
	register("date_part", "datetime", frame.KindInt, false, datePart)
	register("datepart", "datetime", frame.KindInt, false, datePart)
	// extract(YEAR FROM x) is syntax in Spark and has no function form; here it
	// is the same call as date_part, the field a declared argument.
	register("extract", "datetime", frame.KindInt, false, datePart)

	// ---- truncation ---------------------------------------------------------
	register("date_trunc", "datetime", frame.KindTimestamp, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) == 0 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: date_trunc needs a unit")
		}
		t, err := timeArg(o)
		if err != nil {
			return frame.Value{}, err
		}
		u, ok := truncTo(t, args[0].asString(), true)
		if !ok {
			return frame.NullOf(frame.KindTimestamp), nil
		}
		return frame.Time(u), nil
	})
	register("trunc", "datetime", frame.KindDate, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) == 0 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: trunc needs a unit")
		}
		d, err := dateArg(o)
		if err != nil {
			return frame.Value{}, err
		}
		u, ok := truncTo(d, args[0].asString(), false)
		if !ok {
			return frame.NullOf(frame.KindDate), nil
		}
		return frame.Date(u), nil
	})

	// ---- arithmetic ---------------------------------------------------------
	register("datediff", "datetime", frame.KindInt, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) == 0 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: datediff needs a second date")
		}
		// datediff(unit, start, end) is Spark's TimestampDiff, declared on the
		// start with the unit and the end as its arguments.
		if len(args) == 2 {
			return registry["timestampdiff"].fn(o, args)
		}
		if len(args) > 2 {
			return frame.Value{}, fmt.Errorf("WRONG_NUM_ARGS: datediff takes (end, start) or (unit, start, end)")
		}
		end, err := dateArg(o)
		if err != nil {
			return frame.Value{}, err
		}
		start, err := dateArg(args[0].value())
		if err != nil {
			return frame.Value{}, err
		}
		return frame.Int(int64(math.Round(end.Sub(start).Hours() / 24))), nil
	})
	shift := func(name string, sign int) {
		register(name, "datetime", frame.KindDate, false, func(o frame.Value, args []resolved) (frame.Value, error) {
			if len(args) == 0 {
				return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: %s needs a number of days", name)
			}
			// date_add(unit, quantity, ts) is Spark's TimestampAdd; date_sub has
			// no such form.
			if len(args) == 2 && name == "date_add" {
				return registry["timestampadd"].fn(o, args)
			}
			if len(args) > 1 {
				return frame.Value{}, fmt.Errorf("WRONG_NUM_ARGS: %s takes a date and a number of days", name)
			}
			d, err := dateArg(o)
			if err != nil {
				return frame.Value{}, err
			}
			n := args[0].value()
			if n.Kind != frame.KindInt {
				return frame.Value{}, fmt.Errorf("DATATYPE_MISMATCH: %s needs an integer number of days, found %s", name, n.Kind)
			}
			if abs64(n.I) > 4_000_000 {
				return frame.Value{}, fmt.Errorf("DATETIME_OVERFLOW: datetime operation overflow: %s %d DAY to DATE '%s'", name, n.I, d.Format("2006-01-02"))
			}
			r := d.AddDate(0, 0, sign*int(n.I))
			if r.Year() < 1 || r.Year() > 9999 {
				return frame.Value{}, fmt.Errorf("DATETIME_OVERFLOW: datetime operation overflow: %s %d DAY to DATE '%s'", name, n.I, d.Format("2006-01-02"))
			}
			return frame.Date(r), nil
		})
	}
	shift("date_add", 1)
	shift("date_sub", -1)

	register("add_months", "datetime", frame.KindDate, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) == 0 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: add_months needs a number of months")
		}
		d, err := dateArg(o)
		if err != nil {
			return frame.Value{}, err
		}
		n, ok := argInt(args[0])
		if !ok {
			return frame.Value{}, fmt.Errorf("DATATYPE_MISMATCH: add_months needs an integer number of months")
		}
		return frame.Date(addMonthsClamped(d, int(n))), nil
	})
	register("last_day", "datetime", frame.KindDate, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		d, err := dateArg(o)
		if err != nil {
			return frame.Value{}, err
		}
		return frame.Date(time.Date(d.Year(), d.Month()+1, 0, 0, 0, 0, 0, time.UTC)), nil
	})
	register("next_day", "datetime", frame.KindDate, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) == 0 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: next_day needs a day of the week")
		}
		d, err := dateArg(o)
		if err != nil {
			return frame.Value{}, err
		}
		want, ok := dayOfWeekName(args[0].asString())
		if !ok {
			return frame.Value{}, fmt.Errorf("ILLEGAL_DAY_OF_WEEK: illegal input for day of week: %s", args[0].asString())
		}
		for i := 1; i <= 7; i++ {
			if n := d.AddDate(0, 0, i); n.Weekday() == want {
				return frame.Date(n), nil
			}
		}
		return frame.NullOf(frame.KindDate), nil
	})
	register("months_between", "datetime", frame.KindFloat, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) == 0 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: months_between needs a second date")
		}
		a, err := timeArg(o)
		if err != nil {
			return frame.Value{}, err
		}
		b, err := timeFromResolved(args[0])
		if err != nil {
			return frame.Value{}, err
		}
		roundOff := true
		if len(args) > 1 {
			if v := args[1].value(); v.Kind == frame.KindBool {
				roundOff = v.B
			}
		}
		return frame.Float(sparkMonthsBetween(a, b, roundOff)), nil
	})

	register("timestampadd", "datetime", frame.KindTimestamp, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 2 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: timestampadd needs a unit and a quantity")
		}
		t, err := timeArg(o)
		if err != nil {
			return frame.Value{}, err
		}
		n, ok := argInt(args[1])
		if !ok {
			return frame.Value{}, fmt.Errorf("DATATYPE_MISMATCH: timestampadd needs an integer quantity")
		}
		r, err := timestampAdd(t, args[0].asString(), n)
		if err != nil {
			return frame.Value{}, err
		}
		return frame.Time(r), nil
	})
	register("timestampdiff", "datetime", frame.KindInt, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 2 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: timestampdiff needs a unit and an end timestamp")
		}
		a, err := timeArg(o)
		if err != nil {
			return frame.Value{}, err
		}
		b, err := timeFromResolved(args[1])
		if err != nil {
			return frame.Value{}, err
		}
		n, err := timestampDiff(a, b, args[0].asString())
		if err != nil {
			return frame.Value{}, err
		}
		return frame.Int(n), nil
	})

	// ---- construction -------------------------------------------------------
	register("make_date", "datetime", frame.KindDate, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 2 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: make_date needs a month and a day")
		}
		y, ok1 := argInt(resolved{val: o})
		m, ok2 := argInt(args[0])
		d, ok3 := argInt(args[1])
		if !ok1 || !ok2 || !ok3 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_TYPE: make_date needs integer fields")
		}
		switch {
		case y < 1:
			return frame.Value{}, fmt.Errorf("DATETIME_FIELD_OUT_OF_BOUNDS: invalid value for Year: %d", y)
		case m < 1 || m > 12:
			return frame.Value{}, fmt.Errorf("DATETIME_FIELD_OUT_OF_BOUNDS: invalid value for MonthOfYear: %d", m)
		case d < 1 || d > 31:
			return frame.Value{}, fmt.Errorf("DATETIME_FIELD_OUT_OF_BOUNDS: invalid value for DayOfMonth: %d", d)
		}
		t := time.Date(int(y), time.Month(m), int(d), 0, 0, 0, 0, time.UTC)
		if t.Day() != int(d) {
			return frame.Value{}, fmt.Errorf("DATETIME_FIELD_OUT_OF_BOUNDS: invalid date '%d-%02d-%02d'", y, m, d)
		}
		return frame.Date(t), nil
	})
	register("make_timestamp", "datetime", frame.KindTimestamp, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		return makeTimestamp(o, args, false)
	})
	register("make_timestamp_ltz", "datetime", frame.KindTimestamp, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		return makeTimestamp(o, args, false)
	})
	register("make_timestamp_ntz", "datetime", frame.KindTimestamp, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		return makeTimestamp(o, args, true)
	})
	register("try_make_timestamp", "datetime", frame.KindTimestamp, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		v, err := makeTimestamp(o, args, false)
		if err != nil {
			return frame.NullOf(frame.KindTimestamp), nil
		}
		return v, nil
	})
}

// dayOfWeekName is next_day's reading of a day name: the full name, the
// three-letter form or the two-letter one, in any case.
func dayOfWeekName(s string) (time.Weekday, bool) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "SU", "SUN", "SUNDAY":
		return time.Sunday, true
	case "MO", "MON", "MONDAY":
		return time.Monday, true
	case "TU", "TUE", "TUESDAY":
		return time.Tuesday, true
	case "WE", "WED", "WEDNESDAY":
		return time.Wednesday, true
	case "TH", "THU", "THURSDAY":
		return time.Thursday, true
	case "FR", "FRI", "FRIDAY":
		return time.Friday, true
	case "SA", "SAT", "SATURDAY":
		return time.Saturday, true
	}
	return time.Sunday, false
}

func init() {
	register("timestamp_seconds", "datetime", frame.KindTimestamp, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		n, ok := o.AsFloat()
		if !ok {
			return frame.NullOf(frame.KindTimestamp), nil
		}
		return frame.Time(time.Unix(int64(n), 0).UTC()), nil
	})

	// The session zone is pinned by design, so this is constant here — but it
	// answers honestly about *this* engine rather than inheriting the host's.
	register("current_timezone", "datetime", frame.KindString, true, func(_ frame.Value, _ []resolved) (frame.Value, error) {
		return frame.Str("UTC"), nil
	})

	// ---- names of days and months ------------------------------------------
	dayNames := []string{"Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"}
	monthNames := []string{
		"Jan", "Feb", "Mar", "Apr", "May", "Jun",
		"Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
	}
	register("dayname", "datetime", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		t, err := timeArg(o)
		if err != nil {
			return frame.Value{}, err
		}
		return frame.Str(dayNames[int(t.UTC().Weekday())]), nil
	})
	register("monthname", "datetime", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		t, err := timeArg(o)
		if err != nil {
			return frame.Value{}, err
		}
		return frame.Str(monthNames[int(t.UTC().Month())-1]), nil
	})

	// ---- convert_timezone: convert_tz with Spark's argument orders ----------
	// Two forms: convert_timezone(targetTz, ts) treats the source as UTC;
	// convert_timezone(sourceTz, targetTz, ts) reads the wall clock as being
	// in sourceTz. The owning column is the timestamp either way.
	register("convert_timezone", "datetime", frame.KindTimestamp, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) == 0 {
			return frame.Value{}, fmt.Errorf(
				"ARGUMENT_COUNT: convert_timezone needs a target zone, optionally preceded by a source zone")
		}
		sourceZone := "UTC"
		targetArg := 0
		if len(args) >= 2 {
			sourceZone = args[0].asString()
			targetArg = 1
		}
		from, err := loadZone(sourceZone)
		if err != nil {
			return frame.Value{}, err
		}
		to, err := loadZone(args[targetArg].asString())
		if err != nil {
			return frame.Value{}, err
		}
		t, err := timeArg(o)
		if err != nil {
			return frame.Value{}, err
		}
		// The wall clock the source zone shows for this instant, carried as a
		// timestamp in the engine's pinned UTC session.
		wall := time.Date(t.Year(), t.Month(), t.Day(),
			t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), from)
		shown := wall.In(to)
		return frame.Time(time.Date(shown.Year(), shown.Month(), shown.Day(),
			shown.Hour(), shown.Minute(), shown.Second(), shown.Nanosecond(), time.UTC)), nil
	})
}
