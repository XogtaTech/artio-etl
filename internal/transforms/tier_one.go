package transforms

// Tier-one additions from the Spark catalogue: aliases of functions this
// engine already registers under another name, and small functions over the
// existing scalar kinds. Nothing here needs a new type or a new execution
// concept — those are the window functions, which live in window.go.

import (
	"fmt"
	"time"

	"github.com/xogtatech/artio-etl/internal/frame"
)

func init() {
	// ---- aliases: one name, one existing implementation -------------------
	alias := func(name, of string) {
		// Resolved in zz_aliases.go, after every file has registered. Go runs a
		// package's init functions in file-name order and this file sorts
		// before transforms.go, so an alias made here read an empty entry for
		// anything that file registers: day, dateadd, date_diff and try_to_date
		// were planned as strings with no group.
		pendingAliases = append(pendingAliases, [2]string{name, of})
	}
	// Spark's day is dayofmonth; dateadd is date_add.
	alias("day", "dayofmonth")
	alias("dateadd", "date_add")
	// date_diff(end, start) is datediff under a newer name.
	alias("date_diff", "datediff")
	// printf is format_string with a familiar name: the owning column is the
	// format, the declared arguments are what it renders.
	alias("printf", "format_string")

	// The three spellings of a boolean regex match.
	matchFn := func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: regexp_like needs a pattern")
		}
		if o.Null || args[0].isNull() {
			return frame.NullOf(frame.KindBool), nil
		}
		re, err := compilePattern(args[0].asString())
		if err != nil {
			return frame.Value{}, err
		}
		return frame.Bool(re.MatchString(o.String())), nil
	}
	register("regexp_like", "string", frame.KindBool, false, matchFn)
	register("rlike", "string", frame.KindBool, false, matchFn)
	register("regexp", "string", frame.KindBool, false, matchFn)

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

	// ---- assert_true / raise_error ------------------------------------------
	// Control-flow pair: assert_true raises when the condition is false and
	// answers null otherwise (a null condition passes, as in Spark);
	// raise_error always fails with the message it is given. Both exist so a
	// document can stop the run at a chosen row rather than let bad data
	// flow quietly downstream.
	register("assert_true", "conditional", frame.KindString, true, func(o frame.Value, _ []resolved) (frame.Value, error) {
		switch {
		case o.Null:
			return frame.NullOf(frame.KindString), nil
		case o.Kind == frame.KindBool:
			if !o.B {
				return frame.Value{}, fmt.Errorf(
					"ASSERT_FAILED: 'input condition failed'")
			}
			return frame.NullOf(frame.KindString), nil
		default:
			f, ok := o.AsFloat()
			if ok && f != 0 {
				return frame.NullOf(frame.KindString), nil
			}
			return frame.Value{}, fmt.Errorf("ASSERT_FAILED: 'input condition failed'")
		}
	})
	register("raise_error", "conditional", frame.KindString, true, func(o frame.Value, _ []resolved) (frame.Value, error) {
		return frame.Value{}, fmt.Errorf("USER_RAISED_ERROR: %s", o.String())
	})
}
