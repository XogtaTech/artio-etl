package transforms

// Tier-one additions from the Spark catalogue: aliases of functions this
// engine already registers under another name, and small functions over the
// existing scalar kinds. Nothing here needs a new type or a new execution
// concept — those are the window functions, which live in window.go.

import (
	"fmt"
	"strings"
	"time"

	"github.com/xogtatech/snook-etl/internal/frame"
)

func init() {
	// ---- aliases: one name, one existing implementation -------------------
	alias := func(name, of string) {
		register(name, registry[of].group, registry[of].kind, registry[of].nullSafe,
			func(o frame.Value, args []resolved) (frame.Value, error) {
				return registry[of].fn(o, args)
			})
	}
	// Spark's day is dayofmonth; dateadd is date_add.
	alias("day", "dayofmonth")
	alias("dateadd", "date_add")
	// date_diff(end, start) is datediff under a newer name.
	alias("date_diff", "datediff")
	// curdate is MySQL spelling that Spark carries for it.
	alias("curdate", "current_date")
	// try_to_date answers null on an unparseable value, which to_date here
	// already does — null propagation is the whole contract.
	alias("try_to_date", "to_date")
	// try_mod answers null where mod would raise. This engine's mod already
	// answers null for a zero divisor, so the two are the same function here;
	// registering both keeps documents portable either way.
	alias("try_mod", "mod")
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
		t, ok := asTime(o)
		if !ok {
			return frame.NullOf(frame.KindString), nil
		}
		return frame.Str(dayNames[int(t.UTC().Weekday())]), nil
	})
	register("monthname", "datetime", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		t, ok := asTime(o)
		if !ok {
			return frame.NullOf(frame.KindString), nil
		}
		return frame.Str(monthNames[int(t.UTC().Month())-1]), nil
	})

	// ---- date_trunc ---------------------------------------------------------
	register("date_trunc", "datetime", frame.KindTimestamp, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		t, ok := asTime(o)
		if !ok || len(args) == 0 {
			return frame.NullOf(frame.KindTimestamp), nil
		}
		u := t.UTC()
		switch strings.ToUpper(strings.TrimSpace(args[0].asString())) {
		case "YEAR", "YYYY", "YY":
			u = time.Date(u.Year(), 1, 1, 0, 0, 0, 0, time.UTC)
		case "QUARTER":
			q := (int(u.Month())-1)/3*3 + 1
			u = time.Date(u.Year(), time.Month(q), 1, 0, 0, 0, 0, time.UTC)
		case "MONTH", "MM", "MON":
			u = time.Date(u.Year(), u.Month(), 1, 0, 0, 0, 0, time.UTC)
		case "WEEK":
			// Spark truncates to the ISO week's Monday.
			u = u.AddDate(0, 0, -((int(u.Weekday()) + 6) % 7))
			u = time.Date(u.Year(), u.Month(), u.Day(), 0, 0, 0, 0, time.UTC)
		case "DAY", "DD":
			u = time.Date(u.Year(), u.Month(), u.Day(), 0, 0, 0, 0, time.UTC)
		case "HOUR":
			u = time.Date(u.Year(), u.Month(), u.Day(), u.Hour(), 0, 0, 0, time.UTC)
		case "MINUTE":
			u = time.Date(u.Year(), u.Month(), u.Day(), u.Hour(), u.Minute(), 0, 0, time.UTC)
		case "SECOND":
			u = time.Date(u.Year(), u.Month(), u.Day(), u.Hour(), u.Minute(), u.Second(), 0, time.UTC)
		default:
			return frame.NullOf(frame.KindTimestamp), nil
		}
		return frame.Time(u), nil
	})

	// ---- to_unix_timestamp: unix_timestamp under its explicit name ----------
	register("to_unix_timestamp", "datetime", frame.KindInt, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		return registry["unix_timestamp"].fn(o, args)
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
		from, err := time.LoadLocation(strings.TrimSpace(sourceZone))
		if err != nil {
			return frame.NullOf(frame.KindTimestamp), nil
		}
		to, err := time.LoadLocation(strings.TrimSpace(args[targetArg].asString()))
		if err != nil {
			return frame.NullOf(frame.KindTimestamp), nil
		}
		t, ok := asTime(o)
		if !ok {
			return frame.NullOf(frame.KindTimestamp), nil
		}
		// The wall clock the source zone shows for this instant, carried as a
		// timestamp in the engine's pinned UTC session.
		wall := time.Date(t.Year(), t.Month(), t.Day(),
			t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), from)
		shown := wall.In(to)
		return frame.Time(time.Date(shown.Year(), shown.Month(), shown.Day(),
			shown.Hour(), shown.Minute(), shown.Second(), shown.Nanosecond(), time.UTC)), nil
	})

	// ---- cast(expr, 'type') -------------------------------------------------
	// The declared type name routes to the same conversion the named cast
	// uses, so cast(x, 'bigint') and bigint(x) cannot drift apart.
	//
	// An explicit table rather than the group check this used to do. A group is
	// how the registry is organised for the catalog, not a statement about what
	// is a type, and the group check got exactly that wrong: to_date lives in
	// datetime, so cast(x, 'date') was refused as an unknown type while every
	// numeric spelling was accepted.
	register("cast", "conversion", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: cast needs a type name")
		}
		typeName := strings.ToLower(strings.TrimSpace(args[0].asString()))
		target, ok := castTargets[typeName]
		if !ok {
			return frame.Value{}, fmt.Errorf(
				"UNKNOWN_TYPE: %q is not a type this engine casts to", args[0].asString())
		}
		return registry[target].fn(o, nil)
	})

	// try_cast answers null where an ANSI cast would raise. This engine's cast
	// already answers null on malformed input — it has no raising mode — so the
	// two are the same function here, exactly as try_to_date and try_mod above
	// are the same as what they alias. Registering both keeps documents
	// portable either way. Registered after cast, since alias reads the
	// registry as it stands.
	alias("try_cast", "cast")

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
