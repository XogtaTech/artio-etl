package transforms

// The datetime tier of the registry, against Spark SQL semantics.
//
// Every function here works in UTC: the engine pins the session zone so a run
// gives the same instants anywhere. Functions that name a zone convert through
// it and answer in UTC again, so a document that says 'America/New_York' gets
// New York's wall clock without the result depending on the host's zone.

import (
	"fmt"
	"strings"
	"time"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

func init() {
	intDate := func(name string, f func(time.Time) int64) {
		register(name, "datetime", frame.KindInt, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
			t, ok := asTime(o)
			if !ok {
				return frame.NullOf(frame.KindInt), nil
			}
			return frame.Int(f(t.UTC())), nil
		})
	}
	intDate("quarter", func(t time.Time) int64 { return int64((int(t.Month())-1)/3 + 1) })
	// Spark numbers the week Sunday-first: dayofweek('2026-08-24') is 2, a
	// Monday, where ISO would say 1. weekday is the ISO form, Monday-zeroth.
	intDate("dayofweek", func(t time.Time) int64 { return int64(t.Weekday()) + 1 })
	intDate("weekday", func(t time.Time) int64 { return (int64(t.Weekday()) + 6) % 7 })
	intDate("dayofyear", func(t time.Time) int64 { return int64(t.YearDay()) })
	intDate("hour", func(t time.Time) int64 { return int64(t.Hour()) })
	intDate("minute", func(t time.Time) int64 { return int64(t.Minute()) })
	intDate("second", func(t time.Time) int64 { return int64(t.Second()) })
	// weekofyear is ISO-8601: weeks start Monday, and the year's first week is
	// the one containing the first Thursday.
	intDate("weekofyear", func(t time.Time) int64 {
		_, w := t.ISOWeek()
		return int64(w)
	})

	register("make_date", "datetime", frame.KindDate, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 2 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: make_date needs a month and a day")
		}
		y, ok1 := o.AsFloat()
		m, ok2 := args[0].asInt()
		d, ok3 := args[1].asInt()
		if !ok1 || !ok2 || !ok3 {
			return frame.NullOf(frame.KindDate), nil
		}
		t := time.Date(int(y), time.Month(m), d, 0, 0, 0, 0, time.UTC)
		if t.Year() != int(y) || t.Month() != time.Month(m) || t.Day() != d {
			// An impossible date (February 30th) is null, not normalised.
			return frame.NullOf(frame.KindDate), nil
		}
		return frame.Date(t), nil
	})

	register("add_months", "datetime", frame.KindDate, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		t, ok := asTime(o)
		if !ok || len(args) == 0 {
			return frame.NullOf(frame.KindDate), nil
		}
		n, ok := args[0].asInt()
		if !ok {
			return frame.NullOf(frame.KindDate), nil
		}
		u := t.UTC()
		// Go normalises an overflowing day into the next month — January 31st
		// plus one would land on March 2nd. Spark clamps to the month's last
		// day instead, which is what every SQL dialect's users expect.
		next := time.Date(u.Year(), u.Month()+time.Month(n), 1, u.Hour(), u.Minute(), u.Second(), 0, time.UTC)
		lastDay := time.Date(next.Year(), next.Month()+1, 0, 0, 0, 0, 0, time.UTC).Day()
		if u.Day() > lastDay {
			next = time.Date(next.Year(), next.Month(), lastDay, next.Hour(), next.Minute(), next.Second(), 0, time.UTC)
		} else {
			next = time.Date(next.Year(), next.Month(), u.Day(), next.Hour(), next.Minute(), next.Second(), 0, time.UTC)
		}
		return frame.Date(next), nil
	})

	register("months_between", "datetime", frame.KindFloat, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) == 0 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: months_between needs a second date")
		}
		a, ok := asTime(o)
		if !ok {
			return frame.NullOf(frame.KindFloat), nil
		}
		// A literal second date arrives raw, so it parses here rather than
		// going through a column value that does not exist.
		var b time.Time
		if args[0].lit {
			p, err := parseTime(args[0].asString())
			if err != nil {
				return frame.NullOf(frame.KindFloat), nil
			}
			b = p
		} else if t, ok := asTime(args[0].val); ok {
			b = t
		} else {
			return frame.NullOf(frame.KindFloat), nil
		}
		x, y := a.UTC(), b.UTC()
		// Spark's definition: whole months apart plus the day remainder as a
		// fraction of a 31-day month, time-of-day included.
		months := float64((x.Year()-y.Year())*12+int(x.Month()-y.Month())) +
			(float64(x.Day()-y.Day())+
				float64(x.Hour()*3600+x.Minute()*60+x.Second()-y.Hour()*3600-y.Minute()*60-y.Second())/86400.0)/31.0
		return frame.Float(months), nil
	})

	register("next_day", "datetime", frame.KindDate, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		t, ok := asTime(o)
		if !ok || len(args) == 0 {
			return frame.NullOf(frame.KindDate), nil
		}
		want, ok := dayByName(args[0].asString())
		if !ok {
			return frame.NullOf(frame.KindDate), nil
		}
		u := t.UTC().Truncate(24 * time.Hour)
		for i := 1; i <= 7; i++ {
			d := u.AddDate(0, 0, i)
			if d.Weekday() == want {
				return frame.Date(d), nil
			}
		}
		return frame.NullOf(frame.KindDate), nil // unreachable; seven days always contain one
	})

	register("from_unixtime", "datetime", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		sec, ok := o.AsFloat()
		if !ok {
			return frame.NullOf(frame.KindString), nil
		}
		layout := "2006-01-02 15:04:05"
		if len(args) > 0 {
			layout = sqlLayout(args[0].asString())
		}
		return frame.Str(time.Unix(int64(sec), 0).UTC().Format(layout)), nil
	})

	register("unix_timestamp", "datetime", frame.KindInt, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		var (
			t   time.Time
			err error
		)
		if o.Null {
			return frame.NullOf(frame.KindInt), nil
		}
		switch o.Kind {
		case frame.KindDate, frame.KindTimestamp:
			t = o.T
		default:
			if len(args) > 0 {
				t, err = time.ParseInLocation(sqlLayout(args[0].asString()), o.String(), time.UTC)
			} else {
				t, err = parseTime(o.String())
			}
			if err != nil {
				return frame.NullOf(frame.KindInt), nil
			}
		}
		return frame.Int(t.UTC().Unix()), nil
	})

	convDate := func(name string, f func(time.Time) int64) {
		intDate(name, f)
	}
	convDate("unix_seconds", func(t time.Time) int64 { return t.Unix() })
	convDate("unix_millis", func(t time.Time) int64 { return t.UnixMilli() })
	convDate("unix_micros", func(t time.Time) int64 { return t.UnixMicro() })
	convDate("unix_date", func(t time.Time) int64 {
		return int64(t.Truncate(24*time.Hour).Sub(time.Unix(0, 0).UTC()).Hours() / 24)
	})

	fromNumber := func(name string, kind frame.Kind, f func(int64) time.Time) {
		register(name, "datetime", kind, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
			n, ok := o.AsFloat()
			if !ok {
				return frame.NullOf(kind), nil
			}
			t := f(int64(n))
			if kind == frame.KindDate {
				return frame.Date(t), nil
			}
			return frame.Time(t), nil
		})
	}
	fromNumber("timestamp_micros", frame.KindTimestamp, func(n int64) time.Time {
		return time.UnixMicro(n).UTC()
	})
	fromNumber("timestamp_millis", frame.KindTimestamp, func(n int64) time.Time {
		return time.UnixMilli(n).UTC()
	})
	fromNumber("date_from_unix_date", frame.KindDate, func(n int64) time.Time {
		return time.Unix(0, 0).UTC().AddDate(0, 0, int(n))
	})

	register("current_date", "datetime", frame.KindDate, true, func(_ frame.Value, _ []resolved) (frame.Value, error) {
		n := time.Now().UTC()
		return frame.Date(time.Date(n.Year(), n.Month(), n.Day(), 0, 0, 0, 0, time.UTC)), nil
	})
	register("current_timestamp", "datetime", frame.KindTimestamp, true, func(_ frame.Value, _ []resolved) (frame.Value, error) {
		return frame.Time(time.Now().UTC()), nil
	})

	register("convert_tz", "datetime", frame.KindTimestamp, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		t, ok := asTime(o)
		if !ok || len(args) < 2 {
			return frame.NullOf(frame.KindTimestamp), nil
		}
		from, err := time.LoadLocation(strings.TrimSpace(args[0].asString()))
		if err != nil {
			return frame.NullOf(frame.KindTimestamp), nil
		}
		to, err := time.LoadLocation(strings.TrimSpace(args[1].asString()))
		if err != nil {
			return frame.NullOf(frame.KindTimestamp), nil
		}
		// The wall clock the source zone shows, read back in the target zone.
		wall := time.Date(
			t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), from)
		return frame.Time(wall.In(to).UTC()), nil
	})

	// from_utc_timestamp answers what the instant's wall clock reads in the
	// zone, carried as a timestamp in this engine's pinned UTC session.
	zoneShift := func(name string, f func(time.Time, *time.Location) time.Time) {
		register(name, "datetime", frame.KindTimestamp, false, func(o frame.Value, args []resolved) (frame.Value, error) {
			t, ok := asTime(o)
			if !ok || len(args) == 0 {
				return frame.NullOf(frame.KindTimestamp), nil
			}
			loc, err := time.LoadLocation(strings.TrimSpace(args[0].asString()))
			if err != nil {
				return frame.NullOf(frame.KindTimestamp), nil
			}
			return frame.Time(f(t.UTC(), loc)), nil
		})
	}
	// from_utc_timestamp answers what the instant's wall clock reads in the
	// zone, carried as a timestamp in this engine's pinned UTC session.
	zoneShift("from_utc_timestamp", func(t time.Time, loc *time.Location) time.Time {
		y, m, d := t.In(loc).Date()
		H, M, S := t.In(loc).Clock()
		ns := t.In(loc).Nanosecond()
		return time.Date(y, m, d, H, M, S, ns, time.UTC)
	})
	// to_utc_timestamp is the mirror image: read the timestamp's wall clock as
	// if it were in the zone, and answer the instant that really is.
	zoneShift("to_utc_timestamp", func(t time.Time, loc *time.Location) time.Time {
		y, m, d := t.Date()
		H, M, S := t.Clock()
		ns := t.Nanosecond()
		return time.Date(y, m, d, H, M, S, ns, loc).UTC()
	})
}

func dayByName(s string) (time.Weekday, bool) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "sunday", "sun":
		return time.Sunday, true
	case "monday", "mon":
		return time.Monday, true
	case "tuesday", "tue":
		return time.Tuesday, true
	case "wednesday", "wed":
		return time.Wednesday, true
	case "thursday", "thu":
		return time.Thursday, true
	case "friday", "fri":
		return time.Friday, true
	case "saturday", "sat":
		return time.Saturday, true
	}
	return time.Sunday, false
}
