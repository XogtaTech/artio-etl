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

	"github.com/xogtatech/snook-etl/internal/frame"
)

func init() {
	intDate := func(name string, f func(time.Time) int64) {
		register(name, "datetime", frame.KindInt, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
			t, err := timeArg(o)
			if err != nil {
				return frame.Value{}, err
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

	register("convert_tz", "datetime", frame.KindTimestamp, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 2 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: convert_tz needs a source and a target zone")
		}
		t, err := timeArg(o)
		if err != nil {
			return frame.Value{}, err
		}
		from, err := loadZone(args[0].asString())
		if err != nil {
			return frame.Value{}, err
		}
		to, err := loadZone(args[1].asString())
		if err != nil {
			return frame.Value{}, err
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
			if len(args) == 0 {
				return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: %s needs a zone", name)
			}
			t, err := timeArg(o)
			if err != nil {
				return frame.Value{}, err
			}
			loc, err := loadZone(args[0].asString())
			if err != nil {
				return frame.Value{}, err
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

// loadZone resolves a zone name, raising for one that does not exist, as Spark
// does under ANSI.
func loadZone(name string) (*time.Location, error) {
	loc, err := time.LoadLocation(strings.TrimSpace(name))
	if err != nil {
		return nil, fmt.Errorf("INVALID_TIMEZONE: %q is not a time zone", name)
	}
	return loc, nil
}
