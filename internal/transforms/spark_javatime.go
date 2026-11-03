package transforms

// Java datetime patterns: formatting and strict parsing.
//
// date_format, to_date, to_timestamp, unix_timestamp and from_unixtime take a
// java.time.DateTimeFormatter pattern in Spark ("yyyy-MM-dd HH:mm:ss", "EEE,
// d MMM yyyy"), and the old sqlLayout swapped a handful of tokens for Go's
// reference-date layout, so "EEEE, MMM d" came out as "EEEE, 08M d". This is
// a real pattern engine for the letters Spark accepts.
//
// Supported letters: G y M L d D E a H h K k m s S Q q and the zone letters
// V z Z O X x. The session zone is pinned to UTC, so every zone letter prints
// UTC and every offset is +00:00. The letters Spark refuses (A B c e n N p and
// the week-based Y W w u) are refused here with INVALID_DATETIME_PATTERN, and
// a pattern with an unquoted non-letter is a literal.
//
// Parsing follows Spark's strict resolver: a numeric field of width n is
// exactly n digits (so "MM" needs two and "2026-8-3" does not parse with
// "yyyy-MM-dd"), the text fields are case-insensitive, a date that does not
// exist (February 30th) is an error, and the whole input must be consumed.
// What the pattern leaves out defaults the way Spark's does: no time is
// midnight, no year is 1970.

import (
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type ptok struct {
	letter byte
	count  int
	lit    string
}

var supportedLetters = "GyMLdDEaHhKkmsSQqVzZOXx"

// tokenizePattern memoises tokenizeUncached: a pattern is a literal of the
// document, so a column of a million cells reads one pattern a million times,
// and re-tokenising it per cell was a tenth of a wide scalar block. The token
// slice is shared and must be treated as read-only; a failure is cached too.
// The cache is bounded so a pattern read from a column cannot grow it forever.
var (
	tokenCache  sync.Map // string -> tokenized
	tokenCached atomic.Int64
)

type tokenized struct {
	toks []ptok
	err  error
}

func tokenizePattern(p string) ([]ptok, error) {
	if v, ok := tokenCache.Load(p); ok {
		r := v.(tokenized)
		return r.toks, r.err
	}
	toks, err := tokenizeUncached(p)
	if tokenCached.Load() < 4096 {
		tokenCached.Add(1)
		tokenCache.Store(p, tokenized{toks, err})
	}
	return toks, err
}

func tokenizeUncached(p string) ([]ptok, error) {
	var toks []ptok
	for i := 0; i < len(p); {
		c := p[i]
		switch {
		case c == '\'':
			j := i + 1
			var lit strings.Builder
			if j < len(p) && p[j] == '\'' { // '' alone is a quote
				toks = append(toks, ptok{lit: "'"})
				i += 2
				continue
			}
			closed := false
			for j < len(p) {
				if p[j] == '\'' {
					if j+1 < len(p) && p[j+1] == '\'' {
						lit.WriteByte('\'')
						j += 2
						continue
					}
					closed = true
					break
				}
				lit.WriteByte(p[j])
				j++
			}
			if !closed {
				return nil, fmt.Errorf("INVALID_DATETIME_PATTERN: pattern %q has an unterminated quote", p)
			}
			toks = append(toks, ptok{lit: lit.String()})
			i = j + 1
		case c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z':
			if !strings.ContainsRune(supportedLetters, rune(c)) {
				return nil, fmt.Errorf("INVALID_DATETIME_PATTERN: the pattern letter %q in %q is not supported", string(c), p)
			}
			j := i
			for j < len(p) && p[j] == c {
				j++
			}
			toks = append(toks, ptok{letter: c, count: j - i})
			i = j
		case c == '[' || c == ']' || c == '{' || c == '}' || c == '#':
			return nil, fmt.Errorf("INVALID_DATETIME_PATTERN: %q in pattern %q is reserved", string(c), p)
		default:
			toks = append(toks, ptok{lit: string(c)})
			i++
		}
	}
	for _, t := range toks {
		if t.letter == 0 {
			continue
		}
		if err := validateCount(t); err != nil {
			return nil, fmt.Errorf("INVALID_DATETIME_PATTERN: %v in %q", err, p)
		}
	}
	return toks, nil
}

var maxLetterCount = map[byte]int{
	'G': 5, 'y': 19, 'M': 5, 'L': 5, 'd': 2, 'D': 3, 'E': 5, 'a': 1,
	'H': 2, 'h': 2, 'K': 2, 'k': 2, 'm': 2, 's': 2, 'S': 9,
	'Q': 4, 'q': 4, 'V': 2, 'z': 4, 'Z': 5, 'O': 4, 'X': 5, 'x': 5,
}

func validateCount(t ptok) error {
	max := maxLetterCount[t.letter]
	if t.count > max {
		return fmt.Errorf("too many %q letters", string(t.letter))
	}
	if t.letter == 'V' && t.count != 2 {
		return fmt.Errorf("V must be doubled")
	}
	return nil
}

var (
	monthShort = []string{"Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"}
	monthFull  = []string{"January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"}
	dayShort   = []string{"Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"}
	dayFull    = []string{"Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"}
)

func pad0(n int64, width int) string {
	s := strconv.FormatInt(n, 10)
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimPrefix(s, "-")
	for len(s) < width {
		s = "0" + s
	}
	if neg {
		s = "-" + s
	}
	return s
}

// formatJava renders t by pattern.
func formatJava(t time.Time, pattern string) (string, error) {
	toks, err := tokenizePattern(pattern)
	if err != nil {
		return "", err
	}
	t = t.UTC()
	var b strings.Builder
	for _, k := range toks {
		if k.letter == 0 {
			b.WriteString(k.lit)
			continue
		}
		n := k.count
		switch k.letter {
		case 'G':
			era := "AD"
			if t.Year() <= 0 {
				era = "BC"
			}
			switch {
			case n <= 3:
				b.WriteString(era)
			case n == 4:
				if era == "AD" {
					b.WriteString("Anno Domini")
				} else {
					b.WriteString("Before Christ")
				}
			default:
				b.WriteString(era[:1])
			}
		case 'y':
			y := int64(t.Year())
			switch {
			case n == 2:
				v := y % 100
				if v < 0 {
					v = -v
				}
				b.WriteString(pad0(v, 2))
			case n == 4 && y > 9999:
				b.WriteString("+" + pad0(y, 4))
			default:
				b.WriteString(pad0(y, n))
			}
		case 'M', 'L':
			switch {
			case n <= 2:
				b.WriteString(pad0(int64(t.Month()), n))
			case n == 3:
				b.WriteString(monthShort[t.Month()-1])
			case n == 4:
				b.WriteString(monthFull[t.Month()-1])
			default:
				b.WriteString(monthShort[t.Month()-1][:1])
			}
		case 'd':
			b.WriteString(pad0(int64(t.Day()), n))
		case 'D':
			b.WriteString(pad0(int64(t.YearDay()), n))
		case 'E':
			switch {
			case n <= 3:
				b.WriteString(dayShort[t.Weekday()])
			case n == 4:
				b.WriteString(dayFull[t.Weekday()])
			default:
				b.WriteString(dayShort[t.Weekday()][:1])
			}
		case 'a':
			if t.Hour() < 12 {
				b.WriteString("AM")
			} else {
				b.WriteString("PM")
			}
		case 'H':
			b.WriteString(pad0(int64(t.Hour()), n))
		case 'h':
			h := t.Hour() % 12
			if h == 0 {
				h = 12
			}
			b.WriteString(pad0(int64(h), n))
		case 'K':
			b.WriteString(pad0(int64(t.Hour()%12), n))
		case 'k':
			h := t.Hour()
			if h == 0 {
				h = 24
			}
			b.WriteString(pad0(int64(h), n))
		case 'm':
			b.WriteString(pad0(int64(t.Minute()), n))
		case 's':
			b.WriteString(pad0(int64(t.Second()), n))
		case 'S':
			b.WriteString(fmt.Sprintf("%09d", t.Nanosecond())[:n])
		case 'Q', 'q':
			q := int64((int(t.Month())-1)/3 + 1)
			switch {
			case n <= 2:
				b.WriteString(pad0(q, n))
			case n == 3:
				b.WriteString(fmt.Sprintf("Q%d", q))
			default:
				b.WriteString([]string{"1st", "2nd", "3rd", "4th"}[q-1] + " quarter")
			}
		case 'V':
			b.WriteString("UTC")
		case 'z':
			b.WriteString("UTC")
		case 'Z':
			switch {
			case n <= 3:
				b.WriteString("+0000")
			case n == 4:
				b.WriteString("GMT")
			default:
				b.WriteString("Z")
			}
		case 'O':
			b.WriteString("GMT")
		case 'X':
			b.WriteString("Z")
		case 'x':
			switch n {
			case 1:
				b.WriteString("+00")
			case 2, 4:
				b.WriteString("+0000")
			default:
				b.WriteString("+00:00")
			}
		}
	}
	return b.String(), nil
}

// parsed collects the fields a parse found.
type parsed struct {
	year, month, day, doy  int
	hour, minute, second   int
	nano                   int
	hour12, ampm           int // ampm: 0 unset, 1 AM, 2 PM
	clockHour, clockHour24 int
	has                    map[byte]bool
	offsetSeconds          int
	hasOffset              bool
	zone                   *time.Location
	yearTwoDigit           bool
	weekday                int
	hasWeekday             bool
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

// numericWidth reports a token's digit-width rule for parsing: min and max
// digits, and whether the field is numeric at all.
func numericWidth(k ptok) (min, max int, numeric bool) {
	switch k.letter {
	case 'y':
		switch {
		case k.count == 2:
			return 2, 2, true
		case k.count == 1:
			return 1, 19, true
		case k.count == 3:
			return 3, 19, true
		default:
			return k.count, 19, true
		}
	case 'M', 'L', 'E', 'G', 'Q', 'q':
		if (k.letter == 'M' || k.letter == 'L') && k.count <= 2 {
			if k.count == 1 {
				return 1, 19, true
			}
			return 2, 2, true
		}
		if (k.letter == 'Q' || k.letter == 'q') && k.count <= 2 {
			if k.count == 1 {
				return 1, 19, true
			}
			return 2, 2, true
		}
		return 0, 0, false
	case 'd', 'H', 'h', 'K', 'k', 'm', 's':
		if k.count == 1 {
			return 1, 19, true
		}
		return 2, 2, true
	case 'D':
		if k.count == 1 {
			return 1, 19, true
		}
		return k.count, k.count, true
	case 'S':
		return k.count, k.count, true
	}
	return 0, 0, false
}

// parseJava reads s by pattern into a time, strictly.
func parseJava(s, pattern string) (time.Time, error) {
	t, _, err := parseJavaFields(s, pattern)
	return t, err
}

func parseFail(s, pattern string) error {
	return fmt.Errorf("CANNOT_PARSE_TIMESTAMP: text %q could not be parsed with pattern %q", s, pattern)
}

func parseJavaFields(s, pattern string) (time.Time, *parsed, error) {
	toks, err := tokenizePattern(pattern)
	if err != nil {
		return time.Time{}, nil, err
	}
	p := &parsed{has: map[byte]bool{}}
	pos := 0
	for ti, k := range toks {
		if k.letter == 0 {
			if !strings.HasPrefix(strings.ToLower(s[pos:]), strings.ToLower(k.lit)) {
				return time.Time{}, nil, parseFail(s, pattern)
			}
			pos += len(k.lit)
			continue
		}
		min, max, numeric := numericWidth(k)
		if numeric {
			// Adjacent value parsing: a variable-width field followed directly
			// by fixed-width numeric ones leaves them their digits.
			reserved := 0
			if min != max {
				for _, n := range toks[ti+1:] {
					nmin, nmax, nnum := numericWidth(n)
					if n.letter == 0 || !nnum || nmin != nmax {
						break
					}
					reserved += nmin
				}
			}
			sign := 1
			start := pos
			if pos < len(s) && (s[pos] == '+' || s[pos] == '-') && k.letter == 'y' {
				if s[pos] == '-' {
					sign = -1
				}
				pos++
			}
			digits := pos
			avail := 0
			for q := digits; q < len(s) && isDigit(s[q]); q++ {
				avail++
			}
			take := avail
			if take > max {
				take = max
			}
			if reserved > 0 && avail-reserved < take {
				take = avail - reserved
			}
			if take < min {
				return time.Time{}, nil, parseFail(s, pattern)
			}
			pos = digits + take
			var v int64
			for _, c := range s[digits:pos] {
				v = v*10 + int64(c-'0')
				if v > 1<<40 {
					return time.Time{}, nil, parseFail(s, pattern)
				}
			}
			_ = start
			iv := int(v) * sign
			if k.letter == 'S' {
				scaled := v
				for i := k.count; i < 9; i++ {
					scaled *= 10
				}
				p.nano = int(scaled)
				p.has['S'] = true
				continue
			}
			switch k.letter {
			case 'y':
				if k.count == 2 {
					iv = 2000 + iv
				}
				p.year = iv
			case 'M', 'L':
				p.month = iv
			case 'd':
				p.day = iv
			case 'D':
				p.doy = iv
			case 'H':
				p.hour = iv
			case 'h':
				p.clockHour = iv
			case 'K':
				p.hour12 = iv
			case 'k':
				p.clockHour24 = iv
			case 'm':
				p.minute = iv
			case 's':
				p.second = iv
			case 'Q', 'q':
				// accepted, and checked against nothing
			}
			p.has[k.letter] = true
			continue
		}
		// text fields
		rest := strings.ToLower(s[pos:])
		match := func(names []string) (int, bool) {
			best, bi := 0, -1
			for i, n := range names {
				if strings.HasPrefix(rest, strings.ToLower(n)) && len(n) > best {
					best, bi = len(n), i
				}
			}
			if bi < 0 {
				return 0, false
			}
			pos += best
			return bi, true
		}
		switch k.letter {
		case 'M', 'L':
			names := monthShort
			if k.count == 4 {
				names = monthFull
			}
			if k.count == 5 {
				return time.Time{}, nil, parseFail(s, pattern)
			}
			i, ok := match(names)
			if !ok {
				return time.Time{}, nil, parseFail(s, pattern)
			}
			p.month = i + 1
			p.has['M'] = true
		case 'E':
			names := dayShort
			if k.count == 4 {
				names = dayFull
			}
			i, ok := match(names)
			if !ok {
				return time.Time{}, nil, parseFail(s, pattern)
			}
			p.weekday, p.hasWeekday = i, true
		case 'a':
			i, ok := match([]string{"AM", "PM"})
			if !ok {
				return time.Time{}, nil, parseFail(s, pattern)
			}
			p.ampm = i + 1
		case 'G':
			i, ok := match([]string{"AD", "BC"})
			if !ok || i == 1 {
				return time.Time{}, nil, parseFail(s, pattern)
			}
		case 'Z', 'X', 'x', 'O', 'V', 'z':
			off, name, n, ok := parseZone(s[pos:], k)
			if !ok {
				return time.Time{}, nil, parseFail(s, pattern)
			}
			pos += n
			if name != nil {
				p.zone = name
			} else {
				p.offsetSeconds, p.hasOffset = off, true
			}
		default:
			return time.Time{}, nil, parseFail(s, pattern)
		}
	}
	if pos != len(s) {
		return time.Time{}, nil, parseFail(s, pattern)
	}
	t, err := p.resolve()
	if err != nil {
		return time.Time{}, nil, fmt.Errorf("CANNOT_PARSE_TIMESTAMP: text %q: %v", s, err)
	}
	return t, p, nil
}

// parseZone reads a zone designator: Z, an offset, UTC/GMT, or a region id.
func parseZone(s string, k ptok) (offset int, loc *time.Location, n int, ok bool) {
	if s == "" {
		return 0, nil, 0, false
	}
	if s[0] == 'Z' && (k.letter == 'X' || k.letter == 'Z' || k.letter == 'x') {
		return 0, nil, 1, true
	}
	if s[0] == '+' || s[0] == '-' {
		sign := 1
		if s[0] == '-' {
			sign = -1
		}
		i := 1
		digits := func(count int) (int, bool) {
			if i+count > len(s) {
				return 0, false
			}
			v := 0
			for _, c := range s[i : i+count] {
				if c < '0' || c > '9' {
					return 0, false
				}
				v = v*10 + int(c-'0')
			}
			i += count
			return v, true
		}
		h, ok := digits(2)
		if !ok {
			return 0, nil, 0, false
		}
		m := 0
		if i < len(s) && s[i] == ':' {
			i++
		}
		if mm, ok := digits(2); ok {
			m = mm
		}
		return sign * (h*3600 + m*60), nil, i, true
	}
	end := 0
	for end < len(s) && (s[end] == '/' || s[end] == '_' || s[end] == '-' || s[end] == '+' ||
		s[end] >= 'A' && s[end] <= 'Z' || s[end] >= 'a' && s[end] <= 'z' || s[end] >= '0' && s[end] <= '9') {
		end++
	}
	if end == 0 {
		return 0, nil, 0, false
	}
	name := s[:end]
	if strings.EqualFold(name, "UTC") || strings.EqualFold(name, "GMT") || strings.EqualFold(name, "Z") {
		return 0, time.UTC, end, true
	}
	l, err := time.LoadLocation(name)
	if err != nil {
		return 0, nil, 0, false
	}
	return 0, l, end, true
}

// resolve turns the collected fields into an instant, Spark's way.
func (p *parsed) resolve() (time.Time, error) {
	year := p.year
	if !p.has['y'] {
		year = 1970
	}
	month, day := p.month, p.day
	var date time.Time
	switch {
	case p.has['D'] && !p.has['M'] && !p.has['d']:
		date = time.Date(year, 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, p.doy-1)
		if p.doy < 1 || p.doy > 366 || date.Year() != year {
			return time.Time{}, fmt.Errorf("invalid day of year %d", p.doy)
		}
	default:
		if !p.has['M'] {
			month = 1
		}
		if !p.has['d'] {
			day = 1
		}
		if month < 1 || month > 12 {
			return time.Time{}, fmt.Errorf("invalid value for MonthOfYear: %d", month)
		}
		if day < 1 || day > 31 {
			return time.Time{}, fmt.Errorf("invalid value for DayOfMonth: %d", day)
		}
		date = time.Date(year, time.Month(month), day, 0, 0, 0, 0, time.UTC)
		if date.Day() != day || int(date.Month()) != month {
			return time.Time{}, fmt.Errorf("invalid date %d-%02d-%02d", year, month, day)
		}
	}
	if p.hasWeekday && int(date.Weekday()) != p.weekday {
		return time.Time{}, fmt.Errorf("conflict: day of week")
	}
	hour := p.hour
	switch {
	case p.has['H']:
		if hour < 0 || hour > 23 {
			return time.Time{}, fmt.Errorf("invalid value for HourOfDay: %d", hour)
		}
	case p.has['k']:
		hour = p.clockHour24
		if hour < 1 || hour > 24 {
			return time.Time{}, fmt.Errorf("invalid value for ClockHourOfDay: %d", hour)
		}
		hour %= 24
	case p.has['h']:
		h := p.clockHour
		if h < 1 || h > 12 {
			return time.Time{}, fmt.Errorf("invalid value for ClockHourOfAmPm: %d", h)
		}
		hour = h % 12
		if p.ampm == 2 {
			hour += 12
		}
	case p.has['K']:
		h := p.hour12
		if h < 0 || h > 11 {
			return time.Time{}, fmt.Errorf("invalid value for HourOfAmPm: %d", h)
		}
		hour = h
		if p.ampm == 2 {
			hour += 12
		}
	}
	if p.minute < 0 || p.minute > 59 {
		return time.Time{}, fmt.Errorf("invalid value for MinuteOfHour: %d", p.minute)
	}
	if p.second < 0 || p.second > 59 {
		return time.Time{}, fmt.Errorf("invalid value for SecondOfMinute: %d", p.second)
	}
	loc := time.UTC
	if p.zone != nil {
		loc = p.zone
	}
	t := time.Date(date.Year(), date.Month(), date.Day(), hour, p.minute, p.second, p.nano, loc)
	if p.hasOffset {
		t = t.Add(-time.Duration(p.offsetSeconds) * time.Second)
	}
	return t.UTC(), nil
}
