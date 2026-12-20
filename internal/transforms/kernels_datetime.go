package transforms

import (
	"strings"
	"unsafe"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// Datetime column kernels. A date or timestamp column is an []int64 of
// microseconds since the epoch (a date is a whole number of days of them), so
// every field, truncation and shift is integer arithmetic on days-since-epoch
// with Howard Hinnant's civil-date algorithms: no time.Time per cell. Results
// outside years 1 to 9999, and anything the per-cell function would raise,
// are asked of the per-cell function so its answer and error text stay the
// one place that defines them.

const (
	microsPerDay = 86_400_000_000
	minDays      = -719162 // 0001-01-01
	maxDays      = 2932896 // 9999-12-31
)

func floorDiv(a, b int64) int64 {
	q := a / b
	if (a%b != 0) && ((a < 0) != (b < 0)) {
		q--
	}
	return q
}

func floorMod(a, b int64) int64 {
	m := a % b
	if m != 0 && ((m < 0) != (b < 0)) {
		m += b
	}
	return m
}

// civilFromDays is the proleptic Gregorian date of a day number.
func civilFromDays(z int64) (y int64, m, d int) {
	z += 719468
	era := floorDiv(z, 146097)
	doe := z - era*146097
	yoe := (doe - doe/1460 + doe/36524 - doe/146096) / 365
	y = yoe + era*400
	doy := doe - (365*yoe + yoe/4 - yoe/100)
	mp := (5*doy + 2) / 153
	d = int(doy - (153*mp+2)/5 + 1)
	if mp < 10 {
		m = int(mp + 3)
	} else {
		m = int(mp - 9)
	}
	if m <= 2 {
		y++
	}
	return
}

func daysFromCivil(y int64, m, d int) int64 {
	if m <= 2 {
		y--
	}
	era := floorDiv(y, 400)
	yoe := y - era*400
	mm := int64(m)
	if m > 2 {
		mm -= 3
	} else {
		mm += 9
	}
	doy := (153*mm+2)/5 + int64(d) - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return era*146097 + doe - 719468
}

func isLeap(y int64) bool { return y%4 == 0 && (y%100 != 0 || y%400 == 0) }

func daysInMonth(y int64, m int) int {
	switch m {
	case 2:
		if isLeap(y) {
			return 29
		}
		return 28
	case 4, 6, 9, 11:
		return 30
	}
	return 31
}

// timeIn is the owner as microseconds.
type timeIn struct {
	vals  []int64
	nulls []uint64
}

func (k *kctx) ownerTime(kinds ...frame.Kind) (timeIn, bool) {
	for _, kd := range kinds {
		if v, ok := k.ownerFixed(kd); ok {
			return timeIn{v, k.ownerNulls()}, true
		}
	}
	return timeIn{}, false
}

const (
	stOK = iota
	stNull
	stSlow
)

// fixedKernel runs f over the owner's microseconds into an int-packed output.
// A cell f cannot decide (st == stSlow) is asked of the per-cell function.
func (k *kctx) fixedKernel(in timeIn, f func(v int64) (int64, int)) (*frame.Column, bool, error) {
	out := make([]int64, k.n)
	var onulls []uint64
	var args []resolved
	for i := 0; i < k.n; i++ {
		if bitSet(in.nulls, i) {
			setBit(&onulls, k.n, i)
			continue
		}
		v, st := f(in.vals[i])
		switch st {
		case stOK:
			out[i] = v
		case stNull:
			setBit(&onulls, k.n, i)
		default:
			if args == nil {
				args = append([]resolved(nil), k.args...)
			}
			cv, null, err := k.slow(i, args, nil)
			if err != nil {
				return nil, false, err
			}
			if null || cv.Null {
				setBit(&onulls, k.n, i)
				continue
			}
			if cv.Kind != k.out.Kind {
				return nil, false, nil
			}
			out[i] = frame.Pack(cv)
		}
	}
	return frame.AdoptFixed(k.out, out, onulls), true, nil
}

func inRange(days int64) bool { return days >= minDays && days <= maxDays }

func init() {
	field := func(name string, f func(days, tod int64) int64) {
		colKernels[name] = func(k *kctx) (*frame.Column, bool, error) {
			in, ok := k.ownerTime(frame.KindTimestamp, frame.KindDate)
			if !ok || len(k.args) != 0 || k.out.Kind != frame.KindInt {
				return nil, false, nil
			}
			return k.fixedKernel(in, func(v int64) (int64, int) {
				days := floorDiv(v, microsPerDay)
				if !inRange(days) {
					return 0, stSlow
				}
				return f(days, v-days*microsPerDay), stOK
			})
		}
	}
	field("year", func(d, _ int64) int64 { y, _, _ := civilFromDays(d); return y })
	field("month", func(d, _ int64) int64 { _, m, _ := civilFromDays(d); return int64(m) })
	dom := func(d, _ int64) int64 { _, _, dd := civilFromDays(d); return int64(dd) }
	field("dayofmonth", dom)
	field("day", dom)
	field("quarter", func(d, _ int64) int64 { _, m, _ := civilFromDays(d); return int64((m-1)/3 + 1) })
	field("dayofweek", func(d, _ int64) int64 { return floorMod(d+4, 7) + 1 })
	field("weekday", func(d, _ int64) int64 { return (floorMod(d+4, 7) + 6) % 7 })
	field("dayofyear", func(d, _ int64) int64 {
		y, _, _ := civilFromDays(d)
		return d - daysFromCivil(y, 1, 1) + 1
	})
	field("hour", func(_, tod int64) int64 { return tod / 3_600_000_000 })
	field("minute", func(_, tod int64) int64 { return tod / 60_000_000 % 60 })
	field("second", func(_, tod int64) int64 { return tod / 1_000_000 % 60 })
	field("weekofyear", func(d, _ int64) int64 {
		wd := floorMod(d+3, 7) // Monday is 0
		thu := d - wd + 3
		y, _, _ := civilFromDays(thu)
		return (thu-daysFromCivil(y, 1, 1))/7 + 1
	})

	unix := func(k *kctx) (*frame.Column, bool, error) {
		in, ok := k.ownerTime(frame.KindTimestamp, frame.KindDate)
		if !ok || k.out.Kind != frame.KindInt || k.litNull {
			return nil, false, nil
		}
		return k.fixedKernel(in, func(v int64) (int64, int) { return floorDiv(v, 1_000_000), stOK })
	}
	colKernels["unix_timestamp"] = unix
	colKernels["to_unix_timestamp"] = unix
	colKernels["unix_seconds"] = func(k *kctx) (*frame.Column, bool, error) {
		if _, ok := k.ownerFixed(frame.KindTimestamp); !ok || k.litNull {
			return nil, false, nil
		}
		return unix(k)
	}
	colKernels["unix_micros"] = func(k *kctx) (*frame.Column, bool, error) {
		in, ok := k.ownerTime(frame.KindTimestamp)
		if !ok || k.out.Kind != frame.KindInt || k.litNull {
			return nil, false, nil
		}
		return k.fixedKernel(in, func(v int64) (int64, int) { return v, stOK })
	}
	colKernels["unix_millis"] = func(k *kctx) (*frame.Column, bool, error) {
		in, ok := k.ownerTime(frame.KindTimestamp)
		if !ok || k.out.Kind != frame.KindInt || k.litNull {
			return nil, false, nil
		}
		return k.fixedKernel(in, func(v int64) (int64, int) { return floorDiv(v, 1000), stOK })
	}

	colKernels["date_add"] = func(k *kctx) (*frame.Column, bool, error) { return kernelDateShift(k, 1) }
	colKernels["date_sub"] = func(k *kctx) (*frame.Column, bool, error) { return kernelDateShift(k, -1) }
	colKernels["add_months"] = kernelAddMonths
	colKernels["last_day"] = kernelLastDay
	colKernels["date_trunc"] = func(k *kctx) (*frame.Column, bool, error) { return kernelTrunc(k, true) }
	colKernels["trunc"] = func(k *kctx) (*frame.Column, bool, error) { return kernelTrunc(k, false) }
	colKernels["datediff"] = kernelDateDiff
	colKernels["timestampadd"] = kernelTimestampAdd
	colKernels["date_format"] = kernelDateFormat
	for _, fn := range []string{"to_date", "try_to_date"} {
		colKernels[fn] = func(k *kctx) (*frame.Column, bool, error) { return kernelParseTime(k, true) }
	}
	for _, fn := range []string{"to_timestamp", "to_timestamp_ltz", "to_timestamp_ntz", "try_to_timestamp"} {
		colKernels[fn] = func(k *kctx) (*frame.Column, bool, error) { return kernelParseTime(k, false) }
	}
}

func kernelDateShift(k *kctx, sign int64) (*frame.Column, bool, error) {
	in, ok := k.ownerTime(frame.KindTimestamp, frame.KindDate)
	if !ok || !k.literals() || len(k.args) != 1 || k.out.Kind != frame.KindDate {
		return nil, false, nil
	}
	n, ok := k.litInt(0)
	if !ok || abs64(n) > 4_000_000 {
		return nil, false, nil
	}
	return k.fixedKernel(in, func(v int64) (int64, int) {
		days := floorDiv(v, microsPerDay)
		r := days + sign*n
		if !inRange(days) || !inRange(r) {
			return 0, stSlow
		}
		return r * microsPerDay, stOK
	})
}

// addMonthsDays is the day number of days + n months, clamped to the month's
// end the way addMonthsClamped does.
func addMonthsDays(days, n int64) (int64, bool) {
	y, m, d := civilFromDays(days)
	total := y*12 + int64(m-1) + n
	ny, nm := floorDiv(total, 12), int(floorMod(total, 12))+1
	if ny < 1 || ny > 9999 {
		return 0, false
	}
	if dim := daysInMonth(ny, nm); d > dim {
		d = dim
	}
	return daysFromCivil(ny, nm, d), true
}

func kernelAddMonths(k *kctx) (*frame.Column, bool, error) {
	in, ok := k.ownerTime(frame.KindTimestamp, frame.KindDate)
	if !ok || !k.literals() || len(k.args) != 1 || k.out.Kind != frame.KindDate {
		return nil, false, nil
	}
	n, ok := k.litInt(0)
	if !ok || abs64(n) > 1_000_000 {
		return nil, false, nil
	}
	return k.fixedKernel(in, func(v int64) (int64, int) {
		days := floorDiv(v, microsPerDay)
		if !inRange(days) {
			return 0, stSlow
		}
		r, ok := addMonthsDays(days, n)
		if !ok {
			return 0, stSlow
		}
		return r * microsPerDay, stOK
	})
}

func kernelLastDay(k *kctx) (*frame.Column, bool, error) {
	in, ok := k.ownerTime(frame.KindTimestamp, frame.KindDate)
	if !ok || len(k.args) != 0 || k.out.Kind != frame.KindDate {
		return nil, false, nil
	}
	return k.fixedKernel(in, func(v int64) (int64, int) {
		days := floorDiv(v, microsPerDay)
		if !inRange(days) {
			return 0, stSlow
		}
		y, m, _ := civilFromDays(days)
		return (daysFromCivil(y, m, daysInMonth(y, m))) * microsPerDay, stOK
	})
}

func kernelTrunc(k *kctx, allowTime bool) (*frame.Column, bool, error) {
	kinds := []frame.Kind{frame.KindTimestamp, frame.KindDate}
	outKind := frame.KindTimestamp
	if !allowTime {
		outKind = frame.KindDate
	}
	in, ok := k.ownerTime(kinds...)
	if !ok || !k.literals() || len(k.args) != 1 || k.out.Kind != outKind {
		return nil, false, nil
	}
	unit, ok := k.litStr(0)
	if !ok {
		return nil, false, nil
	}
	u := strings.ToUpper(strings.TrimSpace(unit))
	var f func(v int64) (int64, int)
	dayUnit := func(g func(days int64) int64) func(int64) (int64, int) {
		return func(v int64) (int64, int) {
			days := floorDiv(v, microsPerDay)
			if !inRange(days) {
				return 0, stSlow
			}
			return g(days) * microsPerDay, stOK
		}
	}
	timeUnit := func(per int64) func(int64) (int64, int) {
		return func(v int64) (int64, int) {
			if !inRange(floorDiv(v, microsPerDay)) {
				return 0, stSlow
			}
			return v - floorMod(v, per), stOK
		}
	}
	switch u {
	case "YEAR", "YYYY", "YY":
		f = dayUnit(func(d int64) int64 { y, _, _ := civilFromDays(d); return daysFromCivil(y, 1, 1) })
	case "QUARTER":
		f = dayUnit(func(d int64) int64 { y, m, _ := civilFromDays(d); return daysFromCivil(y, (m-1)/3*3+1, 1) })
	case "MONTH", "MM", "MON":
		f = dayUnit(func(d int64) int64 { y, m, _ := civilFromDays(d); return daysFromCivil(y, m, 1) })
	case "WEEK":
		f = dayUnit(func(d int64) int64 { return d - floorMod(d+3, 7) })
	case "DAY", "DD", "HOUR", "MINUTE", "SECOND", "MILLISECOND", "MICROSECOND":
		if !allowTime {
			f = func(int64) (int64, int) { return 0, stNull }
			break
		}
		per := map[string]int64{"DAY": microsPerDay, "DD": microsPerDay, "HOUR": 3_600_000_000, "MINUTE": 60_000_000,
			"SECOND": 1_000_000, "MILLISECOND": 1000, "MICROSECOND": 1}[u]
		f = timeUnit(per)
	default:
		f = func(int64) (int64, int) { return 0, stNull }
	}
	return k.fixedKernel(in, f)
}

func kernelDateDiff(k *kctx) (*frame.Column, bool, error) {
	a, ok := k.ownerTime(frame.KindTimestamp, frame.KindDate)
	if !ok || len(k.args) != 1 || k.cols[0] == nil || k.out.Kind != frame.KindInt || !k.argsPoison {
		return nil, false, nil
	}
	var bv []int64
	var bn []uint64
	var ok2 bool
	if bv, bn, ok2 = k.argFixed(0, frame.KindTimestamp); !ok2 {
		if bv, bn, ok2 = k.argFixed(0, frame.KindDate); !ok2 {
			return nil, false, nil
		}
	}
	nulls := orNulls(k.n, a.nulls, bn)
	out := make([]int64, k.n)
	var onulls []uint64
	var args []resolved
	for i := 0; i < k.n; i++ {
		if bitSet(nulls, i) {
			setBit(&onulls, k.n, i)
			continue
		}
		d1, d2 := floorDiv(a.vals[i], microsPerDay), floorDiv(bv[i], microsPerDay)
		if !inRange(d1) || !inRange(d2) || abs64(d1-d2) > 100000 { // time.Duration saturates near 106751 days
			if args == nil {
				args = append([]resolved(nil), k.args...)
			}
			v, null, err := k.slow(i, args, nil)
			if err != nil {
				return nil, false, err
			}
			if null || v.Null {
				setBit(&onulls, k.n, i)
			} else {
				out[i] = v.I
			}
			continue
		}
		out[i] = d1 - d2
	}
	return frame.AdoptFixed(k.out, out, onulls), true, nil
}

func kernelTimestampAdd(k *kctx) (*frame.Column, bool, error) {
	in, ok := k.ownerTime(frame.KindTimestamp, frame.KindDate)
	if !ok || !k.literals() || len(k.args) != 2 || k.out.Kind != frame.KindTimestamp {
		return nil, false, nil
	}
	unit, ok := k.litStr(0)
	if !ok {
		return nil, false, nil
	}
	n, ok := k.litInt(1)
	if !ok {
		return nil, false, nil
	}
	var per, months int64
	switch strings.ToUpper(unit) {
	case "YEAR":
		months = 12
	case "QUARTER":
		months = 3
	case "MONTH":
		months = 1
	case "WEEK":
		per = 7 * microsPerDay
	case "DAY", "DAYOFYEAR":
		per = microsPerDay
	case "HOUR":
		per = 3_600_000_000
	case "MINUTE":
		per = 60_000_000
	case "SECOND":
		per = 1_000_000
	case "MILLISECOND":
		per = 1000
	case "MICROSECOND":
		per = 1
	default:
		return nil, false, nil
	}
	if months != 0 {
		if abs64(n) > 12*10000/months+1 {
			return nil, false, nil
		}
		dm := n * months
		return k.fixedKernel(in, func(v int64) (int64, int) {
			days := floorDiv(v, microsPerDay)
			if !inRange(days) {
				return 0, stSlow
			}
			r, ok := addMonthsDays(days, dm)
			if !ok {
				return 0, stSlow
			}
			return r*microsPerDay + (v - days*microsPerDay), stOK
		})
	}
	if abs64(n) > (1<<62)/per {
		return nil, false, nil
	}
	delta := n * per
	return k.fixedKernel(in, func(v int64) (int64, int) {
		sum := v + delta
		if !inRange(floorDiv(v, microsPerDay)) || !inRange(floorDiv(sum, microsPerDay)) {
			return 0, stSlow
		}
		return sum, stOK
	})
}

// ---- date_format -----------------------------------------------------------

type fmtOp struct {
	letter byte
	count  int
	lit    string
}

// compileFormat reads a pattern's tokens into the ops the formatter writes, nil
// for a pattern with a letter it does not write itself.
func compileFormat(pattern string) []fmtOp {
	toks, err := tokenizePattern(pattern)
	if err != nil {
		return nil
	}
	ops := make([]fmtOp, 0, len(toks))
	for _, t := range toks {
		if t.letter == 0 {
			if n := len(ops); n > 0 && ops[n-1].letter == 0 {
				ops[n-1].lit += t.lit
				continue
			}
			ops = append(ops, fmtOp{lit: t.lit})
			continue
		}
		switch t.letter {
		case 'y', 'M', 'L', 'd', 'D', 'E', 'a', 'H', 'h', 'K', 'k', 'm', 's', 'S', 'Q', 'q':
			ops = append(ops, fmtOp{letter: t.letter, count: t.count})
		default:
			return nil
		}
	}
	return ops
}

func appendPad(b []byte, v int64, width int) []byte {
	var tmp [20]byte
	p := len(tmp)
	for ; v > 0; v /= 10 {
		p--
		tmp[p] = byte('0' + v%10)
	}
	for n := len(tmp) - p; n < width; n++ {
		b = append(b, '0')
	}
	return append(b, tmp[p:]...)
}

func appendFormat(b []byte, ops []fmtOp, v int64) []byte {
	days := floorDiv(v, microsPerDay)
	tod := v - days*microsPerDay
	y, m, d := civilFromDays(days)
	var doy int64 = -1
	hour := int(tod / 3_600_000_000)
	for i := range ops {
		op := &ops[i]
		n := op.count
		switch op.letter {
		case 0:
			b = append(b, op.lit...)
		case 'y':
			if n == 2 {
				b = appendPad(b, y%100, 2)
			} else {
				b = appendPad(b, y, n)
			}
		case 'M', 'L':
			switch {
			case n <= 2:
				b = appendPad(b, int64(m), n)
			case n == 3:
				b = append(b, monthShort[m-1]...)
			case n == 4:
				b = append(b, monthFull[m-1]...)
			default:
				b = append(b, monthShort[m-1][0])
			}
		case 'd':
			b = appendPad(b, int64(d), n)
		case 'D':
			if doy < 0 {
				doy = days - daysFromCivil(y, 1, 1) + 1
			}
			b = appendPad(b, doy, n)
		case 'E':
			wd := floorMod(days+4, 7)
			switch {
			case n <= 3:
				b = append(b, dayShort[wd]...)
			case n == 4:
				b = append(b, dayFull[wd]...)
			default:
				b = append(b, dayShort[wd][0])
			}
		case 'a':
			if hour < 12 {
				b = append(b, "AM"...)
			} else {
				b = append(b, "PM"...)
			}
		case 'H':
			b = appendPad(b, int64(hour), n)
		case 'h':
			h := hour % 12
			if h == 0 {
				h = 12
			}
			b = appendPad(b, int64(h), n)
		case 'K':
			b = appendPad(b, int64(hour%12), n)
		case 'k':
			h := hour
			if h == 0 {
				h = 24
			}
			b = appendPad(b, int64(h), n)
		case 'm':
			b = appendPad(b, tod/60_000_000%60, n)
		case 's':
			b = appendPad(b, tod/1_000_000%60, n)
		case 'S':
			var frac [9]byte
			us := tod % 1_000_000
			for j := 5; j >= 0; j-- {
				frac[j] = byte('0' + us%10)
				us /= 10
			}
			frac[6], frac[7], frac[8] = '0', '0', '0'
			b = append(b, frac[:n]...)
		case 'Q', 'q':
			q := int64((m-1)/3 + 1)
			switch {
			case n <= 2:
				b = appendPad(b, q, n)
			case n == 3:
				b = append(b, 'Q')
				b = appendPad(b, q, 1)
			default:
				b = append(b, [...]string{"1st", "2nd", "3rd", "4th"}[q-1]...)
				b = append(b, " quarter"...)
			}
		}
	}
	return b
}

func kernelDateFormat(k *kctx) (*frame.Column, bool, error) {
	in, ok := k.ownerTime(frame.KindTimestamp, frame.KindDate)
	if !ok || !k.literals() || len(k.args) != 1 || k.out.Kind != frame.KindString {
		return nil, false, nil
	}
	pattern, ok := k.litStr(0)
	if !ok {
		return nil, false, nil
	}
	ops := compileFormat(pattern)
	if ops == nil {
		return nil, false, nil
	}
	out := newTextOut(k.n, k.n*(len(pattern)+4))
	var onulls []uint64
	var args []resolved
	for i := 0; i < k.n; i++ {
		if bitSet(in.nulls, i) {
			setBit(&onulls, k.n, i)
			continue
		}
		v := in.vals[i]
		if !inRange(floorDiv(v, microsPerDay)) {
			if args == nil {
				args = append([]resolved(nil), k.args...)
			}
			cv, null, err := k.slow(i, args, nil)
			if err != nil {
				return nil, false, err
			}
			if null || cv.Null {
				setBit(&onulls, k.n, i)
			} else {
				out.text[i] = cv.S
			}
			continue
		}
		out.open(i)
		out.buf = appendFormat(out.buf, ops, v)
		if !out.close(i) {
			return nil, false, nil
		}
	}
	return frame.AdoptText(k.out, out.finish(), onulls), true, nil
}

// ---- to_date / to_timestamp -------------------------------------------------

type parseOp struct {
	letter byte // 0: literal
	count  int
	lit    string // lower-cased
	// adj marks a year run into the numeric field after it (yyyyMMdd).
	adj bool
}

// compileParse is the plan for the fixed-width numeric patterns: yyyy MM dd HH
// mm ss and S's, joined by literals with no digits. Anything else is nil.
func compileParse(pattern string) []parseOp {
	toks, err := tokenizePattern(pattern)
	if err != nil {
		return nil
	}
	var ops []parseOp
	adj := false
	seen := map[byte]bool{}
	for i, t := range toks {
		if t.letter == 0 {
			for j := 0; j < len(t.lit); j++ {
				if c := t.lit[j]; c >= 0x80 || (c >= '0' && c <= '9') {
					return nil
				}
			}
			ops = append(ops, parseOp{lit: strings.ToLower(t.lit)})
			continue
		}
		switch {
		case t.letter == 'y' && t.count == 4:
			// The year is 4 to 19 digits, and next to a numeric field (the
			// mainframe yyyyMMdd) Java gives the later fields their fixed
			// widths first and the year the rest. The plan reads exactly four
			// digits and then the fixed fields; any text with another digit
			// count then fails to land on the end or on the next literal and
			// goes to the per-cell function, so only the one case where the
			// two readings coincide is answered here.
			adj = i+1 < len(toks) && toks[i+1].letter != 0
			if adj && toks[i+1].letter == 'S' {
				return nil // a fraction is not an adjacent-value field
			}
		case (t.letter == 'M' || t.letter == 'd' || t.letter == 'H' || t.letter == 'm' || t.letter == 's') && t.count == 2:
		case t.letter == 'S' && t.count >= 1 && t.count <= 9:
		default:
			return nil
		}
		if seen[t.letter] {
			return nil
		}
		seen[t.letter] = true
		ops = append(ops, parseOp{letter: t.letter, count: t.count, adj: t.letter == 'y' && adj})
	}
	return ops
}

func two(s string, p int) (int, bool) {
	if p+2 > len(s) {
		return 0, false
	}
	a, b := s[p], s[p+1]
	if a < '0' || a > '9' || b < '0' || b > '9' {
		return 0, false
	}
	return int(a-'0')*10 + int(b-'0'), true
}

// parseMicros reads s by the plan; ok is false for text the plan does not
// accept outright (the per-cell function then decides, and raises if need be).
func parseMicros(s string, ops []parseOp) (int64, bool) {
	year, month, day := int64(1970), 1, 1
	hour, minute, second, nano := 0, 0, 0, 0
	pos := 0
	for i := range ops {
		op := &ops[i]
		switch op.letter {
		case 0:
			l := len(op.lit)
			if len(s)-pos < l {
				return 0, false
			}
			for j := 0; j < l; j++ {
				c := s[pos+j]
				if c >= 'A' && c <= 'Z' {
					c += 'a' - 'A'
				}
				if c != op.lit[j] {
					return 0, false
				}
			}
			pos += l
		case 'y':
			if len(s)-pos < 4 {
				return 0, false
			}
			var v int64
			for j := 0; j < 4; j++ {
				c := s[pos+j]
				if c < '0' || c > '9' {
					return 0, false
				}
				v = v*10 + int64(c-'0')
			}
			if !op.adj && pos+4 < len(s) && s[pos+4] >= '0' && s[pos+4] <= '9' {
				return 0, false
			}
			year = v
			pos += 4
		case 'S':
			n := op.count
			if len(s)-pos < n {
				return 0, false
			}
			var v int64
			for j := 0; j < n; j++ {
				c := s[pos+j]
				if c < '0' || c > '9' {
					return 0, false
				}
				v = v*10 + int64(c-'0')
			}
			for j := n; j < 9; j++ {
				v *= 10
			}
			nano = int(v)
			pos += n
		default:
			v, ok := two(s, pos)
			if !ok {
				return 0, false
			}
			pos += 2
			switch op.letter {
			case 'M':
				month = v
			case 'd':
				day = v
			case 'H':
				hour = v
			case 'm':
				minute = v
			case 's':
				second = v
			}
		}
	}
	if pos != len(s) || month < 1 || month > 12 || day < 1 || day > daysInMonth(year, month) ||
		hour > 23 || minute > 59 || second > 59 {
		return 0, false
	}
	days := daysFromCivil(year, month, day)
	return days*microsPerDay + int64(hour)*3_600_000_000 + int64(minute)*60_000_000 + int64(second)*1_000_000 + int64(nano/1000), true
}

// renderInt is v as decimal digits with a leading minus for a negative, the
// text Spark's cast to string gives, in buf. The result aliases buf and is
// only good until the next call; parseMicros keeps nothing of it. A negative
// or short value simply fails the plan and goes to the per-cell function.
func renderInt(buf *[20]byte, v int64) string {
	i := len(buf)
	u := uint64(v) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	if v < 0 {
		u = -u
	}
	for {
		i--
		buf[i] = byte('0' + u%10)
		u /= 10
		if u == 0 {
			break
		}
	}
	if v < 0 {
		i--
		buf[i] = '-'
	}
	return unsafe.String(&buf[i], len(buf)-i)
}

func kernelParseTime(k *kctx, toDate bool) (*frame.Column, bool, error) {
	text, ok := k.ownerText()
	var ints []int64
	if !ok {
		// A mainframe PIC 9(8) date is an integer, and Spark (and the row
		// path) parses its decimal rendering with the pattern. The same
		// parser runs over the digits rendered into a scratch buffer.
		ints, ok = k.ownerFixed(frame.KindInt)
	}
	wantKind := frame.KindTimestamp
	if toDate {
		wantKind = frame.KindDate
	}
	if !ok || !k.literals() || len(k.args) != 1 || k.out.Kind != wantKind {
		return nil, false, nil
	}
	pattern, ok := k.litStr(0)
	if !ok {
		return nil, false, nil
	}
	ops := compileParse(pattern)
	if ops == nil {
		return nil, false, nil
	}
	nulls := k.ownerNulls()
	out := make([]int64, k.n)
	var onulls []uint64
	var args []resolved
	var scratch [20]byte
	for i := 0; i < k.n; i++ {
		if bitSet(nulls, i) {
			setBit(&onulls, k.n, i)
			continue
		}
		var cell string
		if ints != nil {
			cell = renderInt(&scratch, ints[i])
		} else {
			cell = text[i]
		}
		if v, ok := parseMicros(cell, ops); ok {
			if toDate {
				v = floorDiv(v, microsPerDay) * microsPerDay
			}
			out[i] = v
			continue
		}
		if args == nil {
			args = append([]resolved(nil), k.args...)
		}
		cv, null, err := k.slow(i, args, nil)
		if err != nil {
			return nil, false, err
		}
		if null || cv.Null {
			setBit(&onulls, k.n, i)
			continue
		}
		if cv.Kind != wantKind {
			return nil, false, nil
		}
		out[i] = frame.Pack(cv)
	}
	return frame.AdoptFixed(k.out, out, onulls), true, nil
}
