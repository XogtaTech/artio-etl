package transforms

// to_char, to_varchar, to_number and try_to_number: Spark's number format model.
//
// A format is, in order and all optional but the digits,
//
//	[MI|S] [$] [0|9|G|,]* [.|D] [0|9]* [PR|MI|S]
//
// with at least one digit and the separators strictly between digits. Letters
// are case-insensitive. 9 is a digit that may be blank, 0 is a digit that is
// always printed; the rest are signs, a currency mark and the separators.
//
// to_char is a layout: the integer digits are right-aligned into the integer
// slots, the fraction fills its slots with zeros, a number that does not fit
// prints '#' in every digit slot, and the sign characters are inserted next to
// the first and last printed character. The rules below were fitted against
// Spark 4.2 over a few thousand (value, format) pairs rather than read from its
// source, so each odd-looking step (the zero that appears before a bare
// decimal point, the point that is blanked when there are no fraction digits)
// is one that Spark does.

import (
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"unicode"

	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
)

type numFormat struct {
	lead    string // "", "S" or "MI"
	dollar  bool
	intTok  []byte // '0', '9' or ',' in order
	hasDot  bool
	fracTok []byte // '0' or '9'
	trail   string // "", "S", "MI" or "PR"
	nInt    int    // digit slots before the point
	nFrac   int
	text    string // the format as written, upper-cased, for messages
}

func invalidFormat(sub, f, detail string) error {
	return fmt.Errorf("INVALID_FORMAT.%s: the format is invalid: '%s'. %s", sub, f, detail)
}

// parseNumFormat validates a format the way Spark's ToNumberParser does.
func parseNumFormat(raw string) (*numFormat, error) {
	f := strings.ToUpper(raw)
	if f == "" {
		return nil, invalidFormat("EMPTY", f, "The number format string cannot be empty.")
	}
	digits := 0
	for _, c := range f {
		if c == '0' || c == '9' {
			digits++
		}
	}
	if digits == 0 {
		return nil, invalidFormat("WRONG_NUM_DIGIT", f, "The format string requires at least one number digit.")
	}
	nf := &numFormat{text: f}
	i := 0
	has := func(s string) bool { return strings.HasPrefix(f[i:], s) }
	switch {
	case has("MI"):
		nf.lead, i = "MI", i+2
	case has("S"):
		nf.lead, i = "S", i+1
	}
	if has("$") {
		nf.dollar = true
		i++
	}
	for i < len(f) {
		c := f[i]
		if c == '0' || c == '9' {
			nf.intTok = append(nf.intTok, c)
			nf.nInt++
		} else if c == ',' || c == 'G' {
			nf.intTok = append(nf.intTok, ',')
		} else {
			break
		}
		i++
	}
	if i < len(f) && (f[i] == '.' || f[i] == 'D') {
		nf.hasDot = true
		i++
		for i < len(f) && (f[i] == '0' || f[i] == '9') {
			nf.fracTok = append(nf.fracTok, f[i])
			nf.nFrac++
			i++
		}
	}
	switch {
	case has("PR"):
		nf.trail, i = "PR", i+2
	case has("MI"):
		nf.trail, i = "MI", i+2
	case has("S"):
		nf.trail, i = "S", i+1
	}
	if i < len(f) {
		return nil, nf.explain(f, i)
	}
	if nf.lead != "" && nf.lead == nf.trail {
		tok := nf.lead
		return nil, invalidFormat("WRONG_NUM_TOKEN", f, "At most one "+tok+" is allowed in the number format.")
	}
	// Separators sit between digits: not first, not last, not doubled, and
	// only before the point.
	for k, c := range nf.intTok {
		if c == ',' && (k == 0 || k == len(nf.intTok)-1 || nf.intTok[k-1] == ',') {
			return nil, invalidFormat("CONT_THOUSANDS_SEPS", f,
				"Thousands separators (, or G) must have digits in between them in the number format.")
		}
	}
	return nf, nil
}

// explain names why the format stopped parsing at byte i.
func (nf *numFormat) explain(f string, i int) error {
	rest := f[i:]
	count := func(tok string) int { return strings.Count(f, tok) }
	switch {
	case rest[0] == '$' && count("$") > 1:
		return invalidFormat("WRONG_NUM_TOKEN", f, "At most one $ is allowed in the number format.")
	case rest[0] == '$':
		return invalidFormat("CUR_MUST_BEFORE_DIGIT", f, "Currency characters must appear before digits in the number format.")
	case rest[0] == '.' || rest[0] == 'D':
		return invalidFormat("WRONG_NUM_TOKEN", f, "At most one . or D is allowed in the number format.")
	case (rest[0] == ',' || rest[0] == 'G') && nf.hasDot:
		return invalidFormat("THOUSANDS_SEPS_MUST_BEFORE_DEC", f,
			"Thousands separators (, or G) may not appear after the decimal point in the number format.")
	}
	return invalidFormat("UNEXPECTED_TOKEN", f, fmt.Sprintf("Found the unexpected %q in the format string; the structure of the format string must match: `[MI|S]` `[$]` `[0|9|G|,]*` `[.|D]` `[0|9]*` `[$]` `[PR|MI|S]`.", rest[:1]))
}

// fmtNum is an exact decimal split into its digits: d has no leading zeros
// and f no trailing ones, so zero is two empty strings.
type fmtNum struct {
	neg  bool
	d, f string
}

func (n fmtNum) isZero() bool { return n.d == "" && n.f == "" }

// mkFmtNum builds a fmtNum from mantissa digits and a power of ten, rounding
// half up (away from zero) to at most maxScale fraction digits.
func mkFmtNum(neg bool, mant string, exp10 int, maxScale int) fmtNum {
	var d, f string
	switch {
	case exp10 >= 0:
		d = mant + strings.Repeat("0", exp10)
	case len(mant) > -exp10:
		d, f = mant[:len(mant)+exp10], mant[len(mant)+exp10:]
	default:
		f = strings.Repeat("0", -exp10-len(mant)) + mant
	}
	if len(f) > maxScale {
		roundUp := f[maxScale] >= '5'
		f = f[:maxScale]
		if roundUp {
			bi, _ := new(big.Int).SetString("0"+d+f, 10)
			bi.Add(bi, big.NewInt(1))
			s := bi.String()
			if len(s) < len(d)+len(f) {
				s = strings.Repeat("0", len(d)+len(f)-len(s)) + s
			}
			d, f = s[:len(s)-len(f)], s[len(s)-len(f):]
		}
	}
	d = strings.TrimLeft(d, "0")
	f = strings.TrimRight(f, "0")
	n := fmtNum{d: d, f: f}
	n.neg = neg && !n.isZero()
	return n
}

// parseDecimalText reads a plain or scientific decimal. ok is false when the
// text is not one.
func parseDecimalText(s string) (neg bool, mant string, exp10 int, ok bool) {
	i := 0
	if i < len(s) && (s[i] == '+' || s[i] == '-') {
		neg = s[i] == '-'
		i++
	}
	var ip, fp strings.Builder
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		ip.WriteByte(s[i])
		i++
	}
	if i < len(s) && s[i] == '.' {
		i++
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			fp.WriteByte(s[i])
			i++
		}
	}
	if ip.Len()+fp.Len() == 0 {
		return false, "", 0, false
	}
	e := 0
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		esign := 1
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			if s[i] == '-' {
				esign = -1
			}
			i++
		}
		start := i
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			e = e*10 + int(s[i]-'0')
			if e > 100000 {
				return false, "", 0, false
			}
			i++
		}
		if i == start {
			return false, "", 0, false
		}
		e *= esign
	}
	if i != len(s) {
		return false, "", 0, false
	}
	return neg, ip.String() + fp.String(), e - fp.Len(), true
}

func outOfRange(v string, p, s int) error {
	return fmt.Errorf("NUMERIC_VALUE_OUT_OF_RANGE: %s cannot be represented as Decimal(%d, %d)", v, p, s)
}

// numberToDigits is the implicit cast to_char applies to its first argument:
// to DECIMAL, which for a double is DECIMAL(30,15), for a string DECIMAL(38,18)
// and for an integer DECIMAL(20,0). A NaN or an infinity answers null.
func numberToDigits(v frame.Value) (n fmtNum, null bool, err error) {
	switch v.Kind {
	case frame.KindInt:
		return mkFmtNum(v.I < 0, strings.TrimPrefix(strings.TrimPrefix(strconv.FormatInt(v.I, 10), "-"), "+"), 0, 0), false, nil
	case frame.KindDecimal:
		s := v.Unscaled().String()
		neg := strings.HasPrefix(s, "-")
		return mkFmtNum(neg, strings.TrimPrefix(s, "-"), -int(v.Scale), int(v.Scale)), false, nil
	case frame.KindFloat:
		if math.IsNaN(v.F) || math.IsInf(v.F, 0) {
			return fmtNum{}, true, nil
		}
		text := strconv.FormatFloat(v.F, 'e', -1, 64)
		neg, mant, e, _ := parseDecimalText(text)
		n = mkFmtNum(neg, mant, e, 15)
		if len(n.d) > 15 {
			return fmtNum{}, false, outOfRange(strconv.FormatFloat(v.F, 'f', -1, 64), 30, 15)
		}
		return n, false, nil
	case frame.KindString:
		text := strings.TrimSpace(v.S)
		neg, mant, e, ok := parseDecimalText(text)
		if !ok {
			return fmtNum{}, false, fmt.Errorf("CAST_INVALID_INPUT: the value '%s' of the type \"STRING\" cannot be cast to \"DECIMAL(38,18)\" because it is malformed", v.S)
		}
		n = mkFmtNum(neg, mant, e, 18)
		if len(n.d) > 20 {
			return fmtNum{}, false, outOfRange(text, 38, 18)
		}
		return n, false, nil
	}
	return fmtNum{}, false, fmt.Errorf("DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE: to_char needs a numeric, date or timestamp first argument, found %s", v.Kind)
}

// layout renders n through the format.
func (nf *numFormat) layout(n fmtNum) string {
	overflow := len(n.d) > nf.nInt || len(n.f) > nf.nFrac
	var t []byte
	if nf.dollar {
		t = append(t, '$')
	}
	// Integer slots, right to left. A slot with no digit left for it is a zero
	// when its group of digits (the run between separators) starts with a 0 and
	// a blank when it starts with a 9.
	slots := make([]byte, len(nf.intTok))
	zeroGroup := make([]bool, len(nf.intTok))
	for k := 0; k < len(nf.intTok); {
		j := k
		for j < len(nf.intTok) && nf.intTok[j] != ',' {
			j++
		}
		for m := k; m < j; m++ {
			zeroGroup[m] = nf.intTok[k] == '0'
		}
		k = j + 1
	}
	p := len(n.d) - 1
	for k := len(nf.intTok) - 1; k >= 0; k-- {
		switch {
		case nf.intTok[k] == ',':
			slots[k] = ','
		case overflow:
			slots[k] = '#'
		case p >= 0:
			slots[k] = n.d[p]
			p--
		case zeroGroup[k]:
			slots[k] = '0'
		default:
			slots[k] = ' '
		}
	}
	// A separator prints only after a printed digit.
	for k, c := range slots {
		if c == ',' && (overflow || k == 0 || slots[k-1] == ' ') {
			slots[k] = ' '
		}
	}
	t = append(t, slots...)
	dot := -1
	if nf.hasDot {
		dot = len(t)
		t = append(t, '.')
		for k := range nf.fracTok {
			switch {
			case overflow:
				t = append(t, '#')
			case k < len(n.f):
				t = append(t, n.f[k])
			default:
				t = append(t, '0')
			}
		}
	}
	insertAt := func(i int, c byte) {
		t = append(t, 0)
		copy(t[i+1:], t[i:])
		t[i] = c
		if dot >= i {
			dot++
		}
	}
	firstNonBlank := func() int {
		for i, c := range t {
			if c != ' ' {
				return i
			}
		}
		return len(t)
	}
	lastNonBlank := func() int {
		for i := len(t) - 1; i >= 0; i-- {
			if t[i] != ' ' {
				return i + 1
			}
		}
		return 0
	}
	signChar := func(tok string) byte {
		switch tok {
		case "S":
			if n.neg {
				return '-'
			}
			return '+'
		default: // MI
			if n.neg {
				return '-'
			}
			return ' '
		}
	}
	if nf.lead != "" {
		insertAt(firstNonBlank(), signChar(nf.lead))
	}
	if nf.trail == "PR" && n.neg {
		insertAt(firstNonBlank(), '<')
	}
	// A bare decimal point is preceded by a zero, unless a sign took the place.
	if dot > 0 && t[dot-1] == ' ' {
		t[dot-1] = '0'
	}
	if dot >= 0 && nf.nFrac == 0 {
		t[dot] = ' '
	}
	switch nf.trail {
	case "S", "MI":
		insertAt(lastNonBlank(), signChar(nf.trail))
	case "PR":
		if n.neg {
			insertAt(lastNonBlank(), '>')
		} else {
			t = append(t, ' ', ' ')
		}
	}
	return string(t)
}

// digitGroups are the runs of digit slots between separators, each with
// whether it starts with a 0.
func (nf *numFormat) digitGroups() (lens []int, zero []bool) {
	for k := 0; k < len(nf.intTok); {
		j := k
		for j < len(nf.intTok) && nf.intTok[j] != ',' {
			j++
		}
		lens = append(lens, j-k)
		zero = append(zero, nf.intTok[k] == '0')
		k = j + 1
	}
	return lens, zero
}

func mismatchInput(nf *numFormat, in string) error {
	return fmt.Errorf("INVALID_FORMAT.MISMATCH_INPUT: the format is invalid: %s. The input \"STRING\" %s does not match the format", nf.text, in)
}

// isInputSpace is Java's Character.isWhitespace restricted to ASCII, which is
// what to_number lets sit inside a number: tab to carriage return, the four
// separators 0x1C-0x1F, and the space. A no-break space is not one.
func isInputSpace(r rune) bool {
	return r == ' ' || (r >= 9 && r <= 13) || (r >= 28 && r <= 31)
}

// unicodeDigit is Character.digit for a BMP decimal digit.
func unicodeDigit(r rune) (byte, bool) {
	if r > 0xFFFF || !unicode.IsDigit(r) {
		return 0, false
	}
	start := r
	for start > 0 && unicode.IsDigit(start-1) {
		start--
	}
	return byte('0' + (r-start)%10), true
}

// parseNumber reads in against the format and answers the sign and digits.
//
// The input is, in order: a '<' if the format ends in PR, the leading sign,
// the '$', then the number with spaces allowed anywhere inside it and at both
// ends, then the trailing sign or the '>'. Spaces are not allowed before the
// '$' or a leading sign, or after the trailing sign. The integer digits are
// matched against the format's digit groups from the right: an input group
// may be shorter than its format group, a group that starts with 0 in the
// format must be exactly as long, and a format group with no input left for it
// must start with 9.
func (nf *numFormat) parseNumber(in string) (neg bool, d, f string, err error) {
	rs := []rune(in)
	i := 0
	angle := false
	sign := func(allowPlus bool) bool {
		if i < len(rs) && (rs[i] == '-' || (allowPlus && rs[i] == '+')) {
			i++
			return rs[i-1] == '-'
		}
		return false
	}
	if nf.trail == "PR" && i < len(rs) && rs[i] == '<' {
		angle = true
		i++
	}
	lead := false
	switch nf.lead {
	case "S":
		lead = sign(true)
	case "MI":
		lead = sign(false)
	}
	if nf.dollar {
		if i >= len(rs) || rs[i] != '$' {
			return false, "", "", mismatchInput(nf, in)
		}
		i++
	}
	// The number, with the spaces inside and around it. A space is only
	// accepted next to a digit, or at an end where the format has a digit slot.
	var region []rune
	for i < len(rs) {
		r := rs[i]
		if _, ok := unicodeDigit(r); isInputSpace(r) || ok || r == ',' || (r == '.' && nf.hasDot) {
			region = append(region, r)
			i++
			continue
		}
		break
	}
	isDigit := func(k int) bool {
		if k < 0 || k >= len(region) {
			return false
		}
		_, ok := unicodeDigit(region[k])
		return ok
	}
	for a := 0; a < len(region); {
		if !isInputSpace(region[a]) {
			a++
			continue
		}
		b := a
		for b < len(region) && isInputSpace(region[b]) {
			b++
		}
		ok := isDigit(a-1) || isDigit(b) || (a > 0 && region[a-1] == ',') || (b < len(region) && region[b] == ',') ||
			(a == 0 && nf.nInt > 0) ||
			(b == len(region) && nf.nFrac > 0 && a > 0 && region[a-1] == '.')
		if !ok {
			return false, "", "", mismatchInput(nf, in)
		}
		a = b
	}
	stripped := region[:0:0]
	for _, r := range region {
		if !isInputSpace(r) {
			stripped = append(stripped, r)
		}
	}
	region = stripped
	trailNeg := false
	switch nf.trail {
	case "S":
		trailNeg = sign(true)
	case "MI":
		trailNeg = sign(false)
	case "PR":
		if angle {
			if i >= len(rs) || rs[i] != '>' {
				return false, "", "", mismatchInput(nf, in)
			}
			i++
		}
	}
	if i != len(rs) {
		return false, "", "", mismatchInput(nf, in)
	}

	var intPart, fracPart []rune
	dotAt := -1
	for k, r := range region {
		if r == '.' {
			if dotAt >= 0 {
				return false, "", "", mismatchInput(nf, in)
			}
			dotAt = k
		}
	}
	if dotAt >= 0 {
		intPart, fracPart = region[:dotAt], region[dotAt+1:]
	} else {
		intPart = region
	}
	for _, r := range fracPart {
		if r == ',' {
			return false, "", "", mismatchInput(nf, in)
		}
	}
	var digits strings.Builder
	var frac strings.Builder
	for _, r := range fracPart {
		c, _ := unicodeDigit(r)
		frac.WriteByte(c)
	}
	if frac.Len() > nf.nFrac {
		return false, "", "", mismatchInput(nf, in)
	}
	var groups [][]rune
	if len(intPart) > 0 {
		cur := []rune{}
		for _, r := range intPart {
			if r == ',' {
				groups = append(groups, cur)
				cur = []rune{}
				continue
			}
			cur = append(cur, r)
		}
		groups = append(groups, cur)
	}
	glens, gzero := nf.digitGroups()
	loneZero := false
	if len(glens) == 0 && len(groups) > 0 {
		// A format with no integer digits, such as '.9', and digits but no
		// point in the input. Spark reads them as fraction digits that are
		// all zeros, and raises out of range for any other.
		if len(groups) == 1 && dotAt < 0 && len(groups[0]) <= nf.nFrac {
			for _, r := range groups[0] {
				if c, _ := unicodeDigit(r); c != '0' {
					return false, "", "", outOfRange("0", nf.nInt+nf.nFrac, nf.nFrac)
				}
			}
			groups, loneZero = nil, true
		} else {
			return false, "", "", mismatchInput(nf, in)
		}
	}
	if len(groups) > len(glens) {
		return false, "", "", mismatchInput(nf, in)
	}
	var parts [][]byte
	for j := 0; j < len(glens); j++ {
		fi := len(glens) - 1 - j
		var g []rune
		if gi := len(groups) - 1 - j; gi >= 0 {
			g = groups[gi]
			if len(g) > glens[fi] || (gzero[fi] && len(g) != glens[fi]) {
				return false, "", "", mismatchInput(nf, in)
			}
		} else if gzero[fi] {
			return false, "", "", mismatchInput(nf, in)
		}
		part := make([]byte, 0, len(g))
		for _, r := range g {
			c, _ := unicodeDigit(r)
			part = append(part, c)
		}
		parts = append([][]byte{part}, parts...)
	}
	for _, part := range parts {
		digits.Write(part)
	}
	if digits.Len()+frac.Len() == 0 && !loneZero {
		return false, "", "", mismatchInput(nf, in)
	}
	f = frac.String() + strings.Repeat("0", nf.nFrac-frac.Len())
	d = strings.TrimLeft(digits.String(), "0")
	return (angle != lead) != trailNeg, d, f, nil
}

// toNumber is to_number and, with lenient set, try_to_number.
func toNumber(name string, lenient bool) Fn {
	return func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) != 1 {
			return frame.Value{}, fmt.Errorf("WRONG_NUM_ARGS: %s requires 2 parameters, found %d", name, len(args)+1)
		}
		if args[0].isNull() {
			return frame.NullOf(frame.KindDecimal), nil
		}
		nf, err := parseNumFormat(args[0].asString())
		if err != nil {
			return frame.Value{}, err
		}
		if nf.nInt+nf.nFrac > 38 {
			return frame.Value{}, fmt.Errorf("DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION: decimal precision %d exceeds max precision 38", nf.nInt+nf.nFrac)
		}
		// A null answer still has the format's type: decimal(digits, fraction).
		null := frame.Value{Null: true, Kind: frame.KindDecimal, Scale: int32(nf.nFrac)} // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
		if o.Null {
			return null, nil
		}
		neg, d, f, err := nf.parseNumber(castToString(o).S)
		if err != nil {
			if lenient {
				return null, nil
			}
			return frame.Value{}, err
		}
		p := int32(max(nf.nInt+nf.nFrac, 1)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
		unscaled, perr := decimal.ParseWide("0"+d+f, 0)
		if perr != nil || !unscaled.FitsPrecision(p) {
			return frame.Value{}, outOfRange(d+"."+f, nf.nInt+nf.nFrac, nf.nFrac)
		}
		if neg {
			unscaled = unscaled.Neg()
		}
		return frame.DecimalOf(unscaled, int32(nf.nFrac), p), nil // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	}
}

func init() {
	toChar := func(name string) Fn {
		return func(o frame.Value, args []resolved) (frame.Value, error) {
			if len(args) != 1 {
				return frame.Value{}, fmt.Errorf("WRONG_NUM_ARGS: %s requires 2 parameters, found %d", name, len(args)+1)
			}
			if args[0].isNull() {
				return frame.NullOf(frame.KindString), nil
			}
			if o.Kind == frame.KindDate || o.Kind == frame.KindTimestamp {
				if o.Null {
					return frame.NullOf(frame.KindString), nil
				}
				return registry["date_format"].fn(o, args)
			}
			nf, err := parseNumFormat(args[0].asString())
			if err != nil {
				return frame.Value{}, err
			}
			if o.Null {
				return frame.NullOf(frame.KindString), nil
			}
			n, null, err := numberToDigits(o)
			if err != nil {
				return frame.Value{}, err
			}
			if null {
				return frame.NullOf(frame.KindString), nil
			}
			return frame.Str(nf.layout(n)), nil
		}
	}
	// Null-safe so the format is checked even when the value is null: Spark
	// rejects a bad format at analysis, whatever the row holds.
	register("to_char", "string", frame.KindString, true, toChar("to_char"))
	register("to_varchar", "string", frame.KindString, true, toChar("to_varchar"))
	register("to_number", "string", frame.KindDecimal, true, toNumber("to_number", false))
	register("try_to_number", "string", frame.KindDecimal, true, toNumber("try_to_number", true))
}
