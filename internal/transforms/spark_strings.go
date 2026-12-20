package transforms

// String functions, held to Spark 4.2's answers.
//
// Each one here replaced a looser version that agreed with Spark on the happy
// path and differed on an edge: substring with a start of zero, trim removing
// tabs (Spark trims only the space character), initcap collapsing runs of
// spaces, replace with a null search string, locate ignoring its position
// argument. The cases that pin each edge are in scripts/gen_cases.py, and the
// answers are Spark's.
//
// Null handling is mostly not here: Apply answers null for a null input to any
// function in the string group, which is Spark's rule, and the exceptions
// (concat_ws, format_string) are named in nullTolerantFns.

import (
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"math"
	"math/bits"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// argInt reads an integral argument.
func argInt(a resolved) (int64, bool) {
	if a.lit {
		switch v := a.raw.(type) {
		case int64:
			return v, true
		case int:
			return int64(v), true
		}
	} else if a.val.Kind == frame.KindInt && !a.val.Null {
		return a.val.I, true
	}
	f, ok := a.asFloat()
	if !ok || math.IsNaN(f) {
		return 0, false
	}
	return int64(f), true
}

// sparkSubstring is UTF8String.substringSQL: positions are 1-based, zero counts
// as one, a negative start counts from the end, and a negative length is empty.
func sparkSubstring(s string, pos, length int64) string {
	if isASCII(s) {
		start, end, ok := substringRange(int64(len(s)), pos, length)
		if !ok {
			return ""
		}
		return s[start:end]
	}
	r := []rune(s)
	start, end, ok := substringRange(int64(len(r)), pos, length)
	if !ok {
		return ""
	}
	return string(r[start:end])
}

// substringRange is the half-open character range substringSQL selects from a
// string of n characters.
func substringRange(n, pos, length int64) (start, end int64, ok bool) {
	switch {
	case pos > 0:
		start = pos - 1
	case pos < 0:
		start = n + pos
	}
	end = n
	if length != math.MaxInt32 {
		end = start + length
		if length > 0 && end < start { // saturate rather than wrap
			end = math.MaxInt64
		}
	}
	if start < 0 {
		start = 0
	}
	if start >= n || start >= end {
		return 0, 0, false
	}
	if end > n {
		end = n
	}
	return start, end, true
}

// upperSpecial are the characters Java's toUpperCase expands to more than one
// character, which Go's rune-wise mapping leaves alone.
var upperSpecial = map[rune]string{
	'ß': "SS", 'ŉ': "ʼN", 'ǰ': "J̌",
	'ΐ': "Ϊ́", 'ΰ': "Ϋ́", 'և': "ԵՒ",
	'ẖ': "H̱", 'ẗ': "T̈", 'ẘ': "W̊", 'ẙ': "Y̊", 'ẚ': "Aʾ",
	'ﬀ': "FF", 'ﬁ': "FI", 'ﬂ': "FL", 'ﬃ': "FFI", 'ﬄ': "FFL", 'ﬅ': "ST", 'ﬆ': "ST",
}

// isASCII reports whether s is all single-byte characters, the case where
// Java's and Go's case mappings agree and byte positions are character
// positions.
func isASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

func sparkUpper(s string) string {
	if isASCII(s) {
		return strings.ToUpper(s)
	}
	var b strings.Builder
	for _, r := range s {
		if x, ok := upperSpecial[r]; ok {
			b.WriteString(x)
		} else {
			b.WriteRune(unicode.ToUpper(r))
		}
	}
	return b.String()
}

func isCased(r rune) bool { return unicode.IsUpper(r) || unicode.IsLower(r) || unicode.IsTitle(r) }

// sparkLower is Java's toLowerCase(Locale.ROOT): the dotted capital I becomes
// two characters, and a capital sigma at the end of a word is the final form.
func sparkLower(s string) string {
	if isASCII(s) {
		return strings.ToLower(s)
	}
	rs := []rune(s)
	var b strings.Builder
	for i, r := range rs {
		switch r {
		case 'İ':
			b.WriteString("i̇")
		case 'Σ':
			before := i > 0 && isCased(rs[i-1])
			after := i+1 < len(rs) && isCased(rs[i+1])
			if before && !after {
				b.WriteRune('ς')
			} else {
				b.WriteRune('σ')
			}
		default:
			b.WriteRune(unicode.ToLower(r))
		}
	}
	return b.String()
}

// sparkInitcap lower-cases the string and capitalises the first character of
// each word, where a word is whatever follows a space character. Tabs, hyphens
// and underscores do not start one, and runs of spaces are kept.
func sparkInitcap(s string) string {
	if isASCII(s) {
		b := []byte(strings.ToLower(s))
		atStart := true
		for i, c := range b {
			if atStart && c >= 'a' && c <= 'z' {
				b[i] = c - 32
			}
			atStart = c == ' '
		}
		return string(b)
	}
	rs := []rune(sparkLower(s))
	atStart := true
	for i, r := range rs {
		if atStart {
			rs[i] = unicode.ToTitle(r)
		}
		atStart = r == ' '
	}
	return string(rs)
}

// trimChars removes any of the characters in set from the chosen ends.
func trimChars(s, set string, left, right bool) string {
	if set == " " {
		if left {
			for len(s) > 0 && s[0] == ' ' {
				s = s[1:]
			}
		}
		if right {
			for len(s) > 0 && s[len(s)-1] == ' ' {
				s = s[:len(s)-1]
			}
		}
		return s
	}
	in := func(r rune) bool { return strings.ContainsRune(set, r) }
	if left {
		s = strings.TrimLeftFunc(s, in)
	}
	if right {
		s = strings.TrimRightFunc(s, in)
	}
	return s
}

// sparkSoundex is UTF8String.soundex, byte for byte. Ported from Apache Spark
// (common/unsafe/src/main/java/org/apache/spark/unsafe/types/UTF8String.java),
// Apache License, Version 2.0; see NOTICE.
func sparkSoundex(s string) string {
	if s == "" {
		return ""
	}
	const mapping = "01230127022455012623017202"
	b := s[0]
	if b >= 'a' && b <= 'z' {
		b -= 32
	} else if b < 'A' || b > 'Z' {
		// The first character has to be a letter; otherwise Spark answers the
		// input unchanged.
		return s
	}
	sx := []byte{b, '0', '0', '0'}
	n := 1
	last := mapping[b-'A']
	for i := 1; i < len(s); i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' {
			c -= 32
		} else if c < 'A' || c > 'Z' {
			last = '0'
			continue
		}
		code := mapping[c-'A']
		if code != '7' { // h and w are transparent
			if code != '0' && code != last {
				sx[n] = code
				n++
				if n > 3 {
					break
				}
			}
			last = code
		}
	}
	return string(sx)
}

// sparkLevenshtein is the edit distance, with Spark's optional threshold: a
// distance above it answers -1.
func sparkLevenshtein(a, b string, threshold int) int {
	d := levenshtein(a, b)
	if threshold >= 0 && d > threshold {
		return -1
	}
	return d
}

// sparkLocate is StringLocate: 1-based, a position below one finds nothing,
// and an empty needle is found at the start whatever the position.
func sparkLocate(needle, hay string, pos int64) int64 {
	if pos < 1 {
		return 0
	}
	if needle == "" {
		return 1
	}
	r := []rune(hay)
	if pos-1 > int64(len(r)) {
		return 0
	}
	tail := string(r[pos-1:])
	i := strings.Index(tail, needle)
	if i < 0 {
		return 0
	}
	return pos + int64(utf8.RuneCountInString(tail[:i]))
}

// sparkLike implements LIKE: % any run, _ any one character, and an escape
// character (backslash unless given) that makes the next character literal.
// An escape in front of anything but %, _ or itself is an error, as in Spark.
func sparkLike(s, pattern string, esc rune, insensitive bool) (bool, error) {
	var b strings.Builder
	b.WriteString("(?s)^")
	if insensitive {
		s, pattern = sparkLower(s), sparkLower(pattern)
		esc = []rune(sparkLower(string(esc)))[0]
	}
	rs := []rune(pattern)
	for i := 0; i < len(rs); i++ {
		c := rs[i]
		switch {
		case c == esc:
			i++
			if i >= len(rs) || (rs[i] != '%' && rs[i] != '_' && rs[i] != esc) {
				return false, fmt.Errorf(
					"INVALID_FORMAT.ESC_IN_THE_MIDDLE: the escape character is not allowed to precede the next character in %q", pattern)
			}
			b.WriteString(regexp.QuoteMeta(string(rs[i])))
		case c == '%':
			b.WriteString(".*")
		case c == '_':
			b.WriteString(".")
		default:
			b.WriteString(regexp.QuoteMeta(string(c)))
		}
	}
	b.WriteString("$")
	re, err := regexp.Compile(b.String())
	if err != nil {
		return false, err
	}
	return re.MatchString(s), nil
}

// charsetEncode and charsetDecode cover the charsets Spark documents.
func charsetEncode(s, charset string) (string, error) {
	switch strings.ToUpper(strings.TrimSpace(charset)) {
	case "UTF-8", "UTF8":
		return s, nil
	case "US-ASCII", "ASCII":
		for _, r := range s {
			if r > 127 {
				return "", fmt.Errorf("MALFORMED_CHARACTER_CODING: cannot encode %q as US-ASCII", string(r))
			}
		}
		return s, nil
	case "ISO-8859-1", "LATIN1":
		out := make([]byte, 0, len(s))
		for _, r := range s {
			if r > 255 {
				return "", fmt.Errorf("MALFORMED_CHARACTER_CODING: cannot encode %q as ISO-8859-1", string(r))
			}
			out = append(out, byte(r)) // #nosec G115 -- r <= 255 is checked two lines above
		}
		return string(out), nil
	case "UTF-16BE", "UTF-16LE", "UTF-16":
		var out []byte
		name := strings.ToUpper(strings.TrimSpace(charset))
		little := name == "UTF-16LE"
		if name == "UTF-16" {
			out = append(out, 0xFE, 0xFF)
		}
		for _, u := range utf16Encode(s) {
			if little {
				out = append(out, byte(u), byte(u>>8)) // #nosec G115 -- byte packing of a UTF-16 code unit, low byte first: truncation to the low 8 bits is intended
			} else {
				out = append(out, byte(u>>8), byte(u)) // #nosec G115 -- byte packing of a UTF-16 code unit, high byte first: truncation to the low 8 bits is intended
			}
		}
		return string(out), nil
	}
	return "", fmt.Errorf("INVALID_CHARSET: %q is not a charset this engine can encode to", charset)
}

func utf16Encode(s string) []uint16 {
	var out []uint16
	for _, r := range s {
		if r >= 0x10000 {
			r -= 0x10000
			out = append(out, uint16(0xD800+(r>>10)), uint16(0xDC00+(r&0x3FF))) // #nosec G115 -- UTF-16 surrogate pair: r - 0x10000 < 0x100000, so both units are below 0xE000
		} else {
			out = append(out, uint16(r)) // #nosec G115 -- r < 0x10000 in this branch, so it fits one UTF-16 code unit
		}
	}
	return out
}

func charsetDecode(bs, charset string) (string, error) {
	switch name := strings.ToUpper(strings.TrimSpace(charset)); name {
	case "UTF-8", "UTF8":
		if !utf8.ValidString(bs) {
			return "", fmt.Errorf("MALFORMED_CHARACTER_CODING: invalid UTF-8 bytes")
		}
		return bs, nil
	case "US-ASCII", "ASCII":
		for i := 0; i < len(bs); i++ {
			if bs[i] > 127 {
				return "", fmt.Errorf("MALFORMED_CHARACTER_CODING: byte %#x is not US-ASCII", bs[i])
			}
		}
		return bs, nil
	case "ISO-8859-1", "LATIN1":
		rs := make([]rune, len(bs))
		for i := 0; i < len(bs); i++ {
			rs[i] = rune(bs[i])
		}
		return string(rs), nil
	case "UTF-16BE", "UTF-16LE", "UTF-16":
		data := []byte(bs)
		little := name == "UTF-16LE"
		if name == "UTF-16" && len(data) >= 2 {
			switch {
			case data[0] == 0xFE && data[1] == 0xFF:
				data = data[2:]
			case data[0] == 0xFF && data[1] == 0xFE:
				data, little = data[2:], true
			}
		}
		if len(data)%2 != 0 {
			return "", fmt.Errorf("MALFORMED_CHARACTER_CODING: odd number of UTF-16 bytes")
		}
		units := make([]uint16, 0, len(data)/2)
		for i := 0; i < len(data); i += 2 {
			if little {
				units = append(units, uint16(data[i])|uint16(data[i+1])<<8)
			} else {
				units = append(units, uint16(data[i])<<8|uint16(data[i+1]))
			}
		}
		var b strings.Builder
		for i := 0; i < len(units); i++ {
			u := rune(units[i])
			if u >= 0xD800 && u < 0xDC00 && i+1 < len(units) {
				u = 0x10000 + (u-0xD800)<<10 + rune(units[i+1]) - 0xDC00
				i++
			}
			b.WriteRune(u)
		}
		return b.String(), nil
	}
	return "", fmt.Errorf("INVALID_CHARSET: %q is not a charset this engine can decode from", charset)
}

// hexOf is hex(): an integer's two's-complement digits, or a string's bytes.
func hexOf(o frame.Value) string {
	if o.Kind == frame.KindInt {
		return strings.ToUpper(strconv.FormatUint(uint64(o.I), 16)) // #nosec G115 -- hex renders a long's two's-complement pattern, as Java's Long.toHexString
	}
	return strings.ToUpper(hex.EncodeToString([]byte(o.String())))
}

// formatNumberPattern renders x by a DecimalFormat-style pattern made of #, 0,
// comma and point, rounding half to even as Spark's format_number does.
func formatNumberPattern(o frame.Value, pattern string) (string, error) {
	intPart, fracPart, _ := strings.Cut(pattern, ".")
	for _, c := range pattern {
		if c != '#' && c != '0' && c != ',' && c != '.' {
			return "", fmt.Errorf("INVALID_FORMAT: format_number pattern %q uses a symbol this engine does not format", pattern)
		}
	}
	minFrac := strings.Count(fracPart, "0")
	maxFrac := len(fracPart)
	group := 0
	if i := strings.LastIndexByte(intPart, ','); i >= 0 {
		group = len(intPart) - i - 1
	}
	minInt := strings.Count(intPart, "0")
	text, err := roundedPlain(o, maxFrac)
	if err != nil {
		return "", err
	}
	neg := strings.HasPrefix(text, "-")
	text = strings.TrimPrefix(text, "-")
	ip, fp, _ := strings.Cut(text, ".")
	for len(fp) > minFrac && strings.HasSuffix(fp, "0") {
		fp = fp[:len(fp)-1]
	}
	for len(ip) < minInt {
		ip = "0" + ip
	}
	if ip == "0" && minInt == 0 && fp != "" {
		ip = ""
	}
	if group > 0 {
		var b strings.Builder
		for i, c := range ip {
			if i > 0 && (len(ip)-i)%group == 0 {
				b.WriteByte(',')
			}
			b.WriteRune(c)
		}
		ip = b.String()
	}
	out := ip
	if fp != "" {
		out += "." + fp
	}
	if neg && strings.Trim(out, "0.,") != "" {
		out = "-" + out
	}
	return out, nil
}

// roundedPlain renders a number at d decimal places, half to even, exactly for
// integers and decimals and from the double's shortest form otherwise.
func roundedPlain(o frame.Value, d int) (string, error) {
	if d > math.MaxInt32 {
		return "", fmt.Errorf("DATATYPE_MISMATCH: format_number cannot render %d decimal places; the most is %d", d, math.MaxInt32)
	}
	switch o.Kind {
	case frame.KindInt:
		s := strconv.FormatInt(o.I, 10)
		if d > 0 {
			s += "." + strings.Repeat("0", d)
		}
		return s, nil
	case frame.KindDecimal:
		u, err := decimal.RoundWide(o.Unscaled(), o.Scale, int32(d), decimal.HalfEven) // #nosec G115 -- 0 <= d <= MaxInt32: both callers pass d >= 0 and the top is checked at the head of roundedPlain
		if err != nil {
			return "", err
		}
		return decimal.FormatWide(u, int32(d)), nil // #nosec G115 -- 0 <= d <= MaxInt32, as for RoundWide two lines above
	}
	x, ok := o.AsApproximate()
	if !ok {
		return "", fmt.Errorf("ARGUMENT_TYPE: not a number")
	}
	return strconv.FormatFloat(x, 'f', d, 64), nil
}

func init() {
	// ---- case ---------------------------------------------------------------
	for _, n := range []string{"upper", "ucase"} {
		register(n, "string", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
			return frame.Str(sparkUpper(o.String())), nil
		})
	}
	for _, n := range []string{"lower", "lcase"} {
		register(n, "string", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
			return frame.Str(sparkLower(o.String())), nil
		})
	}
	register("initcap", "string", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		return frame.Str(sparkInitcap(o.String())), nil
	})

	// ---- trimming -----------------------------------------------------------
	// With one argument these trim the space character and nothing else — not
	// tabs, not newlines, not a no-break space. With two, the declared argument
	// is the set of characters to remove; Spark spells that ltrim(set, str), so
	// the owning column is the string and the set is the declared argument.
	trimFn := func(name string, left, right bool) {
		register(name, "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
			set := " "
			if len(args) > 0 {
				set = args[0].asString()
			}
			return frame.Str(trimChars(o.String(), set, left, right)), nil
		})
	}
	trimFn("trim", true, true)
	trimFn("btrim", true, true)
	trimFn("ltrim", true, false)
	trimFn("rtrim", false, true)

	// ---- slicing ------------------------------------------------------------
	register("substring", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: substring needs a start")
		}
		pos, ok := argInt(args[0])
		if !ok {
			return frame.Value{}, fmt.Errorf("ARGUMENT_TYPE: substring needs an integer start")
		}
		length := int64(math.MaxInt32)
		if len(args) > 1 {
			if length, ok = argInt(args[1]); !ok {
				return frame.Value{}, fmt.Errorf("ARGUMENT_TYPE: substring needs an integer length")
			}
		}
		return frame.Str(sparkSubstring(o.String(), pos, length)), nil
	})
	register("substr", "string", frame.KindString, false, registry["substring"].fn)

	// overlay(input, replace, pos[, len]): the declared arguments are the
	// replacement, the position and an optional length.
	register("overlay", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 2 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: overlay needs a replacement and a position")
		}
		pos, ok := argInt(args[1])
		if !ok {
			return frame.Value{}, fmt.Errorf("ARGUMENT_TYPE: overlay needs an integer position")
		}
		repl := args[0].asString()
		length := int64(utf8.RuneCountInString(repl))
		if len(args) > 2 {
			if l, ok := argInt(args[2]); ok && l >= 0 {
				length = l
			}
		}
		in := o.String()
		head := sparkSubstring(in, 1, pos-1)
		tail := sparkSubstring(in, pos+length, math.MaxInt32)
		return frame.Str(head + repl + tail), nil
	})

	// ---- search -------------------------------------------------------------
	register("instr", "string", frame.KindInt, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: instr needs a substring")
		}
		return frame.Int(sparkLocate(args[0].asString(), o.String(), 1)), nil
	})
	// locate and position take the owning column as the string searched, the
	// first declared argument as the needle and an optional second as the
	// 1-based start; Spark spells them locate(needle, str[, pos]).
	locate := func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: locate needs a substring")
		}
		pos := int64(1)
		if len(args) > 1 {
			p, ok := argInt(args[1])
			if !ok {
				return frame.Value{}, fmt.Errorf("ARGUMENT_TYPE: locate needs an integer position")
			}
			pos = p
		}
		return frame.Int(sparkLocate(args[0].asString(), o.String(), pos)), nil
	}
	register("locate", "string", frame.KindInt, false, locate)
	register("position", "string", frame.KindInt, false, locate)

	// ---- replace and regular expressions -----------------------------------
	register("replace", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: replace needs a search string")
		}
		repl := ""
		if len(args) > 1 {
			repl = args[1].asString()
		}
		search := args[0].asString()
		if search == "" {
			return o, nil
		}
		return frame.Str(strings.ReplaceAll(o.String(), search, repl)), nil
	})

	// regexp_replace(str, pattern, replacement[, position]). Java dialect for
	// the replacement ($1, \$); see spark_regex.go for the pattern caveats.
	register("regexp_replace", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 2 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: regexp_replace needs a pattern and a replacement")
		}
		pattern := args[0].asString()
		re, err := compilePattern(pattern)
		if err != nil {
			return frame.Value{}, err
		}
		src := o.String()
		prefix := ""
		if len(args) > 2 {
			if pos, ok := argInt(args[2]); ok && pos > 1 {
				r := []rune(src)
				if pos-1 > int64(len(r)) {
					return frame.Str(src), nil
				}
				prefix, src = string(r[:pos-1]), string(r[pos-1:])
			}
		}
		out, err := javaReplaceAll(re, pattern, src, args[1].asString())
		if err != nil {
			return frame.Value{}, err
		}
		return frame.Str(prefix + out), nil
	})

	extract := func(name string, nullOnMiss bool) {
		register(name, "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
			if len(args) < 1 {
				return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: %s needs a pattern", name)
			}
			re, err := compilePattern(args[0].asString())
			if err != nil {
				return frame.Value{}, err
			}
			idx := 1 // Spark defaults to the first group, not the whole match
			if len(args) > 1 {
				idx = int(mustInt(args[1]))
			}
			if err := checkGroupIndex(name, re, idx); err != nil {
				return frame.Value{}, err
			}
			m := re.FindStringSubmatchIndex(o.String())
			if m == nil {
				if nullOnMiss {
					return frame.NullOf(frame.KindString), nil
				}
				return frame.Str(""), nil
			}
			if m[2*idx] < 0 {
				return frame.Str(""), nil
			}
			return frame.Str(o.String()[m[2*idx]:m[2*idx+1]]), nil
		})
	}
	extract("regexp_extract", false)
	extract("regexp_substr", true)

	register("regexp_extract_all", "string", frame.KindList, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: regexp_extract_all needs a pattern")
		}
		pattern := args[0].asString()
		re, err := compilePattern(pattern)
		if err != nil {
			return frame.Value{}, err
		}
		idx := 1
		if len(args) > 1 {
			idx = int(mustInt(args[1]))
		}
		if err := checkGroupIndex("regexp_extract_all", re, idx); err != nil {
			return frame.Value{}, err
		}
		out := []frame.Value{}
		for _, m := range javaMatches(re, pattern, o.String()) {
			if m[2*idx] < 0 {
				out = append(out, frame.Str(""))
				continue
			}
			out = append(out, frame.Str(o.String()[m[2*idx]:m[2*idx+1]]))
		}
		elem := frame.Field{Kind: frame.KindString}
		return listValueTyped(out, &elem), nil
	})

	register("regexp_count", "string", frame.KindInt, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: regexp_count needs a pattern")
		}
		pattern := args[0].asString()
		re, err := compilePattern(pattern)
		if err != nil {
			return frame.Value{}, err
		}
		return frame.Int(int64(javaMatchCount(re, pattern, o.String()))), nil
	})
	register("regexp_instr", "string", frame.KindInt, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: regexp_instr needs a pattern")
		}
		re, err := compilePattern(args[0].asString())
		if err != nil {
			return frame.Value{}, err
		}
		idx := 0
		if len(args) > 1 {
			idx = int(mustInt(args[1]))
		}
		if err := checkGroupIndex("regexp_instr", re, idx); err != nil {
			return frame.Value{}, err
		}
		m := re.FindStringSubmatchIndex(o.String())
		if m == nil || m[2*idx] < 0 {
			return frame.Int(0), nil
		}
		return frame.Int(int64(utf8.RuneCountInString(o.String()[:m[2*idx]])) + 1), nil
	})

	// split(str, regex[, limit]) answers a list. The pattern is a regular
	// expression, not a delimiter: split('a1b2', '[0-9]') is [a, b, ''].
	register("split", "string", frame.KindList, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, errNeeds("split", "a pattern")
		}
		pattern := args[0].asString()
		re, err := compilePattern(pattern)
		if err != nil {
			return frame.Value{}, err
		}
		limit := -1
		if len(args) > 1 {
			limit = int(mustInt(args[1]))
		}
		parts := javaSplit(re, pattern, o.String(), limit)
		vals := make([]frame.Value, len(parts))
		for i, p := range parts {
			vals[i] = frame.Str(p)
		}
		return listValue(vals), nil
	})

	// ---- UTF-8 validation ---------------------------------------------------
	// Strings here are bytes with a type name, so a value read from a binary
	// column or produced by encode(x, 'ISO-8859-1') can be invalid UTF-8, and
	// these four are how a pipeline finds out.
	register("is_valid_utf8", "string", frame.KindBool, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		return frame.Bool(utf8.ValidString(o.String())), nil
	})
	register("validate_utf8", "string", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		if !utf8.ValidString(o.String()) {
			return frame.Value{}, fmt.Errorf("INVALID_UTF8_STRING: the input is not valid UTF-8")
		}
		return o, nil
	})
	register("try_validate_utf8", "string", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		if !utf8.ValidString(o.String()) {
			return frame.NullOf(frame.KindString), nil
		}
		return o, nil
	})
	register("make_valid_utf8", "string", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		return frame.Str(strings.ToValidUTF8(o.String(), "\ufffd")), nil
	})

	// ---- LIKE ---------------------------------------------------------------
	like := func(name string, insensitive bool) {
		register(name, "string", frame.KindBool, true, func(o frame.Value, args []resolved) (frame.Value, error) {
			if len(args) < 1 {
				return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: %s needs a pattern", name)
			}
			esc := '\\'
			if len(args) > 1 {
				// The escape has to be a one-character literal; a null is an
				// error, not a null answer.
				e := []rune(args[1].asString())
				if args[1].isNull() || len(e) != 1 {
					return frame.Value{}, fmt.Errorf("INVALID_ESCAPE_CHAR: the escape of %s must be a string literal of length one", name)
				}
				esc = e[0]
			}
			if o.Null || args[0].isNull() {
				return frame.NullOf(frame.KindBool), nil
			}
			ok, err := sparkLike(o.String(), args[0].asString(), esc, insensitive)
			if err != nil {
				return frame.Value{}, err
			}
			return frame.Bool(ok), nil
		})
	}
	like("like", false)
	like("ilike", true)

	// ---- padding and characters --------------------------------------------
	register("lpad", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		return pad(o, args, true)
	})
	register("rpad", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		return pad(o, args, false)
	})
	chrFn := func(o frame.Value, _ []resolved) (frame.Value, error) {
		n, ok := argInt(resolved{val: o})
		if !ok {
			return frame.NullOf(frame.KindString), nil
		}
		// chr(n) is the character with code n mod 256, and nothing for a
		// negative n.
		if n < 0 {
			return frame.Str(""), nil
		}
		return frame.Str(string(rune(n % 256))), nil
	}
	register("chr", "string", frame.KindString, false, chrFn)
	register("char", "string", frame.KindString, false, chrFn)

	register("ascii", "string", frame.KindInt, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		// The code point of the first character; the empty string is 0.
		for _, r := range o.String() {
			return frame.Int(int64(r)), nil
		}
		return frame.Int(0), nil
	})

	register("soundex", "string", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		return frame.Str(sparkSoundex(o.String())), nil
	})
	register("levenshtein", "string", frame.KindInt, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) == 0 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: levenshtein needs a second string")
		}
		threshold := -1
		if len(args) > 1 {
			threshold = int(mustInt(args[1]))
		}
		return frame.Int(int64(sparkLevenshtein(o.String(), args[0].asString(), threshold))), nil
	})

	// ---- encodings ----------------------------------------------------------
	register("base64", "string", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		return frame.Str(base64.StdEncoding.EncodeToString([]byte(o.String()))), nil
	})
	register("unbase64", "string", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		// Lenient, like the commons-codec decoder Spark uses: characters outside
		// the alphabet are skipped rather than refused.
		var clean strings.Builder
		for _, c := range o.String() {
			if c < 128 && (c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '+' || c == '/') {
				clean.WriteRune(c)
			}
		}
		text := clean.String()
		if len(text)%4 == 1 {
			text = text[:len(text)-1]
		}
		b, err := base64.RawStdEncoding.DecodeString(text)
		if err != nil {
			return frame.NullOf(frame.KindString), nil
		}
		return frame.Str(string(b)), nil
	})
	register("hex", "string", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		return frame.Str(hexOf(o)), nil
	})
	register("unhex", "string", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		s := o.String()
		if len(s)%2 == 1 {
			s = "0" + s
		}
		b, err := hex.DecodeString(s)
		if err != nil {
			return frame.NullOf(frame.KindString), nil
		}
		return frame.Str(string(b)), nil
	})
	register("encode", "conversion", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: encode needs a charset")
		}
		out, err := charsetEncode(o.String(), args[0].asString())
		if err != nil {
			return frame.Value{}, err
		}
		return frame.Str(out), nil
	})

	// decode has two forms in Spark. decode(bin, charset) turns bytes into a
	// string. decode(expr, search, result[, search, result]...[, default]) is
	// the Oracle-style lookup, where a null expression matches a null search.
	// One declared argument means the first, two or more the second.
	register("decode", "conversion", frame.KindString, true, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) == 1 {
			if o.Null || args[0].isNull() {
				return frame.NullOf(frame.KindString), nil
			}
			out, err := charsetDecode(o.String(), args[0].asString())
			if err != nil {
				return frame.Value{}, err
			}
			return frame.Str(out), nil
		}
		if len(args) < 2 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: decode needs a charset, or a search and a result")
		}
		i := 0
		for ; i+1 < len(args); i += 2 {
			if decodeMatches(o, args[i]) {
				return args[i+1].asValue(), nil
			}
		}
		if i < len(args) { // a trailing default
			return args[i].asValue(), nil
		}
		return frame.NullOf(frame.KindString), nil
	})

	// ---- numbers as text ----------------------------------------------------
	register("format_number", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: format_number needs a scale or a pattern")
		}
		if text, isPattern := args[0].raw.(string); args[0].lit && isPattern {
			out, err := formatNumberPattern(o, text)
			if err != nil {
				return frame.Value{}, err
			}
			return frame.Str(out), nil
		}
		d, _ := argInt(args[0])
		if err := checkIntArg("format_number", "number of decimal places", d); err != nil {
			return frame.Value{}, err
		}
		if d < 0 {
			return frame.NullOf(frame.KindString), nil
		}
		text, err := roundedPlain(o, int(d))
		if err != nil {
			return frame.NullOf(frame.KindString), nil
		}
		neg := strings.HasPrefix(text, "-")
		text = withThousands(strings.TrimPrefix(text, "-"))
		if neg && strings.Trim(text, "0.,") != "" {
			text = "-" + text
		}
		return frame.Str(text), nil
	})
}

// decodeMatches is the null-safe equality decode() uses between its first
// argument and one search value.
func decodeMatches(o frame.Value, search resolved) bool {
	switch {
	case o.Null || search.isNull():
		return o.Null && search.isNull()
	}
	sv := search.asValue()
	if of, ok := o.AsApproximate(); ok && o.Kind != frame.KindString {
		if sf, ok := sv.AsApproximate(); ok && sv.Kind != frame.KindString {
			return of == sf
		}
	}
	return o.String() == sv.String()
}

// mustInt reads an integer argument that has already been validated by the
// caller's contract; anything unreadable is zero.
func mustInt(a resolved) int64 {
	n, _ := argInt(a)
	return n
}

// convert is NumberConverter.convert: digits of fromBase read until the first
// character that is not one, the value held as an unsigned 64-bit integer, a
// leading minus sign wrapping around when the target base is positive and
// printed when it is negative.
func convertBase(s string, fromBase, toBase int) (string, bool) {
	absTo := toBase
	if absTo < 0 {
		absTo = -absTo
	}
	if fromBase < 2 || fromBase > 36 || absTo < 2 || absTo > 36 {
		return "", false
	}
	s = strings.TrimSpace(s)
	if s == "" {
		return "", false
	}
	negative := s[0] == '-'
	if negative {
		s = s[1:]
	}
	var v uint64
	for i := 0; i < len(s); i++ {
		d := digitValue(s[i])
		if d < 0 || d >= fromBase {
			break
		}
		hi, lo := bits.Mul64(v, uint64(fromBase))
		sum, carry := bits.Add64(lo, uint64(d), 0)
		if hi != 0 || carry != 0 {
			v = math.MaxUint64 // overflow saturates, as Spark's does
			break
		}
		v = sum
	}
	if negative && toBase > 0 {
		v = -v
	}
	neg := false
	if toBase < 0 && int64(v) < 0 {
		v = -v
		neg = true
	}
	out := strings.ToUpper(strconv.FormatUint(v, absTo))
	if neg || (negative && toBase < 0 && v != 0) {
		out = "-" + out
	}
	return out, true
}

func digitValue(c byte) int {
	switch {
	case c >= '0' && c <= '9':
		return int(c - '0')
	case c >= 'a' && c <= 'z':
		return int(c-'a') + 10
	case c >= 'A' && c <= 'Z':
		return int(c-'A') + 10
	}
	return -1
}

func init() {
	register("bin", "string", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		n, ok := argInt(resolved{val: o})
		if !ok {
			return frame.NullOf(frame.KindString), nil
		}
		return frame.Str(strconv.FormatUint(uint64(n), 2)), nil // #nosec G115 -- bin renders a long's two's-complement pattern, as Java's Long.toBinaryString
	})
	register("conv", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 2 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: conv needs a from-base and a to-base")
		}
		from, _ := argInt(args[0])
		to, _ := argInt(args[1])
		out, ok := convertBase(o.String(), int(from), int(to))
		if !ok {
			return frame.NullOf(frame.KindString), nil
		}
		return frame.Str(out), nil
	})

	// elt(n, a, b, ...) answers the nth declared argument. An index outside the
	// list is an error under ANSI, and a null element is null.
	register("elt", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		n, ok := argInt(resolved{val: o})
		if !ok {
			return frame.NullOf(frame.KindString), nil
		}
		if n < 1 || int(n) > len(args) {
			return frame.Value{}, fmt.Errorf(
				"INVALID_ARRAY_INDEX: the index %d is out of bounds; the list has %d elements", n, len(args))
		}
		if args[n-1].isNull() {
			return frame.NullOf(frame.KindString), nil
		}
		return frame.Str(args[n-1].asString()), nil
	})

	register("substring_index", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 2 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: substring_index needs a delimiter and a count")
		}
		delim := args[0].asString()
		n, _ := argInt(args[1])
		if delim == "" || n == 0 {
			return frame.Str(""), nil
		}
		parts := strings.Split(o.String(), delim)
		switch {
		case n > 0:
			if int(n) > len(parts) {
				n = int64(len(parts))
			}
			return frame.Str(strings.Join(parts[:n], delim)), nil
		default:
			if int(-n) > len(parts) {
				n = -int64(len(parts))
			}
			return frame.Str(strings.Join(parts[len(parts)+int(n):], delim)), nil
		}
	})
	register("split_part", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 2 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: split_part needs a delimiter and a part number")
		}
		n, _ := argInt(args[1])
		if n == 0 {
			return frame.Value{}, fmt.Errorf("INVALID_INDEX_OF_ZERO: the index 0 is invalid; it must be positive or negative")
		}
		delim := args[0].asString()
		parts := []string{o.String()}
		if delim != "" {
			parts = strings.Split(o.String(), delim)
		}
		if n < 0 {
			n = int64(len(parts)) + n + 1
		}
		if n < 1 || int(n) > len(parts) {
			return frame.Str(""), nil
		}
		return frame.Str(parts[n-1]), nil
	})

	// mask hides a value's shape: upper-case letters become X, lower-case x,
	// digits n, and anything else stays as it is unless a fourth argument names
	// a replacement. Letters are Unicode letters, as Java's Character tests
	// have them, so an accented one is masked too.
	register("mask", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		get := func(i int, def rune) (rune, bool) {
			if len(args) > i && !args[i].isNull() {
				r := []rune(args[i].asString())
				if len(r) > 0 {
					return r[0], true
				}
			}
			return def, false
		}
		upper, _ := get(0, 'X')
		lower, _ := get(1, 'x')
		digit, _ := get(2, 'n')
		other, hasOther := get(3, 0)
		var b strings.Builder
		for _, r := range o.String() {
			switch {
			case unicode.IsUpper(r):
				b.WriteRune(upper)
			case unicode.IsLower(r):
				b.WriteRune(lower)
			case unicode.IsDigit(r):
				b.WriteRune(digit)
			case hasOther:
				b.WriteRune(other)
			default:
				b.WriteRune(r)
			}
		}
		return frame.Str(b.String()), nil
	})
}

func init() {
	// format_string's owning column is the format; the declared arguments are
	// what it renders. Literals keep their native kind so %d/%f behave.
	register("format_string", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		native := make([]any, len(args))
		for i, a := range args {
			v := a.asValue()
			switch v.Kind {
			case frame.KindInt:
				native[i] = v.I
			case frame.KindFloat:
				native[i] = v.F
			case frame.KindBool:
				native[i] = v.B
			case frame.KindDate, frame.KindTimestamp:
				native[i] = v.T.UTC().Format(time.RFC3339Nano)
			default:
				native[i] = v.String()
			}
		}
		return frame.Str(fmt.Sprintf(o.String(), native...)), nil
	})
}
