package predicate

// RLIKE / REGEXP run the pattern as Spark does: java.util.regex.Pattern, with
// `find()` (the pattern may match anywhere in the subject).
//
// The engine is github.com/dlclark/regexp2, a pure-Go backtracking engine with
// the .NET dialect, which has what RE2 lacks and Java has (lookahead and
// lookbehind, atomic groups, backreferences). The two dialects overlap but are
// not the same, so a pattern is never handed over as written: translateJava
// reads Java syntax, and writes the .NET spelling that means what Java means.
// It is a whitelist. A construct it does not know is a typed refusal, never a
// pass-through, so the engine never runs a pattern whose Java meaning it did
// not establish. Refusals have two codes: INVALID_PARAMETER_VALUE where Java
// itself rejects the pattern (Spark would raise too), UNSUPPORTED_FILTER where
// Java accepts it and this translator has no faithful spelling.
//
// What the translator pins down, each case held to the Spark oracle by the SQL
// inventory (sql_inventory_test.go, "RLIKE / REGEXP" block) and to Java's own
// rules by javaregex_test.go:
//
//   - `.` is [^\n\r\u0085  ] (.NET's excludes only \n), or anything
//     under (?s);
//   - `$` and `\Z` match at the end of the input or before a final line
//     terminator (\n, \r\n, \r, \u0085,  ,  ), not between \r and \n
//     (.NET: only before a final \n); `\z` and `\A` are as in .NET;
//   - \d \D \w \W \s \S are ASCII ([0-9], [a-zA-Z_0-9], [ \t\n\x0B\f\r]), where
//     .NET's are Unicode; inside a class only the positive three are accepted;
//   - (?i) folds ASCII letters only (Java's default without (?u)); it is written
//     out as [aA] sets, because .NET's ignore-case also folds é/É and the
//     Kelvin sign;
//   - [[:alpha:]] is, as in Java, a class that contains the characters : a l p h;
//     nested classes are flattened into one union, and `&&` and a nested
//     negation are refused;
//   - \p{Alpha}, \p{Punct} and the other POSIX names are the ASCII sets Java
//     defines; \p{L}, \p{Lu}, \pL and the other general categories are .NET's;
//   - a possessive quantifier (a*+, a++, a?+, a{1,2}+) is an atomic group;
//   - \Q...\E, \xhh, \x{h..h}, \uhhhh, \t \n \r \f \a \e are literals;
//   - \1..\9 follow Java's rule for how many digits make the group number.
//
// Refused (typed, with the reason in the message): the inline flags d m u U x
// ((?m) alone would need Java's ^ and $ line rules), \h \H \v \V \R \X \G \cX,
// octal escapes, \p{IsXxx}/\p{InXxx}/\p{javaXxx}/script and block names, an
// backreference inside a lookbehind or under (?i), a numeric backreference once a named group
// has opened (Java and .NET number named groups differently), a quantifier on
// an anchor or lookaround, and the other corners listed in the envelope's
// filter-expression boundary.
//
// Remaining divergences from Spark on what is accepted:
//
//   - \b and \B use .NET's definition of a word (Unicode letters, digits, marks,
//     connector punctuation). JDK 17, the Spark reference, counts letters and
//     digits and underscore; JDK 19 and later make \b agree with the ASCII \w.
//     They differ only on non-ASCII text;
//   - \p{..} categories follow Go's Unicode tables, newer than the JDK's, so a
//     recently assigned character can differ;
//   - a pattern that backtracks without bound stops after rlikeTimeout with a
//     typed REGEX_TIMEOUT error where Spark would run (or overflow its stack);
//   - the subject is UTF-8: an invalid byte reads as U+FFFD, and a lone
//     surrogate cannot occur.

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/dlclark/regexp2"
)

// rlikeTimeout bounds one match: a backtracking engine can take exponential
// time on a hostile pattern, and a filter must not hang the run.
var rlikeTimeout = 3 * time.Second

// rxError is a refusal with a stable code.
type rxError struct{ code, msg string }

func (e *rxError) Error() string { return e.code + ": " + e.msg }

type javaRegex struct {
	re       *regexp2.Regexp
	pattern  string
	fast     rlikeFast      // a literal route, when the pattern is one
	lit      string         // its literal
	required string         // a literal every match contains ("" when unknown)
	goRe     *regexp.Regexp // the same pattern in Go's linear engine, when it reads identically
}

// rlikeRegexp compiles a Java regular expression for RLIKE.
func rlikeRegexp(pattern string) (*javaRegex, error) {
	out, err := translateJava(pattern)
	if err != nil {
		return nil, err
	}
	re, err := regexp2.Compile(out, regexp2.None)
	if err != nil {
		return nil, &rxError{"UNSUPPORTED_FILTER", fmt.Sprintf("RLIKE pattern %q has no faithful spelling in this engine's regex dialect (%v)", pattern, err)}
	}
	re.MatchTimeout = rlikeTimeout
	jr := &javaRegex{re: re, pattern: pattern}
	if f, lit, ok := literalForm(pattern); ok {
		jr.fast, jr.lit = f, lit
	} else {
		jr.required = requiredLiteral(pattern)
		jr.goRe = goEquivalent(pattern, out)
	}
	return jr, nil
}

// match reports whether the pattern matches anywhere in s.
func (r *javaRegex) match(s string) (bool, error) {
	if ok, decided := r.tryFast(s); decided {
		return ok, nil
	}
	ok, err := r.re.MatchString(s)
	if err != nil {
		return false, evalErr("REGEX_TIMEOUT", "RLIKE pattern %q did not finish within %v on a %d-character value; "+
			"it backtracks without bound, so rewrite it (Spark would keep running)", r.pattern, rlikeTimeout, len([]rune(s)))
	}
	return ok, nil
}

const dollarJava = `(?:\z|(?=\r\n\z)|(?<!\r)(?=\n\z)|(?=[\r\u0085  ]\z))`

var posixClasses = map[string]string{
	"Lower": `a-z`, "Upper": `A-Z`, "ASCII": `\x00-\x7F`, "Alpha": `a-zA-Z`, "Digit": `0-9`,
	"Alnum": `a-zA-Z0-9`, "Punct": "!-/:-@\\[-`{-~", "Graph": `!-~`, "Print": ` -~`,
	"Blank": ` \t`, "Cntrl": `\x00-\x1F\x7F`, "XDigit": `0-9a-fA-F`, "Space": `\x20\t\n\x0B\f\r`,
}

var generalCategories = map[string]bool{
	"L": true, "Lu": true, "Ll": true, "Lt": true, "Lm": true, "Lo": true,
	"M": true, "Mn": true, "Mc": true, "Me": true,
	"N": true, "Nd": true, "Nl": true, "No": true,
	"P": true, "Pc": true, "Pd": true, "Ps": true, "Pe": true, "Pi": true, "Pf": true, "Po": true,
	"S": true, "Sm": true, "Sc": true, "Sk": true, "So": true,
	"Z": true, "Zs": true, "Zl": true, "Zp": true,
	"C": true, "Cc": true, "Cf": true,
}

type jxGroup struct {
	start  int
	kind   byte // 'c' capturing, 'n' non-capturing or flag-scoped, 'a' atomic, '=' lookahead, '<' lookbehind
	num    int
	name   string
	fi, fs bool // the flags to restore when the group closes
}

type jx struct {
	pat      string
	src      []rune
	pos      int
	out      []byte
	fi, fs   bool
	groups   []jxGroup
	nOpen    int
	closed   map[int]bool
	names    map[string]bool // named group -> has closed
	namedGrp bool
	lastAtom int
	noAtom   string // why nothing can be repeated now: an anchor, a lookaround, ... ("" for a plain dangling quantifier)
	inBehind int
	classOut []byte // the body of the class being read
}

func (j *jx) invalid(format string, a ...any) error {
	return &rxError{"INVALID_PARAMETER_VALUE", fmt.Sprintf("RLIKE pattern %q is not a valid Java regular expression: ", j.pat) + fmt.Sprintf(format, a...)}
}

func (j *jx) unsupported(format string, a ...any) error {
	return &rxError{"UNSUPPORTED_FILTER", fmt.Sprintf("RLIKE pattern %q uses %s; this engine runs a documented subset of Java's regular expressions (see docs/SUPPORTED.md)", j.pat, fmt.Sprintf(format, a...))}
}

func (j *jx) peek() rune {
	if j.pos < len(j.src) {
		return j.src[j.pos]
	}
	return 0
}

func (j *jx) peekAt(n int) rune {
	if j.pos+n < len(j.src) {
		return j.src[j.pos+n]
	}
	return 0
}

func (j *jx) w(s string) { j.out = append(j.out, s...) }

// none marks that nothing repeatable ends here, and why.
func (j *jx) none(why string) { j.lastAtom, j.noAtom = -1, why }

// translateJava reads a Java pattern and returns its .NET spelling.
func translateJava(pattern string) (string, error) {
	j := &jx{pat: pattern, src: []rune(pattern), closed: map[int]bool{}, names: map[string]bool{}, lastAtom: -1}
	for j.pos < len(j.src) {
		r := j.src[j.pos]
		j.pos++
		var err error
		switch r {
		case '\\':
			err = j.escape()
		case '[':
			err = j.class()
		case '(':
			err = j.openGroup()
		case ')':
			err = j.closeGroup()
		case '|':
			j.w("|")
			j.none("")
		case '*', '+', '?', '{':
			err = j.quantifier(r)
		case '.':
			j.lastAtom = len(j.out)
			if j.fs {
				j.w(`[\s\S]`)
			} else {
				j.w(`[^\n\r\u0085  ]`)
			}
		case '^':
			j.w("^")
			j.none("an anchor")
		case '$':
			j.w(dollarJava)
			j.none("an anchor")
		default:
			j.literal(r)
		}
		if err != nil {
			return "", err
		}
	}
	if len(j.groups) > 0 {
		return "", j.invalid("unclosed group")
	}
	return string(j.out), nil
}

// ---- literals -------------------------------------------------------------------

func isASCIILetter(r rune) bool { return r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' }

func otherCase(r rune) rune {
	if r >= 'a' && r <= 'z' {
		return r - 32
	}
	return r + 32
}

// escRune spells a rune as .NET reads it outside a class.
func escRune(r rune) string {
	switch {
	case strings.ContainsRune(`\*+?|{}[]()^$.#`, r):
		return `\` + string(r)
	case r < 0x20 || r == 0x7f:
		return fmt.Sprintf(`\u%04X`, r)
	}
	return string(r)
}

// escClassRune spells a rune as .NET reads it inside a class.
func escClassRune(r rune) string {
	switch {
	case strings.ContainsRune(`\]^[-`, r):
		return `\` + string(r)
	case r < 0x20 || r == 0x7f:
		return fmt.Sprintf(`\u%04X`, r)
	}
	return string(r)
}

func (j *jx) literal(r rune) {
	j.lastAtom = len(j.out)
	if j.fi && isASCIILetter(r) {
		j.w("[" + string(r) + string(otherCase(r)) + "]")
		return
	}
	j.w(escRune(r))
}

// ---- quantifiers -------------------------------------------------------------------

func (j *jx) quantifier(r rune) error {
	if j.lastAtom < 0 {
		if j.noAtom != "" {
			return j.unsupported("a quantifier on %s", j.noAtom)
		}
		if r == '{' {
			return j.unsupported("a repetition {…} with nothing to repeat")
		}
		return j.invalid("dangling meta character '%c'", r)
	}
	q := ""
	switch r {
	case '*':
		q = "*"
	case '+':
		q = "+"
	case '?':
		q = "?"
	case '{':
		i := j.pos
		digits := func() (string, bool) {
			s := i
			for i < len(j.src) && j.src[i] >= '0' && j.src[i] <= '9' {
				i++
			}
			return string(j.src[s:i]), i > s
		}
		lo, ok := digits()
		if !ok {
			return j.invalid("illegal repetition")
		}
		hi, comma := "", false
		if i < len(j.src) && j.src[i] == ',' {
			comma = true
			i++
			hi, _ = digits()
		}
		if i >= len(j.src) || j.src[i] != '}' {
			return j.invalid("illegal repetition")
		}
		i++
		n, err1 := strconv.Atoi(lo)
		m := -1
		var err2 error
		if hi != "" {
			m, err2 = strconv.Atoi(hi)
		}
		if err1 != nil || err2 != nil || n > 100000 || m > 100000 {
			return j.unsupported("a repeat count above 100000")
		}
		if m >= 0 && m < n {
			return j.invalid("illegal repetition range")
		}
		j.pos = i
		q = "{" + lo
		if comma {
			q += ","
			if hi != "" {
				q += hi
			}
		}
		q += "}"
	}
	switch j.peek() {
	case '?':
		j.pos++
		q += "?"
	case '+':
		j.pos++
		atom := string(j.out[j.lastAtom:])
		j.out = append(j.out[:j.lastAtom], "(?>"+atom+q+")"...)
		j.none("")
		return nil
	}
	j.w(q)
	j.none("")
	return nil
}

// ---- groups ------------------------------------------------------------------------

func (j *jx) push(kind byte, num int) {
	j.groups = append(j.groups, jxGroup{start: len(j.out), kind: kind, num: num, fi: j.fi, fs: j.fs})
}

func (j *jx) openGroup() error {
	if j.peek() != '?' {
		j.nOpen++
		j.push('c', j.nOpen)
		j.w("(")
		return nil
	}
	j.pos++
	c := j.peek()
	switch c {
	case ':':
		j.pos++
		j.push('n', 0)
		j.w("(?:")
	case '=', '!':
		j.pos++
		j.push('=', 0)
		j.w("(?" + string(c))
	case '>':
		j.pos++
		j.push('a', 0)
		j.w("(?>")
	case '<':
		j.pos++
		switch n := j.peek(); n {
		case '=', '!':
			j.pos++
			j.push('<', 0)
			j.inBehind++
			j.w("(?<" + string(n))
		default:
			s := j.pos
			for j.pos < len(j.src) && j.src[j.pos] != '>' {
				j.pos++
			}
			if j.pos >= len(j.src) {
				return j.invalid("named capturing group is missing the trailing '>'")
			}
			name := string(j.src[s:j.pos])
			j.pos++
			ok := name != "" && isASCIILetter(rune(name[0]))
			for _, r := range name {
				if !(isASCIILetter(r) || r >= '0' && r <= '9') {
					ok = false
				}
			}
			if !ok {
				return j.invalid("named capturing group name %q must be letters and digits starting with a letter", name)
			}
			if _, dup := j.names[name]; dup {
				return j.invalid("named capturing group <%s> is already defined", name)
			}
			j.names[name] = false
			j.namedGrp = true
			j.nOpen++
			j.push('c', j.nOpen)
			j.groups[len(j.groups)-1].name = name
			j.w("(?<" + name + ">")
		}
	default:
		return j.flagGroup()
	}
	return nil
}

func (j *jx) flagGroup() error {
	on := true
	fi, fs := j.fi, j.fs
	seen := false
	for {
		if j.pos >= len(j.src) {
			return j.invalid("unknown inline modifier or unclosed group")
		}
		c := j.src[j.pos]
		j.pos++
		switch c {
		case 'i':
			fi, seen = on, true
		case 's':
			fs, seen = on, true
		case '-':
			if !on {
				return j.invalid("unknown inline modifier")
			}
			on = false
		case 'm', 'd', 'u', 'U', 'x':
			return j.unsupported("the inline flag (?%c)", c)
		case ')', ':':
			if !seen {
				return j.unsupported("an empty inline flag group")
			}
			if c == ')' {
				j.fi, j.fs = fi, fs
				j.none("an inline flag")
				return nil
			}
			j.push('n', 0)
			j.fi, j.fs = fi, fs
			j.w("(?:")
			return nil
		default:
			return j.invalid("unknown inline modifier (?%c)", c)
		}
	}
}

func (j *jx) closeGroup() error {
	if len(j.groups) == 0 {
		return j.invalid("unmatched closing ')'")
	}
	g := j.groups[len(j.groups)-1]
	j.groups = j.groups[:len(j.groups)-1]
	j.w(")")
	j.fi, j.fs = g.fi, g.fs
	switch g.kind {
	case 'c':
		j.closed[g.num] = true
		if g.name != "" {
			j.names[g.name] = true
		}
		j.lastAtom = g.start
	case '=':
		j.none("a lookaround")
	case '<':
		j.inBehind--
		j.none("a lookaround")
	default:
		j.lastAtom = g.start
	}
	return nil
}

// ---- escapes outside a class ---------------------------------------------------------

// knownJavaLetters are the letter escapes Java defines that this translator
// does not spell; any other letter after a backslash Java itself rejects.
const knownJavaLetters = "cGhHNRvVXE"

func (j *jx) escape() error {
	if j.pos >= len(j.src) {
		return j.invalid("a backslash ends the pattern")
	}
	r := j.src[j.pos]
	j.pos++
	switch {
	case r >= '1' && r <= '9':
		return j.backref(r)
	case r == '0':
		return j.unsupported(`an octal escape \0…`)
	case r >= 0x80:
		return j.unsupported("a backslash before the non-ASCII character %q", string(r))
	case !isASCIILetter(r):
		j.literal(r)
		return nil
	}
	switch r {
	case 't':
		j.literal('\t')
	case 'n':
		j.literal('\n')
	case 'r':
		j.literal('\r')
	case 'f':
		j.literal('\f')
	case 'a':
		j.literal(7)
	case 'e':
		j.literal(0x1b)
	case 'x', 'u':
		c, err := j.hexEscape(r)
		if err != nil {
			return err
		}
		j.literal(c)
	case 'd', 'D', 'w', 'W', 's', 'S':
		j.lastAtom = len(j.out)
		text := map[rune]string{'d': `0-9`, 'w': `a-zA-Z_0-9`, 's': `\x20\t\n\x0B\f\r`}[r|0x20]
		if r < 'a' {
			j.w("[^" + text + "]")
		} else {
			j.w("[" + text + "]")
		}
	case 'b', 'B':
		j.w(`\` + string(r))
		j.none("an anchor")
	case 'A':
		j.w(`\A`)
		j.none("an anchor")
	case 'z':
		j.w(`\z`)
		j.none("an anchor")
	case 'Z':
		j.w(dollarJava)
		j.none("an anchor")
	case 'p', 'P':
		return j.property(r, false)
	case 'Q':
		for j.pos < len(j.src) {
			if j.src[j.pos] == '\\' && j.peekAt(1) == 'E' {
				j.pos += 2
				return nil
			}
			j.literal(j.src[j.pos])
			j.pos++
		}
	case 'k':
		return j.namedBackref()
	default:
		if strings.ContainsRune(knownJavaLetters, r) {
			return j.unsupported(`the escape \%c`, r)
		}
		return j.invalid(`illegal/unsupported escape sequence \%c`, r)
	}
	return nil
}

func (j *jx) hexEscape(kind rune) (rune, error) {
	var digits string
	switch {
	case kind == 'u':
		if j.pos+4 > len(j.src) || !allHexRunes(j.src[j.pos:j.pos+4]) {
			return 0, j.invalid(`illegal Unicode escape sequence \u`)
		}
		digits = string(j.src[j.pos : j.pos+4])
		j.pos += 4
	case j.peek() == '{':
		e := j.pos + 1
		for e < len(j.src) && j.src[e] != '}' {
			e++
		}
		if e >= len(j.src) || e == j.pos+1 || e-j.pos-1 > 8 || !allHexRunes(j.src[j.pos+1:e]) {
			return 0, j.invalid(`illegal hexadecimal escape sequence \x{…}`)
		}
		digits = string(j.src[j.pos+1 : e])
		j.pos = e + 1
	default:
		if j.pos+2 > len(j.src) || !allHexRunes(j.src[j.pos:j.pos+2]) {
			return 0, j.invalid(`illegal hexadecimal escape sequence \x`)
		}
		digits = string(j.src[j.pos : j.pos+2])
		j.pos += 2
	}
	v, _ := strconv.ParseInt(digits, 16, 64)
	if v > 0x10FFFF {
		return 0, j.invalid("hexadecimal codepoint %s is too big", digits)
	}
	if v >= 0xd800 && v <= 0xdfff {
		return 0, j.unsupported("a surrogate code unit escape (this engine's strings are UTF-8)")
	}
	return rune(v), nil // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
}

func allHexRunes(rs []rune) bool {
	for _, r := range rs {
		if !isHex(r) {
			return false
		}
	}
	return len(rs) > 0
}

// property reads the name after \p or \P. In a class (inClass) it appends to the
// class body rather than writing a whole atom.
func (j *jx) property(kind rune, inClass bool) error {
	var name string
	if j.peek() == '{' {
		e := j.pos + 1
		for e < len(j.src) && j.src[e] != '}' {
			e++
		}
		if e >= len(j.src) {
			return j.invalid(`unclosed character family \p{`)
		}
		name = string(j.src[j.pos+1 : e])
		j.pos = e + 1
	} else if j.pos < len(j.src) {
		name = string(j.src[j.pos])
		j.pos++
	} else {
		return j.invalid(`a \p with no property name`)
	}
	neg := kind == 'P'
	var body string
	switch {
	case generalCategories[name]:
		if j.fi && (name == "Lu" || name == "Ll" || name == "Lt") {
			return j.unsupported(`\p{%s} under (?i), where Java matches every cased letter`, name)
		}
		body = `\` + string(kind) + `{` + name + `}`
		if inClass {
			j.classOut = append(j.classOut, body...)
			return nil
		}
		j.lastAtom = len(j.out)
		j.w("[" + body + "]")
		return nil
	case posixClasses[name] != "":
		if j.fi && (name == "Lower" || name == "Upper") {
			return j.unsupported(`\p{%s} under (?i)`, name)
		}
		body = posixClasses[name]
	default:
		return j.unsupported(`\p{%s}: only the general categories (\p{L}, \p{Lu}, \p{Nd}, ...) and the POSIX names (\p{Alpha}, \p{Punct}, ...) are accepted`, name)
	}
	if inClass {
		if neg {
			return j.unsupported(`\P{%s} inside a character class`, name)
		}
		j.classOut = append(j.classOut, body...)
		return nil
	}
	j.lastAtom = len(j.out)
	if neg {
		j.w("[^" + body + "]")
	} else {
		j.w("[" + body + "]")
	}
	return nil
}

// ---- backreferences ----------------------------------------------------------------------

func (j *jx) backref(first rune) error {
	n := int(first - '0')
	// Java takes further digits only while they still name a group that has opened.
	for j.pos < len(j.src) && j.src[j.pos] >= '0' && j.src[j.pos] <= '9' {
		next := n*10 + int(j.src[j.pos]-'0')
		if next > j.nOpen {
			break
		}
		n = next
		j.pos++
	}
	switch {
	case j.namedGrp:
		return j.unsupported(`a numbered backreference \%d in a pattern with named groups (Java and .NET number them differently)`, n)
	case !j.closed[n]:
		return j.unsupported(`a backreference \%d to a group that is not closed before it`, n)
	}
	return j.emitBackref(strconv.Itoa(n))
}

func (j *jx) namedBackref() error {
	if j.peek() != '<' {
		return j.invalid(`\k is not followed by a named-group reference`)
	}
	e := j.pos + 1
	for e < len(j.src) && j.src[e] != '>' {
		e++
	}
	if e >= len(j.src) {
		return j.invalid(`\k<name is missing the trailing '>'`)
	}
	name := string(j.src[j.pos+1 : e])
	j.pos = e + 1
	closed, ok := j.names[name]
	if !ok {
		return j.invalid("named capturing group <%s> does not exist", name)
	}
	if !closed {
		return j.unsupported(`a backreference \k<%s> inside its own group`, name)
	}
	return j.emitBackref(name)
}

func (j *jx) emitBackref(ref string) error {
	if j.fi {
		return j.unsupported(`a backreference under (?i), where Java compares case-insensitively`)
	}
	if j.inBehind > 0 {
		return j.unsupported("a backreference inside a look-behind")
	}
	j.lastAtom = len(j.out)
	j.w(`\k<` + ref + `>`)
	return nil
}

// ---- character classes ---------------------------------------------------------------------

func (j *jx) class() error {
	neg := false
	if j.peek() == '^' {
		neg = true
		j.pos++
	}
	saved := j.classOut
	j.classOut = nil
	if err := j.classBody(true); err != nil {
		return err
	}
	body := j.classOut
	j.classOut = saved
	j.lastAtom = len(j.out)
	j.w("[")
	if neg {
		j.w("^")
	}
	j.out = append(j.out, body...)
	j.w("]")
	return nil
}

// classLit appends a literal, with its other case under (?i).
func (j *jx) classLit(r rune) {
	j.classOut = append(j.classOut, escClassRune(r)...)
	if j.fi && isASCIILetter(r) {
		j.classOut = append(j.classOut, escClassRune(otherCase(r))...)
	}
}

func (j *jx) classRange(lo, hi rune) {
	j.classOut = append(j.classOut, (escClassRune(lo) + "-" + escClassRune(hi))...)
	if !j.fi {
		return
	}
	// the other case of the part that overlaps a-z, and of the part that overlaps A-Z
	for _, band := range [][2]rune{{'a', 'z'}, {'A', 'Z'}} {
		l, h := max(lo, band[0]), min(hi, band[1])
		if l <= h {
			j.classOut = append(j.classOut, (escClassRune(otherCase(l)) + "-" + escClassRune(otherCase(h)))...)
		}
	}
}

// classBody reads class items up to and including the closing ']'. The class
// after [ may not start with ] (Java and .NET disagree about it) and nested
// classes are unions, flattened into the same body.
func (j *jx) classBody(top bool) error {
	first := true
	for {
		if j.pos >= len(j.src) {
			return j.invalid("unclosed character class")
		}
		r := j.src[j.pos]
		j.pos++
		switch {
		case r == ']':
			if first {
				return j.unsupported("a character class that starts with ] (Java and .NET read it differently)")
			}
			return nil
		case r == '[':
			if j.peek() == '^' {
				return j.unsupported("a negated class nested in a class")
			}
			if err := j.classBody(false); err != nil {
				return err
			}
			first = false
			continue
		case r == '&' && j.peek() == '&':
			return j.unsupported("the class intersection &&")
		}
		first = false
		lo, isLit, err := j.classItem(r)
		if err != nil {
			return err
		}
		if !isLit {
			if j.peek() == '-' && j.peekAt(1) != ']' {
				return j.unsupported("a range that starts at a class shorthand")
			}
			continue
		}
		if j.peek() == '-' && j.peekAt(1) != ']' && j.peekAt(1) != 0 {
			j.pos++
			hr := j.src[j.pos]
			j.pos++
			if hr == '[' || hr == ']' {
				return j.unsupported("a range that ends at a nested class")
			}
			hi, hiLit, err := j.classItem(hr)
			if err != nil {
				return err
			}
			if !hiLit {
				return j.unsupported("a range that ends at a class shorthand")
			}
			if hi < lo {
				return j.invalid("illegal character range")
			}
			j.classRange(lo, hi)
			continue
		}
		j.classLit(lo)
	}
}

// classItem reads one class element that starts with r. It returns the literal
// rune, or isLit=false after appending a shorthand's set to the body.
func (j *jx) classItem(r rune) (lit rune, isLit bool, err error) {
	if r == '-' {
		// A hyphen is a literal only first or last in the class, which the
		// caller establishes by looking at what comes next; anywhere else Java
		// and .NET may read it differently, so it is refused.
		if j.peek() == ']' || len(j.classOut) == 0 {
			return '-', true, nil
		}
		return 0, false, j.unsupported("a '-' in the middle of a character class that is not part of a range")
	}
	if r != '\\' {
		return r, true, nil
	}
	if j.pos >= len(j.src) {
		return 0, false, j.invalid("a backslash ends the pattern")
	}
	e := j.src[j.pos]
	j.pos++
	switch {
	case e >= '0' && e <= '9':
		return 0, false, j.unsupported(`an octal or numbered escape inside a character class`)
	case e >= 0x80:
		return 0, false, j.unsupported("a backslash before the non-ASCII character %q", string(e))
	case !isASCIILetter(e):
		return e, true, nil
	}
	switch e {
	case 't':
		return '\t', true, nil
	case 'n':
		return '\n', true, nil
	case 'r':
		return '\r', true, nil
	case 'f':
		return '\f', true, nil
	case 'a':
		return 7, true, nil
	case 'e':
		return 0x1b, true, nil
	case 'x', 'u':
		c, err := j.hexEscape(e)
		return c, true, err
	case 'd':
		j.classOut = append(j.classOut, `0-9`...)
	case 'w':
		j.classOut = append(j.classOut, `a-zA-Z_0-9`...)
	case 's':
		j.classOut = append(j.classOut, `\x20\t\n\x0B\f\r`...)
	case 'p', 'P':
		return 0, false, j.property(e, true)
	default:
		return 0, false, j.unsupported(`the escape \%c inside a character class`, e)
	}
	return 0, false, nil
}
