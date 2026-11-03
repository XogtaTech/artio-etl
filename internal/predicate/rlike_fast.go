package predicate

import (
	"regexp"
	"strings"
	"unicode/utf8"
)

// Cheap routes for RLIKE, decided once when the pattern is compiled. The
// pattern has already been accepted (or refused) by the regexp2-backed
// translator, so these only ever change how a pattern that is valid is run:
//
//   - a pattern that is a literal, optionally anchored and optionally framed by
//     `.*`, is a string operation;
//   - a pattern with no alternation, group flags or backreference has the
//     longest literal it must contain pulled out, and a value without it is
//     rejected without running an engine;
//   - a pattern made only of constructs Go's linear-time engine reads the same
//     way (literals, classes, `.`, groups, `|`, `* + ? {n,m}`) runs there
//     instead of in the backtracking engine; any other pattern, and any value
//     that is not valid UTF-8, stays on regexp2.

type rlikeFast uint8

const (
	rlikeNone   rlikeFast = iota
	rlikeSub              // literal anywhere
	rlikePrefix           // ^literal
	rlikeSuffix           // literal$ (Java's $ also sits before a final line terminator)
	rlikeEqual            // ^literal$
)

// javaMetaOutsideClass are the characters with a meaning in a Java pattern
// outside a character class.
const javaMeta = `\[](){}|*+?.^$`

// literalForm reports the shortcut a pattern has, when it has one.
func literalForm(p string) (rlikeFast, string, bool) {
	if !utf8.ValidString(p) {
		return 0, "", false
	}
	rest := p
	anchoredStart, anchoredEnd := false, false
	if strings.HasPrefix(rest, "^") {
		anchoredStart = true
		rest = rest[1:]
	} else if strings.HasPrefix(rest, ".*") {
		rest = rest[2:]
	}
	if strings.HasSuffix(rest, "$") && !strings.HasSuffix(rest, `\$`) {
		anchoredEnd = true
		rest = rest[:len(rest)-1]
	} else if strings.HasSuffix(rest, ".*") && !strings.HasSuffix(rest, `\.*`) {
		rest = rest[:len(rest)-2]
	}
	var b strings.Builder
	for i := 0; i < len(rest); i++ {
		c := rest[i]
		switch {
		case c == '\\':
			if i+1 >= len(rest) {
				return 0, "", false
			}
			i++
			n := rest[i]
			if n >= utf8.RuneSelf || isAlnum(n) {
				return 0, "", false
			}
			b.WriteByte(n)
		case strings.IndexByte(javaMeta, c) >= 0:
			return 0, "", false
		default:
			b.WriteByte(c)
		}
	}
	lit := b.String()
	if strings.ContainsRune(lit, utf8.RuneError) {
		return 0, "", false
	}
	switch {
	case anchoredStart && anchoredEnd:
		return rlikeEqual, lit, true
	case anchoredStart:
		return rlikePrefix, lit, true
	case anchoredEnd:
		return rlikeSuffix, lit, true
	}
	return rlikeSub, lit, true
}

func isAlnum(c byte) bool {
	return 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9'
}

// javaEnd strips what Java's `$` may match in front of: one final line
// terminator (\r\n counts as one).
func javaEnd(s string) (string, bool) {
	switch {
	case strings.HasSuffix(s, "\r\n"):
		return s[:len(s)-2], true
	case strings.HasSuffix(s, "\n"), strings.HasSuffix(s, "\r"):
		return s[:len(s)-1], true
	case strings.HasSuffix(s, "\u0085"), strings.HasSuffix(s, " "), strings.HasSuffix(s, " "):
		_, w := utf8.DecodeLastRuneInString(s)
		return s[:len(s)-w], true
	}
	return s, false
}

func (r *javaRegex) matchFast(s string) bool {
	switch r.fast {
	case rlikeSub:
		return strings.Contains(s, r.lit)
	case rlikePrefix:
		return strings.HasPrefix(s, r.lit)
	case rlikeSuffix:
		if strings.HasSuffix(s, r.lit) {
			return true
		}
		t, cut := javaEnd(s)
		return cut && strings.HasSuffix(t, r.lit)
	}
	if s == r.lit {
		return true
	}
	t, cut := javaEnd(s)
	return cut && t == r.lit
}

// requiredLiteral is the longest run of literal characters every match of the
// Java pattern p must contain, or "" when none can be promised. It reads the
// pattern at its top level only and gives up (returns "") on alternation,
// inline flags and lookaround `(?`, `\Q`, and escapes it does not know, so it
// is conservative by construction.
func requiredLiteral(p string) string {
	if !utf8.ValidString(p) || strings.Contains(p, "(?") {
		return ""
	}
	best, cur := "", []byte(nil)
	flush := func() {
		if len(cur) > len(best) {
			best = string(cur)
		}
		cur = cur[:0]
	}
	depth := 0
	for i := 0; i < len(p); i++ {
		c := p[i]
		switch c {
		case '|':
			return ""
		case '\\':
			if i+1 >= len(p) {
				return ""
			}
			i++
			n := p[i]
			switch {
			case n >= utf8.RuneSelf:
				return ""
			case strings.IndexByte("dDwWsSbBAzZGhHvV", n) >= 0:
				if depth == 0 {
					flush()
				}
			case isAlnum(n):
				if n == 't' || n == 'n' || n == 'r' || n == 'f' {
					if depth == 0 {
						flush()
					}
					continue
				}
				return ""
			default:
				if depth == 0 && !quantifiedNext(p, i+1) {
					cur = append(cur, n)
				} else if depth == 0 {
					flush()
				}
			}
		case '[':
			if depth == 0 {
				flush()
			}
			// skip the class, honouring escapes and nested brackets
			lvl := 1
			i++
			if i < len(p) && p[i] == '^' {
				i++
			}
			if i < len(p) && p[i] == ']' {
				i++
			}
			for ; i < len(p) && lvl > 0; i++ {
				switch p[i] {
				case '\\':
					i++
				case '[':
					lvl++
				case ']':
					lvl--
				}
			}
			i--
		case '(':
			if depth == 0 {
				flush()
			}
			depth++
		case ')':
			depth--
			if depth < 0 {
				return ""
			}
			if depth == 0 {
				flush()
			}
		case '.', '^', '$':
			if depth == 0 {
				flush()
			}
		case '*', '?', '{', '+':
			if depth > 0 {
				continue
			}
			if c == '+' {
				flush() // the repeated character stays required, the run ends
				continue
			}
			flush()
		case ']', '}':
			return ""
		default:
			if depth == 0 {
				if quantifiedNext(p, i+1) && c < utf8.RuneSelf {
					flush()
				} else if c >= utf8.RuneSelf {
					// copy the whole character; a following quantifier binds to it
					_, w := utf8.DecodeRuneInString(p[i:])
					ch := p[i : i+w]
					i += w - 1
					if quantifiedNext(p, i+1) {
						flush()
					} else {
						cur = append(cur, ch...)
					}
				} else {
					cur = append(cur, c)
				}
			}
		}
	}
	if depth != 0 {
		return ""
	}
	flush()
	if strings.ContainsRune(best, utf8.RuneError) {
		return ""
	}
	return best
}

// quantifiedNext reports whether p[i:] starts with a quantifier that can make
// the preceding atom optional (* ? {).
func quantifiedNext(p string, i int) bool {
	return i < len(p) && (p[i] == '*' || p[i] == '?' || p[i] == '{')
}

// goEquivalent returns a Go regexp for the Java pattern p when every construct
// in it reads the same in both engines, using out, the translator's spelling.
// Only the boolean "matches anywhere" is needed, so match preference (leftmost
// first versus leftmost longest) cannot matter.
func goEquivalent(p, out string) *regexp.Regexp {
	if !utf8.ValidString(p) || !simpleJava(p) {
		return nil
	}
	// the translator spells `.` with \u0085; Go says \x{85}
	out = strings.ReplaceAll(out, `\u0085`, `\x{85}`)
	re, err := regexp.Compile(out)
	if err != nil {
		return nil
	}
	return re
}

// simpleJava accepts literals, `.`, `^`, simple classes, plain groups,
// alternation, the greedy and lazy quantifiers, and \d \w \s; anything else
// (`$`, lookaround, flags, possessive quantifiers, backreferences, \b, escapes
// inside a class, nested classes) is left to regexp2.
func simpleJava(p string) bool {
	prevQuant := false
	for i := 0; i < len(p); i++ {
		c := p[i]
		quant := false
		switch c {
		case '\\':
			if i+1 >= len(p) {
				return false
			}
			i++
			n := p[i]
			switch {
			case n == 'd' || n == 'w' || n == 's':
			case n < utf8.RuneSelf && !isAlnum(n):
			default:
				return false
			}
		case '[':
			i++
			if i < len(p) && p[i] == '^' {
				i++
			}
			first := true
			for ; i < len(p) && (p[i] != ']' || first); i++ {
				first = false
				if p[i] == '\\' || p[i] == '[' || p[i] == '&' {
					return false
				}
			}
			if i >= len(p) {
				return false
			}
		case '(':
			if i+1 < len(p) && p[i+1] == '?' {
				return false
			}
		case '$', '}', ']', '+', '*', '?', '{':
			if c == '$' || c == '}' || c == ']' {
				return false
			}
			if c == '{' {
				j := strings.IndexByte(p[i:], '}')
				if j < 0 {
					return false
				}
				body := p[i+1 : i+j]
				if body == "" || body[0] < '0' || body[0] > '9' || strings.Count(body, ",") > 1 {
					return false
				}
				for _, d := range body {
					if d != ',' && (d < '0' || d > '9') {
						return false
					}
				}
				i += j
			}
			if prevQuant && c != '?' { // a stacked quantifier or a possessive +
				return false
			}
			if prevQuant && c == '?' {
				prevQuant = false // lazy suffix
				continue
			}
			quant = true
		}
		prevQuant = quant
	}
	return true
}

// match is the whole of javaRegex.match's fast side.
func (r *javaRegex) tryFast(s string) (matched, decided bool) {
	if r.fast != rlikeNone {
		return r.matchFast(s), true
	}
	if r.required != "" && !strings.Contains(s, r.required) {
		return false, true
	}
	if r.goRe != nil && utf8.ValidString(s) {
		return r.goRe.MatchString(s), true
	}
	return false, false
}
