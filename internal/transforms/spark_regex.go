package transforms

// Java regular expressions, as far as RE2 can honour them.
//
// Spark's regexp_* and split run java.util.regex; this engine runs Go's
// regexp, which is RE2. The two agree on the syntax people actually write
// (classes, groups, alternation, greedy and lazy quantifiers, \d \w \s, named
// groups) and disagree in three ways that matter:
//
//   - RE2 has no lookahead, lookbehind, backreferences or possessive
//     quantifiers. A pattern using one is refused with INVALID_PATTERN naming
//     the pattern, where Spark answers. That is a deliberate typed refusal and
//     not a silent wrong answer, and it is the one place a Spark document can
//     fail here that runs there.
//   - Java's find() may match the empty string directly after a non-empty
//     match, and Go's FindAll may not: "abc".replaceAll("b*", "-") is "-a--c-"
//     in Java and "-a-c-" in Go. javaMatches restores the Java behaviour for
//     patterns that do not depend on the surrounding text. A pattern that does
//     (an anchor, \b or \B, multiline mode) keeps Go's behaviour, because
//     re-running it on the tail of the string would change what it anchors to.
//   - Replacement strings. Java reads $1 greedily while the group exists and
//     \ as an escape; Go's Expand reads $1x as a group named "1x". The
//     replacement is expanded here by Java's rules instead.

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// contextSensitive matches the constructs whose meaning depends on what comes
// before the position being tried.
var contextSensitive = regexp.MustCompile(`\^|\\[bBAG]|\(\?[a-zA-Z]*m`)

// patternTraits are the two facts about a pattern javaMatches asks of it for
// every string, both functions of the pattern alone: whether its meaning
// depends on the surrounding text, and whether it can match the empty string.
// Asking per cell ran a regular expression over the pattern and another over
// the empty string a million times for one answer.
type patternTraits struct{ contextual, matchesEmpty bool }

// Bounded like patternCache, and for the same reason.
var patternTraitCache = newBoundedCache[patternTraits](patternCacheMax)

func traitsOf(re *regexp.Regexp, pattern string) patternTraits {
	if tr, ok := patternTraitCache.get(pattern); ok {
		return tr
	}
	tr := patternTraits{contextual: contextSensitive.MatchString(pattern), matchesEmpty: re.MatchString("")}
	patternTraitCache.put(pattern, tr)
	return tr
}

// javaMatches returns the submatch indexes of every match, the way Java's
// Matcher.find loop sees them.
func javaMatches(re *regexp.Regexp, pattern, s string) [][]int {
	ms := re.FindAllStringSubmatchIndex(s, -1)
	tr := traitsOf(re, pattern)
	if tr.contextual {
		return ms
	}
	if !tr.matchesEmpty {
		// A pattern with no assertions that does not match the empty string
		// matches nothing empty anywhere, so Go's and Java's match lists are
		// the same list.
		return ms
	}
	out := make([][]int, 0, len(ms))
	emptyAt := func(e int) []int {
		if e > len(s) {
			return nil
		}
		loc := re.FindStringSubmatchIndex(s[e:])
		if loc == nil || loc[0] != 0 || loc[1] != 0 {
			return nil
		}
		shifted := make([]int, len(loc))
		for i, v := range loc {
			if v < 0 {
				shifted[i] = v
			} else {
				shifted[i] = v + e
			}
		}
		return shifted
	}
	for i, m := range ms {
		out = append(out, m)
		if m[1] == m[0] {
			continue
		}
		// A non-empty match ended at m[1]. Java tries again from exactly
		// there; if the next match Go found does not start there, the pattern
		// can still match the empty string at that position.
		if i+1 < len(ms) && ms[i+1][0] == m[1] {
			continue
		}
		if extra := emptyAt(m[1]); extra != nil {
			out = append(out, extra)
		}
	}
	return out
}

// javaMatchCount is len(javaMatches(...)) without the submatch slices when the
// pattern cannot match the empty string and so has no Java-only matches.
func javaMatchCount(re *regexp.Regexp, pattern, s string) int {
	if tr := traitsOf(re, pattern); !tr.contextual && !tr.matchesEmpty {
		return len(re.FindAllStringIndex(s, -1))
	}
	return len(javaMatches(re, pattern, s))
}

// expandJavaReplacement renders a Java replacement string for one match.
func expandJavaReplacement(re *regexp.Regexp, src, rep string, m []int) (string, error) {
	var b strings.Builder
	groups := re.NumSubexp()
	group := func(n int) string {
		if 2*n+1 >= len(m) || m[2*n] < 0 {
			return ""
		}
		return src[m[2*n]:m[2*n+1]]
	}
	for i := 0; i < len(rep); i++ {
		c := rep[i]
		switch c {
		case '\\':
			i++
			if i >= len(rep) {
				return "", fmt.Errorf("INVALID_REGEXP_REPLACE: character to be escaped is missing")
			}
			b.WriteByte(rep[i])
		case '$':
			i++
			if i >= len(rep) {
				return "", fmt.Errorf("INVALID_REGEXP_REPLACE: illegal group reference: group index is missing")
			}
			if rep[i] == '{' {
				end := strings.IndexByte(rep[i:], '}')
				if end < 0 {
					return "", fmt.Errorf("INVALID_REGEXP_REPLACE: named capturing group is missing trailing '}'")
				}
				name := rep[i+1 : i+end]
				idx := re.SubexpIndex(name)
				if idx < 0 {
					return "", fmt.Errorf("INVALID_REGEXP_REPLACE: no group with name {%s}", name)
				}
				b.WriteString(group(idx))
				i += end
				continue
			}
			if rep[i] < '0' || rep[i] > '9' {
				return "", fmt.Errorf("INVALID_REGEXP_REPLACE: illegal group reference")
			}
			ref := int(rep[i] - '0')
			if ref > groups {
				return "", fmt.Errorf("INVALID_REGEXP_REPLACE: no group %d", ref)
			}
			for i+1 < len(rep) && rep[i+1] >= '0' && rep[i+1] <= '9' {
				next := ref*10 + int(rep[i+1]-'0')
				if next > groups {
					break
				}
				ref = next
				i++
			}
			b.WriteString(group(ref))
		default:
			b.WriteByte(c)
		}
	}
	return b.String(), nil
}

// javaReplaceAll is Matcher.replaceAll.
func javaReplaceAll(re *regexp.Regexp, pattern, s, rep string) (string, error) {
	if !strings.ContainsAny(rep, `\$`) {
		if tr := traitsOf(re, pattern); !tr.contextual && !tr.matchesEmpty {
			return re.ReplaceAllLiteralString(s, rep), nil
		}
	}
	ms := javaMatches(re, pattern, s)
	if len(ms) == 0 {
		return s, nil
	}
	var b strings.Builder
	last := 0
	for _, m := range ms {
		b.WriteString(s[last:m[0]])
		r, err := expandJavaReplacement(re, s, rep, m)
		if err != nil {
			return "", err
		}
		b.WriteString(r)
		last = m[1]
	}
	b.WriteString(s[last:])
	return b.String(), nil
}

// checkGroupIndex is Spark's check on regexp_extract's group argument, made
// whether or not the string matches.
func checkGroupIndex(fn string, re *regexp.Regexp, idx int) error {
	if idx < 0 || idx > re.NumSubexp() {
		return fmt.Errorf(
			"INVALID_PARAMETER_VALUE.REGEX_GROUP_INDEX: the value of `idx` in `%s` is invalid: "+
				"expects group index between 0 and %d, but got %d", fn, re.NumSubexp(), idx)
	}
	return nil
}

// javaSplit is Pattern.split(input, limit) as Spark calls it: a limit of zero
// or below keeps every piece, trailing empty ones included.
func javaSplit(re *regexp.Regexp, pattern, s string, limit int) []string {
	if limit <= 0 {
		limit = -1
	}
	// An empty pattern splits into characters, and Spark answers the
	// characters alone — no trailing empty string — unless the input itself is
	// empty. With a limit it answers that many characters and drops the rest.
	if s != "" && pattern == "" {
		r := []rune(s)
		n := len(r)
		if limit > 0 && limit < n {
			n = limit
		}
		out := make([]string, n)
		for i := 0; i < n; i++ {
			out[i] = string(r[i])
		}
		return out
	}
	ms := javaMatches(re, pattern, s)
	var out []string
	index := 0
	matchLimited := limit > 0
	for _, m := range ms {
		if !matchLimited || len(out) < limit-1 {
			if index == 0 && m[0] == 0 && m[1] == 0 {
				// No empty leading substring for a zero-width match at the start.
				continue
			}
			out = append(out, s[index:m[0]])
			index = m[1]
		} else if len(out) == limit-1 {
			out = append(out, s[index:])
			index = m[1]
			break
		}
	}
	if index == 0 && len(out) == 0 {
		return []string{s}
	}
	if !matchLimited || len(out) < limit {
		out = append(out, s[index:])
	}
	return out
}

func atoiDefault(s string, def int) int {
	n, err := strconv.Atoi(s)
	if err != nil {
		return def
	}
	return n
}

func init() {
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
}
