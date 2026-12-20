package predicate

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

// A compiled LIKE pattern. The pattern is classified once; the common shapes
// (no wildcard, prefix%, %suffix, %infix%) run as plain string operations, and
// everything else through a small glob matcher that backtracks only on `%`.
// No regular-expression engine is involved. The answers are the ones the
// (?s)^...$ regexp this replaced gave: `%` is any run, `_` is one character
// (not one byte), a match must span the whole value, ILIKE folds case the way
// Go's (?i) does (simple case folding), and newlines are ordinary characters.

type likeKind uint8

const (
	likeAll    likeKind = iota // %  (any value)
	likeExact                  // no wildcard
	likePrefix                 // lit%
	likeSuffix                 // %lit
	likeInfix                  // %lit%
	likeGlob                   // anything else
)

// likeUnit is one position of a glob segment: a literal rune or `_`.
type likeUnit struct {
	r   rune
	any bool
}

type likeMatcher struct {
	kind  likeKind
	lit   string // the literal of the simple kinds (lowered when fold and ASCII)
	fold  bool
	patAS bool // the whole pattern is ASCII
	// glob form: segments between `%`; segs[0] is anchored at the start unless
	// openStart, the last at the end unless openEnd.
	segs               [][]likeUnit
	openStart, openEnd bool
	segLits            []string // the segment as a string when it has no `_` (ASCII fast path)
	minRunes           int
}

// compileLike parses the pattern and its ESCAPE character (0 means backslash).
// The escape may precede only %, _ or itself and may not end the pattern;
// Spark raises on anything else, so it is an error here.
func compileLike(pattern string, fold bool, esc rune) (*likeMatcher, error) {
	if esc == 0 {
		esc = '\\'
	}
	runes := []rune(pattern)
	var segs [][]likeUnit
	var cur []likeUnit
	pct := false
	startsPct, endsPct := false, false
	for i := 0; i < len(runes); i++ {
		switch r := runes[i]; {
		case r == esc:
			if i+1 >= len(runes) {
				return nil, fmt.Errorf("INVALID_FORMAT.ESC_AT_THE_END: the escape character ends the LIKE pattern %q", pattern)
			}
			i++
			n := runes[i]
			if n != '%' && n != '_' && n != esc {
				return nil, fmt.Errorf("INVALID_FORMAT.ESC_IN_THE_MIDDLE: the escape character cannot precede %q in the LIKE pattern %q", string(n), pattern)
			}
			cur = append(cur, likeUnit{r: n})
			pct, endsPct = false, false
		case r == '%':
			if !pct {
				segs = append(segs, cur)
				cur = nil
			}
			if len(segs) == 1 && len(segs[0]) == 0 {
				startsPct = true
			}
			pct = true
			endsPct = true
		case r == '_':
			cur = append(cur, likeUnit{any: true})
			pct, endsPct = false, false
		default:
			cur = append(cur, likeUnit{r: r})
			pct, endsPct = false, false
		}
	}
	segs = append(segs, cur)
	// segs now holds the pieces split at each run of `%`; a leading `%` leaves
	// an empty first piece and a trailing one an empty last piece.
	m := &likeMatcher{fold: fold, patAS: isASCII(pattern)}
	if len(segs) == 1 {
		m.segs = segs
	} else {
		if startsPct {
			segs = segs[1:]
			m.openStart = true
		}
		if endsPct {
			segs = segs[:len(segs)-1]
			m.openEnd = true
		}
		m.segs = segs
	}
	for _, s := range m.segs {
		m.minRunes += len(s)
	}
	m.classify()
	return m, nil
}

func isASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

func unitsLiteral(u []likeUnit) (string, bool) {
	var b strings.Builder
	for _, x := range u {
		if x.any {
			return "", false
		}
		b.WriteRune(x.r)
	}
	return b.String(), true
}

func (m *likeMatcher) classify() {
	// literal-only forms
	var lit string
	one := len(m.segs) == 1 // a single piece: no `%` between its units
	var ok bool
	if len(m.segs) == 0 {
		m.kind = likeAll // the pattern was only `%`s
		return
	}
	if one {
		lit, ok = unitsLiteral(m.segs[0])
	}
	if ok && utf8.ValidString(lit) && !strings.ContainsRune(lit, utf8.RuneError) && !(m.fold && !isASCII(lit)) {
		if m.fold {
			lit = strings.ToLower(lit)
		}
		m.lit = lit
		switch {
		case !m.openStart && !m.openEnd:
			m.kind = likeExact
		case !m.openStart && m.openEnd:
			m.kind = likePrefix
		case m.openStart && !m.openEnd:
			m.kind = likeSuffix
		default:
			m.kind = likeInfix
		}
		return
	}
	m.kind = likeGlob
	m.segLits = make([]string, len(m.segs))
	for i, s := range m.segs {
		if l, ok := unitsLiteral(s); ok && isASCII(l) {
			if m.fold {
				l = strings.ToLower(l)
			}
			m.segLits[i] = l
		} else {
			m.segLits[i] = "\x00nolit"
		}
	}
}

func (m *likeMatcher) match(s string) bool {
	switch m.kind {
	case likeAll:
		return true
	case likeExact, likePrefix, likeSuffix, likeInfix:
		if m.fold {
			if !isASCII(s) {
				// the characters that fold to ASCII (the Kelvin sign) need runes
				return m.glob(s)
			}
			switch m.kind {
			case likeExact:
				return eqLowerASCII(s, m.lit)
			case likePrefix:
				return len(s) >= len(m.lit) && eqLowerASCII(s[:len(m.lit)], m.lit)
			case likeSuffix:
				return len(s) >= len(m.lit) && eqLowerASCII(s[len(s)-len(m.lit):], m.lit)
			}
			return indexFoldASCII(s, m.lit) >= 0
		}
		switch m.kind {
		case likeExact:
			return s == m.lit
		case likePrefix:
			return strings.HasPrefix(s, m.lit)
		case likeSuffix:
			return strings.HasSuffix(s, m.lit)
		}
		return strings.Contains(s, m.lit)
	}
	return m.glob(s)
}

// eqLowerASCII compares ASCII s, case folded, with the lowered literal lit.
func eqLowerASCII(s, lit string) bool {
	if len(s) != len(lit) {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != lit[i] {
			return false
		}
	}
	return true
}

// indexFoldASCII is strings.Index of the lowered ASCII literal lit in the
// ASCII string s with case folded.
func indexFoldASCII(s, lit string) int {
	if lit == "" {
		return 0
	}
	n := len(lit)
	c0 := lit[0]
	u0 := c0
	if 'a' <= c0 && c0 <= 'z' {
		u0 = c0 - 'a' + 'A'
	}
	for i := 0; i+n <= len(s); {
		w := s[i : len(s)-n+1]
		j := strings.IndexByte(w, c0)
		if u0 != c0 {
			if j >= 0 {
				w = w[:j]
			}
			if k := strings.IndexByte(w, u0); k >= 0 {
				j = k
			}
		}
		if j < 0 {
			return -1
		}
		i += j
		if eqLowerASCII(s[i:i+n], lit) {
			return i
		}
		i++
	}
	return -1
}

// runeFoldEq is equality under simple case folding, the relation Go's (?i)
// uses.
func runeFoldEq(a, b rune) bool {
	if a == b {
		return true
	}
	for r := unicode.SimpleFold(a); r != a; r = unicode.SimpleFold(r) {
		if r == b {
			return true
		}
	}
	return false
}

// ---- the glob matcher ---------------------------------------------------------

func (m *likeMatcher) glob(s string) bool {
	byteMode := isASCII(s) && (!m.fold || m.patAS)
	if byteMode && len(s) < m.minRunes {
		return false
	}
	n := len(m.segs)
	pos := 0
	for i, seg := range m.segs {
		first, last := i == 0, i == n-1
		anchoredStart := first && !m.openStart
		anchoredEnd := last && !m.openEnd
		switch {
		case anchoredStart && anchoredEnd:
			end := m.segAt(i, seg, s, 0, byteMode)
			return end == len(s)
		case anchoredStart:
			end := m.segAt(i, seg, s, 0, byteMode)
			if end < 0 {
				return false
			}
			pos = end
		case anchoredEnd:
			// the last piece must end the value: try from the right place
			return m.segAtEnd(i, seg, s, pos, byteMode)
		default:
			end := m.segFind(i, seg, s, pos, byteMode)
			if end < 0 {
				return false
			}
			pos = end
		}
	}
	return true // an open-ended pattern with every piece placed
}

// segAt matches seg at exactly position pos, returning the end or -1.
func (m *likeMatcher) segAt(i int, seg []likeUnit, s string, pos int, byteMode bool) int {
	if byteMode {
		if pos+len(seg) > len(s) {
			return -1
		}
		if lit := m.segLits[i]; lit != "\x00nolit" {
			if m.fold {
				if !eqLowerASCII(s[pos:pos+len(lit)], lit) {
					return -1
				}
			} else if s[pos:pos+len(lit)] != lit {
				return -1
			}
			return pos + len(lit)
		}
		for k, u := range seg {
			if u.any {
				continue
			}
			c := s[pos+k]
			if m.fold && 'A' <= c && c <= 'Z' {
				c += 'a' - 'A'
			}
			if m.fold {
				if rune(c) != lowerASCIIRune(u.r) {
					return -1
				}
			} else if rune(c) != u.r {
				return -1
			}
		}
		return pos + len(seg)
	}
	for _, u := range seg {
		if pos >= len(s) {
			return -1
		}
		r, w := utf8.DecodeRuneInString(s[pos:])
		if !u.any {
			if m.fold {
				if !runeFoldEq(r, u.r) {
					return -1
				}
			} else if r != u.r {
				return -1
			}
		}
		pos += w
	}
	return pos
}

func lowerASCIIRune(r rune) rune {
	if 'A' <= r && r <= 'Z' {
		return r + 'a' - 'A'
	}
	return r
}

// segFind finds the leftmost placement of seg at or after pos and returns its
// end, or -1. Leftmost is optimal when `%` is the only wildcard that spans.
func (m *likeMatcher) segFind(i int, seg []likeUnit, s string, pos int, byteMode bool) int {
	if len(seg) == 0 {
		return pos
	}
	if byteMode {
		if lit := m.segLits[i]; lit != "\x00nolit" {
			var j int
			if m.fold {
				j = indexFoldASCII(s[pos:], lit)
			} else {
				j = strings.Index(s[pos:], lit)
			}
			if j < 0 {
				return -1
			}
			return pos + j + len(lit)
		}
		anchor := !seg[0].any && !m.fold
		for p := pos; p+len(seg) <= len(s); p++ {
			if anchor {
				// jump to the next place the segment's first character occurs
				if seg[0].r >= utf8.RuneSelf {
					return -1 // the value is ASCII
				}
				j := strings.IndexByte(s[p:len(s)-len(seg)+1], byte(seg[0].r)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
				if j < 0 {
					return -1
				}
				p += j
			}
			if end := m.segAt(i, seg, s, p, true); end >= 0 {
				return end
			}
		}
		return -1
	}
	for p := pos; p < len(s); {
		if end := m.segAt(i, seg, s, p, false); end >= 0 {
			return end
		}
		_, w := utf8.DecodeRuneInString(s[p:])
		p += w
	}
	if len(seg) == 0 {
		return pos
	}
	return -1
}

// segAtEnd reports whether seg can sit at the very end of s, starting no
// earlier than pos.
func (m *likeMatcher) segAtEnd(i int, seg []likeUnit, s string, pos int, byteMode bool) bool {
	if byteMode {
		p := len(s) - len(seg)
		return p >= pos && m.segAt(i, seg, s, p, true) == len(s)
	}
	// rune mode: walk back len(seg) characters
	p := len(s)
	for k := 0; k < len(seg); k++ {
		if p <= pos {
			return false
		}
		_, w := utf8.DecodeLastRuneInString(s[:p])
		p -= w
	}
	return p >= pos && m.segAt(i, seg, s, p, false) == len(s)
}
