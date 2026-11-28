package transforms

import (
	"regexp"
	"regexp/syntax"
	"strings"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// Regular-expression column kernels: regexp_replace, regexp_extract,
// regexp_count and the regexp_like / rlike / regexp matchers.
//
// A pattern is compiled once for the column and classified:
//
//   - a plain literal goes to strings.Index / Count / ReplaceAll;
//   - a flat pattern of literal bytes, ASCII classes and class repeats (with
//     capture groups around runs of them) in which every variable greedy
//     repeat shares no byte with what may follow it runs on a small byte
//     matcher (rxPlan). With no byte in common between a repeat and its
//     follower a greedy repeat is never usefully backtracked, so the
//     leftmost-first match is the one RE2 finds;
//   - anything else keeps Go's regexp and the Java-compatible helpers the
//     per-cell function uses (javaReplaceAll, javaMatchCount), run in a loop
//     with the compile and the pattern traits hoisted.
//
// The plan is refused at compile time for anything outside what it proves
// equal (non-ASCII classes, case folding, lazy repeats, alternation, anchors
// but ^ and $, patterns that can match nothing), so no cell needs a check.

type rxKind uint8

const (
	rxLit rxKind = iota
	rxClass
	rxOpen
	rxClose
	rxEnd
)

type rxItem struct {
	kind     rxKind
	str      string // rxLit
	set      [256]bool
	min, max int // rxClass; max < 0 is unbounded
	group    int
}

type rxPlan struct {
	items       []rxItem
	anchorStart bool
	groups      int
	first       int // index of the first consuming item
}

// rxCompile builds the plan for pattern, nil when the pattern is outside it.
func rxCompile(pattern string) *rxPlan {
	if !isASCII(pattern) {
		return nil
	}
	re, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil {
		return nil
	}
	p := &rxPlan{}
	if !p.walk(re, true) {
		return nil
	}
	var items []rxItem
	for _, it := range p.items {
		if it.kind == rxLit && len(items) > 0 && items[len(items)-1].kind == rxLit {
			items[len(items)-1].str += it.str
			continue
		}
		items = append(items, it)
	}
	p.items = items
	minLen := 0
	for _, it := range p.items {
		switch it.kind {
		case rxLit:
			minLen += len(it.str)
		case rxClass:
			minLen += it.min
		}
	}
	if minLen == 0 {
		return nil
	}
	p.first = -1
	for i, it := range p.items {
		if it.kind == rxLit || it.kind == rxClass {
			p.first = i
			break
		}
	}
	if p.first < 0 {
		return nil
	}
	// A leading repeat that can match nothing would match the empty string at
	// every byte, mid-rune included.
	if f := p.items[p.first]; f.kind == rxClass && f.min == 0 {
		return nil
	}
	// Each variable repeat shares no byte with what may follow it.
	for i, it := range p.items {
		if it.kind != rxClass || it.min == it.max {
			continue
		}
		for j := i + 1; j < len(p.items); j++ {
			nx := p.items[j]
			if nx.kind == rxLit {
				if it.set[nx.str[0]] {
					return nil
				}
				break
			}
			if nx.kind == rxClass {
				for b := 0; b < 256; b++ {
					if it.set[b] && nx.set[b] {
						return nil
					}
				}
				if nx.min > 0 {
					break
				}
			}
		}
	}
	return p
}

func (p *rxPlan) walk(re *syntax.Regexp, top bool) bool {
	switch re.Op {
	case syntax.OpLiteral:
		if re.Flags&syntax.FoldCase != 0 {
			return false
		}
		for _, r := range re.Rune {
			if r >= 0x80 {
				return false
			}
		}
		p.items = append(p.items, rxItem{kind: rxLit, str: string(re.Rune)})
	case syntax.OpCharClass:
		it, ok := classItem(re)
		if !ok {
			return false
		}
		it.min, it.max = 1, 1
		p.items = append(p.items, it)
	case syntax.OpConcat:
		for _, s := range re.Sub {
			if !p.walk(s, false) {
				return false
			}
		}
	case syntax.OpCapture:
		p.items = append(p.items, rxItem{kind: rxOpen, group: re.Cap})
		if re.Cap > p.groups {
			p.groups = re.Cap
		}
		if !p.walk(re.Sub[0], false) {
			return false
		}
		p.items = append(p.items, rxItem{kind: rxClose, group: re.Cap})
	case syntax.OpStar, syntax.OpPlus, syntax.OpQuest, syntax.OpRepeat:
		if re.Flags&syntax.NonGreedy != 0 {
			return false
		}
		sub := re.Sub[0]
		var it rxItem
		switch sub.Op {
		case syntax.OpCharClass:
			var ok bool
			if it, ok = classItem(sub); !ok {
				return false
			}
		case syntax.OpLiteral:
			if len(sub.Rune) != 1 || sub.Rune[0] >= 0x80 || sub.Flags&syntax.FoldCase != 0 {
				return false
			}
			it = rxItem{kind: rxClass}
			it.set[sub.Rune[0]] = true
		default:
			return false
		}
		switch re.Op {
		case syntax.OpStar:
			it.min, it.max = 0, -1
		case syntax.OpPlus:
			it.min, it.max = 1, -1
		case syntax.OpQuest:
			it.min, it.max = 0, 1
		default:
			it.min, it.max = re.Min, re.Max
			if re.Min < 0 || (re.Max >= 0 && re.Max < re.Min) {
				return false
			}
		}
		it.kind = rxClass
		p.items = append(p.items, it)
	case syntax.OpBeginText:
		if !top || len(p.items) != 0 || p.anchorStart {
			return false
		}
		p.anchorStart = true
	case syntax.OpEndText:
		p.items = append(p.items, rxItem{kind: rxEnd})
	default:
		return false
	}
	return true
}

func classItem(re *syntax.Regexp) (rxItem, bool) {
	it := rxItem{kind: rxClass}
	for i := 0; i+1 < len(re.Rune); i += 2 {
		lo, hi := re.Rune[i], re.Rune[i+1]
		if hi >= 0x80 {
			return it, false
		}
		for r := lo; r <= hi; r++ {
			it.set[r] = true
		}
	}
	return it, true
}

// matchAt tries the plan at i. caps (two per group, group 0 unused) is filled
// on success.
func (p *rxPlan) matchAt(s string, i int, caps []int) (int, bool) {
	pos := i
	for k := range p.items {
		it := &p.items[k]
		switch it.kind {
		case rxLit:
			if len(s)-pos < len(it.str) || s[pos:pos+len(it.str)] != it.str {
				return 0, false
			}
			pos += len(it.str)
		case rxClass:
			n := 0
			lim := len(s) - pos
			if it.max >= 0 && it.max < lim {
				lim = it.max
			}
			for n < lim && it.set[s[pos+n]] {
				n++
			}
			if n < it.min {
				return 0, false
			}
			pos += n
		case rxOpen:
			if caps != nil {
				caps[2*it.group] = pos
			}
		case rxClose:
			if caps != nil {
				caps[2*it.group+1] = pos
			}
		case rxEnd:
			if pos != len(s) {
				return 0, false
			}
		}
	}
	return pos, true
}

// find is the leftmost match starting at or after from: [start, end).
func (p *rxPlan) find(s string, from int, caps []int) (int, int, bool) {
	if p.anchorStart {
		if from != 0 {
			return 0, 0, false
		}
		end, ok := p.matchAt(s, 0, caps)
		return 0, end, ok
	}
	first := &p.items[p.first]
	i := from
	for i < len(s) {
		if first.kind == rxLit {
			j := strings.Index(s[i:], first.str)
			if j < 0 {
				return 0, 0, false
			}
			i += j
		} else {
			for i < len(s) && !first.set[s[i]] {
				i++
			}
			if i >= len(s) {
				return 0, 0, false
			}
		}
		if end, ok := p.matchAt(s, i, caps); ok {
			return i, end, true
		}
		if first.kind == rxClass && first.max < 0 {
			// every start inside this unbounded run fails the same way
			for i < len(s) && first.set[s[i]] {
				i++
			}
			continue
		}
		i++
	}
	return 0, 0, false
}

// ---- kernels ---------------------------------------------------------------

func init() {
	colKernels["regexp_replace"] = kernelRegexpReplace
	colKernels["regexp_extract"] = kernelRegexpExtract
	colKernels["regexp_count"] = kernelRegexpCount
	colKernels["regexp_like"] = kernelRegexpLike
	colKernels["rlike"] = kernelRegexpLike
	colKernels["regexp"] = kernelRegexpLike
}

// rxPrep is a column's pattern, compiled once.
type rxPrep struct {
	pattern string
	re      *regexp.Regexp
	plan    *rxPlan
	lit     string // the whole pattern, when it is a plain literal
	isLit   bool
	single  *[256]bool // the pattern is exactly one ASCII class: a match is one byte
}

func (k *kctx) rxPrep(argIdx int) (*rxPrep, bool) {
	pat, ok := k.litStr(argIdx)
	if !ok {
		return nil, false
	}
	re, err := compilePattern(pat)
	if err != nil {
		return nil, false // the per-cell function raises it
	}
	pr := &rxPrep{pattern: pat, re: re}
	if prefix, complete := re.LiteralPrefix(); complete && prefix != "" && prefix == pat {
		pr.lit, pr.isLit = prefix, true
		return pr, true
	}
	pr.plan = rxCompile(pat)
	if p := pr.plan; p != nil && len(p.items) == 1 && !p.anchorStart && p.items[0].kind == rxClass && p.items[0].min == 1 && p.items[0].max == 1 {
		pr.single = &p.items[0].set
	}
	return pr, true
}

func kernelRegexpReplace(k *kctx) (*frame.Column, bool, error) {
	text, ok := k.ownerText()
	if !ok || !k.literals() || len(k.args) != 2 || k.out.Kind != frame.KindString {
		return nil, false, nil
	}
	pr, ok := k.rxPrep(0)
	if !ok {
		return nil, false, nil
	}
	rep, ok := k.litStr(1)
	if !ok {
		return nil, false, nil
	}
	nulls := k.ownerNulls()
	plainRep := !strings.ContainsAny(rep, `\$`)
	out := newTextOut(k.n, 0)
	var onulls []uint64
	for i := 0; i < k.n; i++ {
		if bitSet(nulls, i) {
			setBit(&onulls, k.n, i)
			continue
		}
		s := text[i]
		switch {
		case pr.isLit && plainRep:
			if !strings.Contains(s, pr.lit) {
				out.text[i] = s
				continue
			}
			out.open(i)
			out.buf = appendReplaceAll(out.buf, s, pr.lit, rep)
			if !out.close(i) {
				return nil, false, nil
			}
		case pr.plan != nil && plainRep:
			st, en, found := pr.plan.find(s, 0, nil)
			if !found {
				out.text[i] = s
				continue
			}
			out.open(i)
			last := 0
			for found {
				out.buf = append(out.buf, s[last:st]...)
				out.buf = append(out.buf, rep...)
				last = en
				st, en, found = pr.plan.find(s, last, nil)
			}
			out.buf = append(out.buf, s[last:]...)
			if !out.close(i) {
				return nil, false, nil
			}
		default:
			r, err := javaReplaceAll(pr.re, pr.pattern, s, rep)
			if err != nil {
				return nil, false, err
			}
			out.text[i] = r
		}
	}
	return frame.AdoptText(k.out, out.finish(), onulls), true, nil
}

func appendReplaceAll(dst []byte, s, old, rep string) []byte {
	for {
		j := strings.Index(s, old)
		if j < 0 {
			return append(dst, s...)
		}
		dst = append(dst, s[:j]...)
		dst = append(dst, rep...)
		s = s[j+len(old):]
	}
}

func kernelRegexpExtract(k *kctx) (*frame.Column, bool, error) {
	text, ok := k.ownerText()
	if !ok || !k.literals() || len(k.args) < 1 || len(k.args) > 2 || k.out.Kind != frame.KindString {
		return nil, false, nil
	}
	pr, ok := k.rxPrep(0)
	if !ok {
		return nil, false, nil
	}
	idx := 1
	if len(k.args) > 1 {
		v, ok := k.litInt(1)
		if !ok {
			return nil, false, nil
		}
		idx = int(v)
	}
	if idx < 0 || idx > pr.re.NumSubexp() {
		return nil, false, nil // the per-cell function raises it
	}
	nulls := k.ownerNulls()
	out := make([]string, k.n)
	var onulls []uint64
	var caps []int
	if pr.plan != nil {
		caps = make([]int, 2*(pr.plan.groups+1))
	}
	for i := 0; i < k.n; i++ {
		if bitSet(nulls, i) {
			setBit(&onulls, k.n, i)
			continue
		}
		s := text[i]
		switch {
		case pr.isLit:
			if idx == 0 && strings.Contains(s, pr.lit) {
				out[i] = pr.lit
			}
		case pr.plan != nil:
			st, en, found := pr.plan.find(s, 0, caps)
			if !found {
				continue
			}
			if idx == 0 {
				out[i] = s[st:en]
			} else {
				out[i] = s[caps[2*idx]:caps[2*idx+1]]
			}
		default:
			m := pr.re.FindStringSubmatchIndex(s)
			if m == nil || m[2*idx] < 0 {
				continue
			}
			out[i] = s[m[2*idx]:m[2*idx+1]]
		}
	}
	return frame.AdoptText(k.out, out, onulls), true, nil
}

func kernelRegexpCount(k *kctx) (*frame.Column, bool, error) {
	text, ok := k.ownerText()
	if !ok || !k.literals() || len(k.args) != 1 || k.out.Kind != frame.KindInt {
		return nil, false, nil
	}
	pr, ok := k.rxPrep(0)
	if !ok {
		return nil, false, nil
	}
	nulls := k.ownerNulls()
	out := make([]int64, k.n)
	var onulls []uint64
	for i := 0; i < k.n; i++ {
		if bitSet(nulls, i) {
			setBit(&onulls, k.n, i)
			continue
		}
		s := text[i]
		switch {
		case pr.isLit:
			out[i] = int64(strings.Count(s, pr.lit))
		case pr.single != nil:
			n := 0
			for j := 0; j < len(s); j++ {
				if pr.single[s[j]] {
					n++
				}
			}
			out[i] = int64(n)
		case pr.plan != nil:
			n, from := 0, 0
			for {
				_, en, found := pr.plan.find(s, from, nil)
				if !found {
					break
				}
				n++
				from = en
			}
			out[i] = int64(n)
		default:
			out[i] = int64(javaMatchCount(pr.re, pr.pattern, s))
		}
	}
	return frame.AdoptFixed(k.out, out, onulls), true, nil
}

func kernelRegexpLike(k *kctx) (*frame.Column, bool, error) {
	text, ok := k.ownerText()
	if !ok || !k.literals() || len(k.args) != 1 || k.out.Kind != frame.KindBool {
		return nil, false, nil
	}
	pr, ok := k.rxPrep(0)
	if !ok {
		return nil, false, nil
	}
	nulls := k.ownerNulls()
	out := make([]int64, k.n)
	var onulls []uint64
	for i := 0; i < k.n; i++ {
		if bitSet(nulls, i) {
			setBit(&onulls, k.n, i)
			continue
		}
		s := text[i]
		var hit bool
		switch {
		case pr.isLit:
			hit = strings.Contains(s, pr.lit)
		case pr.plan != nil:
			_, _, hit = pr.plan.find(s, 0, nil)
		default:
			hit = pr.re.MatchString(s)
		}
		if hit {
			out[i] = 1
		}
	}
	return frame.AdoptFixed(k.out, out, onulls), true, nil
}
