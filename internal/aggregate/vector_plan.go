package aggregate

import (
	"fmt"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// fixedKind is a kind whose cells are one packed int64.
func fixedKind(k frame.Kind) bool {
	switch k {
	case frame.KindInt, frame.KindFloat, frame.KindBool, frame.KindDate, frame.KindTimestamp, frame.KindDecimal:
		return true
	}
	return false
}

func numericKind(k frame.Kind) bool { return k == frame.KindInt || k == frame.KindFloat }

// extSpec says whether vector_ext.go can answer a spec that vectorSpec did
// not take, given its own column and the columns its arguments name. Anything
// it refuses stays on the row path, which answers every spec.
func extSpec(f *frame.Frame, s Spec, own int, extra []int) bool {
	if len(s.WithinGroup) > 0 {
		return false
	}
	c := f.Col(own)
	if !c.Uniform() {
		return false
	}
	k := c.Kind()
	for _, e := range extra {
		if !f.Col(e).Uniform() {
			return false
		}
	}
	// A date's DISTINCT identity is its rendered day, which is its stored
	// microseconds only for a midnight; leave dates to the row path there.
	identity := (fixedKind(k) && k != frame.KindDate) || k == frame.KindString
	if s.Distinct {
		if len(s.Args) > 0 {
			return false // count(DISTINCT a, b)
		}
		switch s.Fn {
		case "count", "approx_count_distinct":
			return identity
		case "sum", "avg", "try_sum", "try_avg":
			return numericKind(k)
		}
		return false
	}
	switch s.Fn {
	case "min", "max":
		return len(s.Args) == 0 && (k == frame.KindString || k == frame.KindDate || k == frame.KindTimestamp)
	case "stddev", "stddev_samp", "stddev_pop", "variance", "var_samp", "var_pop", "skewness", "kurtosis":
		return len(s.Args) == 0 && numericKind(k)
	case "corr", "covar_pop", "covar_samp":
		return len(extra) == 1 && numericKind(k) && numericKind(f.Col(extra[0]).Kind())
	case "bool_and", "bool_or", "every", "any":
		return len(s.Args) == 0 && k == frame.KindBool
	case "any_value", "first", "last":
		return len(extra) == 0 && (fixedKind(k) || k == frame.KindString)
	case "max_by", "min_by":
		if len(extra) != 1 {
			return false
		}
		switch f.Col(extra[0]).Kind() {
		case frame.KindInt, frame.KindFloat, frame.KindDate, frame.KindTimestamp:
		default:
			return false
		}
		return fixedKind(k) || k == frame.KindString
	case "median":
		return len(s.Args) == 0 && k == frame.KindFloat
	case "percentile_approx":
		return numericKind(k) && len(extra) == 0
	case "approx_count_distinct":
		return len(s.Args) == 0 && identity
	case "collect_list":
		return len(s.Args) == 0 && (fixedKind(k) || k == frame.KindString)
	case "collect_set":
		return len(s.Args) == 0 && identity
	case "listagg":
		return len(extra) == 0 && (k == frame.KindString || k == frame.KindInt || k == frame.KindBool)
	}
	return false
}

// slotInfo is one distinct input column of the plan and what is read of it.
type slotInfo struct {
	frameCol  int
	needFixed bool
	needText  bool
}

// vecPlan is what the specs ask of each input column. Aggregates that read one
// column and merge exactly are folded into one fused accumulator over it:
// count, sum, avg, min and max of the same column are one loop that reads the
// column once and keeps a count, a sum and a pair of extremes, not five loops
// that each re-read it and each recount the nulls. The others become
// extended accumulators (vector_ext.go), those of one column sharing one.
type vecPlan struct {
	slots []slotInfo
	accs  []accShape
	exts  []extPlan
	specs []specRef
	// dealt are the distinct counts the streaming path takes out of the
	// shards and deals on every core (distinctDealt); set by bucketedDistinct.
	dealt []dealtSpec
}

// dealtSpec is one such distinct count: the extended accumulator it stands in
// for, the slot it counts, and the value's kind.
type dealtSpec struct {
	ext   int
	slot  int
	text  bool
	float bool
}

// accShape is one column's fused accumulator template: which slot, its kind,
// and which arrays it keeps. The count is always kept.
type accShape struct {
	col    int // slot
	kind   frame.Kind
	sum    bool
	minmax bool
	// countIf is its own accumulator, over a boolean column: it tallies the
	// true values and nothing else.
	countIf bool
}

// specRef says which accumulator answers a spec, and with which function.
// acc is the fused accumulator's index, or -1 when ext's sub-aggregate sub
// answers.
type specRef struct {
	acc      int
	ext, sub int
	fn       string
}

// gsub describes one aggregate answered from a group's gathered run.
type gsub struct {
	fn    string
	float bool
	int_  bool
	text  bool
	kind  frame.Kind
	pct   float64
	rel   float64
	delim string
	set   bool
	dist  bool
}

func (g gsub) make() gatherer {
	switch g.fn {
	case "median", "percentile_approx":
		return &sketch{median: g.fn == "median", int_: g.int_, pct: g.pct, rel: g.rel}
	case "collect_list", "collect_set":
		return &collector{set: g.set, float: g.float, text_: g.text}
	case "listagg":
		return &listaggOf{kind: g.kind, delim: g.delim}
	case "sum", "avg", "try_sum", "try_avg":
		return &sumDistinct{fn: g.fn, float: g.float}
	}
	return &countDistinct{float: g.float}
}

type momDesc struct {
	slot      int
	float, hi bool
	fns       []string
}
type covDesc struct {
	sx, sy int
	fx, fy bool
	fns    []string
}
type gatherDesc struct {
	slot int
	text bool
	subs []gsub
}

func planVector(f *frame.Frame, specs []Spec, specIdx []int, extra [][]int) *vecPlan {
	pl := &vecPlan{}
	slotOf := map[int]int{}
	slot := func(fc int) int {
		s, ok := slotOf[fc]
		if !ok {
			s = len(pl.slots)
			slotOf[fc] = s
			pl.slots = append(pl.slots, slotInfo{frameCol: fc})
		}
		return s
	}
	kindOf := func(fc int) frame.Kind { return f.Col(fc).Kind() }
	byCol := map[int]int{}
	extOf := map[string]int{}
	descs := map[string]any{}
	addExt := func(key string, mk func() (any, func() extAcc)) (idx int, desc any) {
		if i, ok := extOf[key]; ok {
			return i, descs[key]
		}
		d, build := mk()
		idx = len(pl.exts)
		extOf[key] = idx
		descs[key] = d
		pl.exts = append(pl.exts, extPlan{build: func(int) extAcc { return build() }})
		return idx, d
	}
	// gather's build needs the partition's row count, so it has its own entry.
	for i, sp := range specs {
		own := specIdx[i]
		if vectorSpec(sp, f.Col(own)) {
			// count_if reads a boolean column differently from count, so it gets
			// an accumulator of its own even when another spec reads the column.
			key := own
			if sp.Fn == "count_if" {
				key = -1 - key
			}
			a, ok := byCol[key]
			if !ok {
				a = len(pl.accs)
				byCol[key] = a
				pl.accs = append(pl.accs, accShape{col: slot(own), kind: kindOf(own), countIf: sp.Fn == "count_if"})
			}
			switch sp.Fn {
			case "sum", "avg", "try_sum", "try_avg":
				pl.accs[a].sum = true
			case "min", "max":
				pl.accs[a].minmax = true
			}
			pl.specs = append(pl.specs, specRef{acc: a, ext: -1, fn: sp.Fn})
			continue
		}
		k := kindOf(own)
		sl := slot(own)
		ref := specRef{acc: -1, fn: sp.Fn}
		isFloat := k == frame.KindFloat
		switch {
		case !sp.Distinct && isMomentFn(sp.Fn):
			idx, d := addExt(fmt.Sprintf("mom:%d", sl), func() (any, func() extAcc) {
				d := &momDesc{slot: sl, float: isFloat}
				return d, func() extAcc { return &momentAcc{slot: d.slot, float: d.float, hi: d.hi, fns: d.fns} }
			})
			md := d.(*momDesc)
			md.fns = append(md.fns, sp.Fn)
			md.hi = md.hi || sp.Fn == "skewness" || sp.Fn == "kurtosis"
			ref.ext, ref.sub = idx, len(md.fns)-1
			pl.slots[sl].needFixed = true

		case sp.Fn == "corr" || sp.Fn == "covar_pop" || sp.Fn == "covar_samp":
			sy := slot(extra[i][0])
			idx, d := addExt(fmt.Sprintf("cov:%d:%d", sl, sy), func() (any, func() extAcc) {
				d := &covDesc{sx: sl, sy: sy, fx: isFloat, fy: kindOf(extra[i][0]) == frame.KindFloat}
				return d, func() extAcc { return &covAcc{sx: d.sx, sy: d.sy, fx: d.fx, fy: d.fy, fns: d.fns} }
			})
			cd := d.(*covDesc)
			cd.fns = append(cd.fns, sp.Fn)
			ref.ext, ref.sub = idx, len(cd.fns)-1
			pl.slots[sl].needFixed, pl.slots[sy].needFixed = true, true

		case sp.Fn == "min" || sp.Fn == "max":
			text := k == frame.KindString
			idx, d := addExt(fmt.Sprintf("extreme:%d", sl), func() (any, func() extAcc) {
				d := &[]string{}
				return d, func() extAcc { return &extremeAcc{slot: sl, text_: text, fns: *d} }
			})
			fns := d.(*[]string)
			*fns = append(*fns, sp.Fn)
			ref.ext, ref.sub = idx, len(*fns)-1
			pl.slots[sl].needFixed, pl.slots[sl].needText = !text, text

		case sp.Fn == "bool_and" || sp.Fn == "bool_or" || sp.Fn == "every" || sp.Fn == "any":
			idx, d := addExt(fmt.Sprintf("bool:%d", sl), func() (any, func() extAcc) {
				d := &[]string{}
				return d, func() extAcc { return &boolAcc{slot: sl, fns: *d} }
			})
			fns := d.(*[]string)
			*fns = append(*fns, sp.Fn)
			ref.ext, ref.sub = idx, len(*fns)-1
			pl.slots[sl].needFixed = true

		case sp.Fn == "any_value" || sp.Fn == "first" || sp.Fn == "last":
			ignore := false
			if len(sp.Args) > 0 {
				ignore, _ = sp.Args[0].Value.(bool)
			}
			last := sp.Fn == "last"
			text := k == frame.KindString
			idx, _ := addExt(fmt.Sprintf("first:%d:%v:%v", sl, last, ignore), func() (any, func() extAcc) {
				return nil, func() extAcc {
					return &firstAcc{slot: sl, text_: text, last: last, ignoreNulls: ignore}
				}
			})
			ref.ext = idx
			pl.slots[sl].needFixed, pl.slots[sl].needText = !text, text

		case sp.Fn == "max_by" || sp.Fn == "min_by":
			os := slot(extra[i][0])
			ok := kindOf(extra[i][0])
			text := k == frame.KindString
			isMax := sp.Fn == "max_by"
			idx, _ := addExt(fmt.Sprintf("by:%d:%d:%v", sl, os, isMax), func() (any, func() extAcc) {
				return nil, func() extAcc {
					return &byAcc{val: sl, ord: os, text_: text, float: ok == frame.KindFloat, max: isMax}
				}
			})
			ref.ext = idx
			pl.slots[sl].needFixed, pl.slots[sl].needText = pl.slots[sl].needFixed || !text, pl.slots[sl].needText || text
			pl.slots[os].needFixed = true

		default:
			g := gsub{fn: sp.Fn, float: isFloat, int_: k == frame.KindInt, text: k == frame.KindString, kind: k}
			switch sp.Fn {
			case "percentile_approx":
				pct, acc, _ := percentileArgs(sp)
				g.pct, g.rel = pct, 1/acc
			case "listagg":
				if len(sp.Args) > 0 {
					g.delim, _ = sp.Args[0].Value.(string)
				}
			case "collect_set":
				g.set = true
			}
			text := k == frame.KindString
			idx, d := addExt(fmt.Sprintf("g:%d", sl), func() (any, func() extAcc) {
				d := &gatherDesc{slot: sl, text: text}
				return d, nil
			})
			gd := d.(*gatherDesc)
			gd.subs = append(gd.subs, g)
			ref.ext, ref.sub = idx, len(gd.subs)-1
			pl.exts[idx].gather = gd
			pl.slots[sl].needFixed, pl.slots[sl].needText = pl.slots[sl].needFixed || !text, pl.slots[sl].needText || text
		}
		pl.specs = append(pl.specs, ref)
	}
	for _, a := range pl.accs {
		if a.sum || a.minmax || a.countIf {
			pl.slots[a.col].needFixed = true
		}
	}
	return pl
}

func isMomentFn(fn string) bool {
	switch fn {
	case "stddev", "stddev_samp", "stddev_pop", "variance", "var_samp", "var_pop", "skewness", "kurtosis":
		return true
	}
	return false
}

// extPlan builds one accumulator per partition. A gathering one is built from
// its descriptor, which collects sub-aggregates as the specs are planned, so
// it is read at build time.
type extPlan struct {
	build  func(rows int) extAcc
	gather *gatherDesc
}

func (e extPlan) make(rows int) extAcc {
	if e.gather != nil {
		a := &gatherAcc{slot: e.gather.slot, text_: e.gather.text, want: rows}
		for _, s := range e.gather.subs {
			a.subs = append(a.subs, s.make())
		}
		return a
	}
	return e.build(rows)
}
