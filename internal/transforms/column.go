package transforms

import (
	"strings"

	"github.com/xogtatech/snook-etl/internal/frame"
)

// ApplyColumn evaluates a call over a whole column at once, for the functions
// that have a column form, and reports false for the ones that do not so the
// caller takes the per-cell path.
//
// The per-cell Apply builds a Value per cell, resolves the arguments per
// cell and dispatches through the registry per cell. For the functions a
// daily pipeline leans on — case and whitespace on strings, sign and absolute
// value on numbers — none of that is needed: the answer is one loop over the
// column's own array into a new one, nulls carried by the bitmap. Profiled
// through the runner, the per-cell path was half the cost of a block that
// transformed three columns.
//
// Only calls without arguments qualify here, and only over a uniform column
// of the kind the function expects; anything else is the general path's.
func ApplyColumn(call Call, src *frame.Column, out frame.Field) (*frame.Column, bool) {
	if len(call.Args) != 0 || !src.Uniform() {
		return nil, false
	}
	n := src.Len()
	null := func(i int) bool { return src.IsNull(i) }
	if !hasNulls(src) {
		null = nil
	}
	d := src.Data()
	switch call.Fn {
	case "upper", "lower", "trim":
		if src.Kind() != frame.KindString || len(d.Text) != n {
			return nil, false
		}
		var fn func(string) string
		switch call.Fn {
		case "upper":
			fn = strings.ToUpper
		case "lower":
			fn = strings.ToLower
		default:
			fn = strings.TrimSpace
		}
		vals := make([]string, n)
		for i, s := range d.Text {
			if null == nil || !null(i) {
				vals[i] = fn(s)
			}
		}
		c := frame.NewColumnFor(out, n)
		c.AppendText(vals, null)
		return c, true
	case "abs", "negative", "positive":
		if len(d.Fixed) != n {
			return nil, false
		}
		var ints func(int64) int64
		var floats func(float64) float64
		switch call.Fn {
		case "abs":
			ints = func(i int64) int64 {
				if i < 0 {
					return -i
				}
				return i
			}
			floats = func(f float64) float64 {
				if f < 0 {
					return -f
				}
				return f
			}
		case "negative":
			ints = func(i int64) int64 { return -i }
			floats = func(f float64) float64 { return -f }
		default:
			ints = func(i int64) int64 { return i }
			floats = func(f float64) float64 { return f }
		}
		vals := make([]int64, n)
		switch src.Kind() {
		case frame.KindInt, frame.KindDecimal:
			if out.Kind != src.Kind() {
				return nil, false
			}
			for i, v := range d.Fixed {
				vals[i] = ints(v)
			}
		case frame.KindFloat:
			if out.Kind != frame.KindFloat {
				return nil, false
			}
			for i, v := range d.Fixed {
				vals[i] = frame.PackFloat(floats(frame.UnpackFloat(v)))
			}
		default:
			return nil, false
		}
		c := frame.NewColumnFor(out, n)
		c.AppendFixed(vals, null)
		return c, true
	}
	return nil, false
}

func hasNulls(c *frame.Column) bool {
	for i := 0; i < c.Len(); i++ {
		if c.IsNull(i) {
			return true
		}
	}
	return false
}
