package transforms

import (
	"math"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"strconv"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/frame"
)

func numFrame(r *rand.Rand, n int) (*frame.Frame, []frame.Field) {
	fields := []frame.Field{
		{Name: "x", Kind: frame.KindInt}, {Name: "y", Kind: frame.KindInt},
		{Name: "f", Kind: frame.KindFloat}, {Name: "g", Kind: frame.KindFloat},
		{Name: "b", Kind: frame.KindBool}, {Name: "s", Kind: frame.KindString},
		{Name: "t", Kind: frame.KindTimestamp},
	}
	fr := frame.New(fields)
	ints := []int64{0, 1, -1, 2, 7, -7, 20, 21, 63, 64, 1 << 53, 1<<53 + 1, math.MaxInt64, math.MinInt64, math.MinInt64 + 1, 100000, -50000}
	floats := []float64{0, math.Copysign(0, -1), 1, -1, 0.5, 2.5, -2.5, 2.675, 1e19, -1e19, 9.3e18, math.NaN(), math.Inf(1), math.Inf(-1), 1e-9, 123456.789, 0.05, 3}
	pickI := func() int64 {
		if r.Intn(3) == 0 {
			return ints[r.Intn(len(ints))]
		}
		return int64(r.Intn(200000)) - 100000
	}
	pickF := func() float64 {
		if r.Intn(3) == 0 {
			return floats[r.Intn(len(floats))]
		}
		return float64(r.Intn(1000000))/8 - 5000
	}
	for i := 0; i < n; i++ {
		row := []frame.Value{frame.Int(pickI()), frame.Int(pickI()), frame.Float(pickF()), frame.Float(pickF()),
			frame.Bool(r.Intn(2) == 0), frame.Str(strconv.Itoa(r.Intn(100000) - 20000)), frame.Time(time.UnixMicro(r.Int63n(4e15) - 1e15).UTC())}
		for c := range row {
			if r.Intn(8) == 0 {
				row[c] = frame.NullOf(fields[c].Kind)
			}
		}
		if i%13 == 0 && r.Intn(2) == 0 {
			row[5] = frame.Str([]string{"abc", " 12 ", "9999999999999999999", "1.5", "", "-0", "+7"}[r.Intn(7)])
		}
		_ = fr.Append(row)
	}
	return fr, fields
}

func TestKernelsMath(t *testing.T) {
	r := rand.New(rand.NewSource(33))
	f, fields := numFrame(r, 6000)
	// the owner is column 0 of the frame handed to compareCols; reorder by building views
	view := func(owner string) (*frame.Frame, []frame.Field) {
		idx := 0
		for i, fl := range fields {
			if fl.Name == owner {
				idx = i
			}
		}
		order := []int{idx}
		for i := range fields {
			if i != idx {
				order = append(order, i)
			}
		}
		fs := make([]frame.Field, len(order))
		for j, o := range order {
			fs[j] = fields[o]
		}
		g := frame.New(fs)
		for i := 0; i < f.NumRows(); i++ {
			row := make([]frame.Value, len(order))
			for j, o := range order {
				row[j] = f.At(i, o)
			}
			_ = g.Append(row)
		}
		return g, fs
	}
	col := func(n string) Arg { return Arg{Kind: ArgColumn, Value: n} }
	for _, owner := range []string{"x", "f"} {
		g, fs := view(owner)
		for _, fn := range []string{"acos", "asin", "atan", "cbrt", "cos", "sin", "tan", "tanh", "exp", "degrees", "radians", "rint", "ln", "log10", "log2", "log1p", "sqrt", "signum", "sign", "ceil", "floor", "round", "bround", "nullifzero", "zeroifnull", "isnull", "isnotnull"} {
			lbl := fn + " " + owner
			if (fn == "round" || fn == "bround") && owner == "x" {
				lbl = lbl + ""
			}
			compareCols(t, lbl, fn, nil, g, fs...)
		}
		for _, sc := range []int{0, 1, 2, 5, 17, -1, -2} {
			sfx := ""
			if sc < 0 && owner == "x" {
				sfx = " fallback"
			}
			compareCols(t, "round scale"+sfx, "round", lit1(sc), g, fs...)
			compareCols(t, "bround scale"+sfx, "bround", lit1(sc), g, fs...)
		}
		other := "y"
		if owner == "f" {
			other = "g"
		}
		for _, fn := range []string{"atan2", "hypot", "pow", "power", "try_divide"} {
			compareCols(t, fn+" col "+owner, fn, []Arg{col(other)}, g, fs...)
			compareCols(t, fn+" col other kind "+owner, fn, []Arg{col("g")}, g, fs...)
			compareCols(t, fn+" lit "+owner, fn, lit1(2), g, fs...)
			compareCols(t, fn+" litf "+owner, fn, lit1(0.5), g, fs...)
			compareCols(t, fn+" zero "+owner, fn, lit1(0), g, fs...)
		}
		for _, fn := range []string{"greatest", "least"} {
			compareCols(t, fn+" "+owner, fn, []Arg{col(other)}, g, fs...)
			if owner == "x" { // a mixed row of all-Int survivors answers Int per cell and the column's Double either way
				compareCols(t, fn+" 3 "+owner, fn, []Arg{col(other), col("y")}, g, fs...)
			}
			if owner == "x" {
				compareCols(t, fn+" lit "+owner, fn, lit1(3), g, fs...)
			} else {
				compareCols(t, fn+" lit "+owner, fn, lit1(3.0), g, fs...)
			}
		}
		var nine, zero any = 9, 0
		if owner == "f" {
			nine, zero = 9.5, 0.0
		}
		compareCols(t, "coalesce "+owner, "coalesce", lit1(zero), g, fs...)
		compareCols(t, "nvl "+owner, "nvl", lit1(nine), g, fs...)
		compareCols(t, "ifnull "+owner, "ifnull", lit1(nine), g, fs...)
		compareCols(t, "nvl2 "+owner, "nvl2", lit1("has", "none"), g, fs...)
		compareCols(t, "nvl2 int "+owner, "nvl2", lit1(1, 2), g, fs...)
	}
	g, fs := view("x")
	for _, n := range []int{7, -7, 1, -1, 3, 1000000007, math.MinInt64, math.MaxInt64, 0} {
		lbl := "mod"
		if n == 0 {
			lbl += " fallback"
		}
		compareCols(t, lbl, "mod", lit1(n), g, fs...)
		compareCols(t, lbl, "pmod", lit1(n), g, fs...)
		compareCols(t, lbl, "div", lit1(n), g, fs...)
	}
	for _, n := range []int{0, 1, 2, 31, 63, 64, 70, -1} {
		for _, fn := range []string{"shiftleft", "shiftright", "shiftrightunsigned"} {
			compareCols(t, fn, fn, lit1(n), g, fs...)
		}
	}
	for _, fn := range []string{"bit_count", "factorial", "bin"} {
		compareCols(t, fn, fn, nil, g, fs...)
	}
	// if over a bool owner
	gb, fb := view("b")
	compareCols(t, "if", "if", lit1("vip", "std"), gb, fb...)
	compareCols(t, "if int", "if", lit1(1, 2), gb, fb...)
	compareCols(t, "isnull b", "isnull", nil, gb, fb...)
	// nullif over strings
	gs, fss := view("s")
	for _, v := range []string{"5", "-1", "abc", ""} {
		compareCols(t, "nullif", "nullif", lit1(v), gs, fss...)
	}
	compareCols(t, "coalesce s", "coalesce", lit1("zz"), gs, fss...)
	compareCols(t, "nvl2 s", "nvl2", lit1("a", "b"), gs, fss...)
	// casts
	for _, owner := range []string{"x", "f", "b", "s", "t"} {
		gg, ff := view(owner)
		for _, ty := range []string{"string", "double", "bigint", "int", "smallint", "tinyint", "boolean", "date", "float", "long"} {
			for _, fn := range []string{"cast", "try_cast"} {
				lbl := fn + " " + owner + " " + ty
				compareCols(t, lbl+" fallback", fn, lit1(ty), gg, ff...)
			}
		}
	}
}
