package transforms

import (
	"math"
	"math/bits"
	"strconv"

	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// Numeric, conditional and cast column kernels over typed storage. Integer
// and double columns are []int64 (a double's bits); a cell whose answer is an
// error or an edge the closed form does not cover (MinInt64, an overflow) is
// asked of the per-cell function.

// numCol is an Int or Float operand: a uniform column or a literal.
type numCol struct {
	vals    []int64
	nulls   []uint64
	isFloat bool
	lit     bool
	litI    int64
	litF    float64
}

func (c *numCol) f(i int) float64 {
	switch {
	case c.lit:
		return c.litF
	case c.isFloat:
		return frame.UnpackFloat(c.vals[i])
	}
	return float64(c.vals[i])
}

func (c *numCol) i(i int) int64 {
	if c.lit {
		return c.litI
	}
	return c.vals[i]
}

// numArg is argument i (argument -1 is the owner) as an Int or Float operand.
func (k *kctx) numArg(i int) (*numCol, bool) {
	if i < 0 {
		for _, kd := range []frame.Kind{frame.KindInt, frame.KindFloat} {
			if v, ok := k.ownerFixed(kd); ok {
				return &numCol{vals: v, nulls: k.ownerNulls(), isFloat: kd == frame.KindFloat}, true
			}
		}
		return nil, false
	}
	if i >= len(k.args) {
		return nil, false
	}
	if k.cols[i] != nil {
		for _, kd := range []frame.Kind{frame.KindInt, frame.KindFloat} {
			if v, nl, ok := k.argFixed(i, kd); ok {
				return &numCol{vals: v, nulls: nl, isFloat: kd == frame.KindFloat}, true
			}
		}
		return nil, false
	}
	v := k.args[i].asValue()
	switch {
	case v.Null:
		return nil, false
	case v.Kind == frame.KindInt:
		return &numCol{lit: true, litI: v.I, litF: float64(v.I)}, true
	case v.Kind == frame.KindFloat:
		return &numCol{lit: true, isFloat: true, litF: v.F}, true
	}
	return nil, false
}

// fixedOut finishes an int-packed output.
func (k *kctx) fixedOut(out []int64, nulls []uint64) (*frame.Column, bool, error) {
	return frame.AdoptFixed(k.out, out, nulls), true, nil
}

// slowFixed answers cell i through the per-cell function into a fixed output.
func (k *kctx) slowFixed(i int, args *[]resolved, out []int64, onulls *[]uint64) (bool, error) {
	if *args == nil {
		*args = append([]resolved(nil), k.args...)
	}
	v, null, err := k.slow(i, *args, nil)
	if err != nil {
		return false, err
	}
	if null || v.Null {
		setBit(onulls, k.n, i)
		return true, nil
	}
	cv, ok := coerce(v, k.out)
	if !ok || cv.Kind != k.out.Kind || cv.Wide() {
		// A wide decimal does not fit the one-word output: the kernel steps
		// aside and the cell-at-a-time builder, which keeps both words,
		// answers the column.
		return false, nil
	}
	out[i] = frame.Pack(cv)
	return true, nil
}

func (k *kctx) pf(x float64) int64 { return frame.PackFloat(x) }

func init() {
	for name, f := range map[string]func(float64) float64{
		"acos": math.Acos, "acosh": math.Acosh, "asin": math.Asin,
		"asinh": math.Asinh, "atan": math.Atan, "atanh": math.Atanh,
		"cbrt": math.Cbrt, "cos": math.Cos, "cosh": math.Cosh,
		"sin": math.Sin, "sinh": math.Sinh, "tan": math.Tan, "tanh": math.Tanh,
		"exp": math.Exp, "expm1": math.Expm1, "rint": math.RoundToEven,
		"degrees": func(x float64) float64 { return x * 180 / math.Pi },
		"radians": func(x float64) float64 { return x * math.Pi / 180 },
		"cot":     func(x float64) float64 { return 1 / math.Tan(x) },
		"sec":     func(x float64) float64 { return 1 / math.Cos(x) },
		"csc":     func(x float64) float64 { return 1 / math.Sin(x) },
	} {
		colKernels[name] = unaryFloat(f, false)
	}
	for name, f := range map[string]func(float64) float64{
		"ln": math.Log, "log10": math.Log10, "log2": math.Log2, "log1p": math.Log1p,
	} {
		colKernels[name] = unaryFloat(f, true)
	}
	colKernels["sqrt"] = unaryFloat(math.Sqrt, false)
	colKernels["signum"] = kernelSignum
	colKernels["sign"] = kernelSignum
	colKernels["round"] = func(k *kctx) (*frame.Column, bool, error) { return kernelRound(k, decimal.HalfUp) }
	colKernels["bround"] = func(k *kctx) (*frame.Column, bool, error) { return kernelRound(k, decimal.HalfEven) }
	colKernels["ceil"] = func(k *kctx) (*frame.Column, bool, error) { return kernelFloorCeil(k, true) }
	colKernels["ceiling"] = colKernels["ceil"]
	colKernels["floor"] = func(k *kctx) (*frame.Column, bool, error) { return kernelFloorCeil(k, false) }
	colKernels["mod"] = func(k *kctx) (*frame.Column, bool, error) { return kernelIntMod(k, false) }
	colKernels["pmod"] = func(k *kctx) (*frame.Column, bool, error) { return kernelIntMod(k, true) }
	colKernels["div"] = kernelIntDiv
	colKernels["shiftleft"] = func(k *kctx) (*frame.Column, bool, error) {
		return kernelShift(k, func(a, b int64) int64 { return a << uint(b&63) })
	}
	colKernels["shiftright"] = func(k *kctx) (*frame.Column, bool, error) {
		return kernelShift(k, func(a, b int64) int64 { return a >> uint(b&63) })
	}
	colKernels["shiftrightunsigned"] = func(k *kctx) (*frame.Column, bool, error) {
		return kernelShift(k, func(a, b int64) int64 { return int64(uint64(a) >> uint(b&63)) }) // #nosec G115 -- shiftrightunsigned is a logical shift: the long's 64-bit pattern shifted, then read back as a long
	}
	colKernels["bit_count"] = func(k *kctx) (*frame.Column, bool, error) {
		return kernelIntUnary(k, func(x int64) (int64, bool) {
			return int64(bits.OnesCount64(uint64(int64(float64(x))))), true // #nosec G115 -- bit_count counts the set bits of the long's two's-complement pattern, as Spark does
		})
	}
	colKernels["factorial"] = func(k *kctx) (*frame.Column, bool, error) {
		return kernelIntUnary(k, func(x int64) (int64, bool) {
			n := int64(float64(x))
			if n < 0 || n > 20 {
				return 0, false // null
			}
			r := int64(1)
			for i := int64(2); i <= n; i++ {
				r *= i
			}
			return r, true
		})
	}
	colKernels["bin"] = kernelBin
	bin2 := func(f func(a, b float64) float64) func(*kctx) (*frame.Column, bool, error) {
		return func(k *kctx) (*frame.Column, bool, error) { return kernelBinaryFloat(k, f) }
	}
	colKernels["atan2"] = bin2(math.Atan2)
	colKernels["hypot"] = bin2(math.Hypot)
	colKernels["pow"] = bin2(math.Pow)
	colKernels["power"] = bin2(math.Pow)
	colKernels["try_divide"] = kernelTryDivide
	colKernels["greatest"] = func(k *kctx) (*frame.Column, bool, error) { return kernelExtreme(k, true) }
	colKernels["least"] = func(k *kctx) (*frame.Column, bool, error) { return kernelExtreme(k, false) }

	colKernels["isnull"] = func(k *kctx) (*frame.Column, bool, error) { return kernelIsNull(k, true) }
	colKernels["isnotnull"] = func(k *kctx) (*frame.Column, bool, error) { return kernelIsNull(k, false) }
	colKernels["coalesce"] = kernelCoalesce
	colKernels["nvl"] = kernelCoalesce
	colKernels["ifnull"] = kernelCoalesce
	colKernels["nullif"] = kernelNullIf
	colKernels["nvl2"] = kernelNvl2
	colKernels["if"] = kernelIf
	colKernels["nullifzero"] = kernelNullIfZero
	colKernels["zeroifnull"] = kernelZeroIfNull
	colKernels["cast"] = func(k *kctx) (*frame.Column, bool, error) { return kernelCast(k) }
	// The named casts (spark_cast.go: date(x) is cast(x as date), and so on)
	// take the same kernel with the target fixed. Measured on aggregate_wide
	// (5M rows): date(updated_at) through the row path was 350 ms of CPU per
	// run, a quarter of the shape's projection.
	for _, nc := range [][2]string{{"date", "date"}, {"timestamp", "timestamp"}, {"string", "string"}, {"boolean", "boolean"}, {"double", "double"}, {"float", "double"}} {
		t, ok := parseCastTarget(nc[1])
		if !ok {
			continue
		}
		colKernels[nc[0]] = func(k *kctx) (*frame.Column, bool, error) {
			if len(k.args) != 0 {
				return nil, false, nil
			}
			return kernelCastTo(k, t)
		}
	}
	prev := colKernels["try_cast"]
	colKernels["try_cast"] = func(k *kctx) (*frame.Column, bool, error) {
		if col, ok, err := prev(k); ok || err != nil {
			return col, ok, err
		}
		return kernelCast(k)
	}
}

func unaryFloat(f func(float64) float64, nullOnBad bool) func(*kctx) (*frame.Column, bool, error) {
	return func(k *kctx) (*frame.Column, bool, error) {
		in, ok := k.numArg(-1)
		if !ok || len(k.args) != 0 || k.out.Kind != frame.KindFloat {
			return nil, false, nil
		}
		out := make([]int64, k.n)
		var onulls []uint64
		for i := 0; i < k.n; i++ {
			if bitSet(in.nulls, i) {
				setBit(&onulls, k.n, i)
				continue
			}
			r := f(in.f(i))
			if nullOnBad && (math.IsNaN(r) || math.IsInf(r, 0)) {
				setBit(&onulls, k.n, i)
				continue
			}
			out[i] = frame.PackFloat(r)
		}
		return k.fixedOut(out, onulls)
	}
}

func kernelSignum(k *kctx) (*frame.Column, bool, error) {
	in, ok := k.numArg(-1)
	if !ok || len(k.args) != 0 || k.out.Kind != frame.KindFloat {
		return nil, false, nil
	}
	out := make([]int64, k.n)
	var onulls []uint64
	for i := 0; i < k.n; i++ {
		if bitSet(in.nulls, i) {
			setBit(&onulls, k.n, i)
			continue
		}
		x := in.f(i)
		switch {
		case math.IsNaN(x):
			out[i] = frame.PackFloat(x)
		case x > 0:
			out[i] = frame.PackFloat(1)
		case x < 0:
			out[i] = frame.PackFloat(-1)
		}
	}
	return k.fixedOut(out, onulls)
}

func kernelRound(k *kctx, mode decimal.Rounding) (*frame.Column, bool, error) {
	in, ok := k.numArg(-1)
	if !ok || !k.literals() || len(k.args) > 1 {
		return nil, false, nil
	}
	scale := int64(0)
	if len(k.args) == 1 {
		if scale, ok = k.litInt(0); !ok {
			return nil, false, nil
		}
	}
	if scale < math.MinInt32 || scale > math.MaxInt32 {
		return nil, false, nil // the per-cell function refuses a scale outside INT
	}
	if (in.isFloat && k.out.Kind != frame.KindFloat) || (!in.isFloat && (k.out.Kind != frame.KindInt || scale < 0)) {
		return nil, false, nil
	}
	if in.isFloat && (scale < -300 || scale > 300) {
		return nil, false, nil
	}
	out := make([]int64, k.n)
	var onulls []uint64
	for i := 0; i < k.n; i++ {
		if bitSet(in.nulls, i) {
			setBit(&onulls, k.n, i)
			continue
		}
		if in.isFloat {
			out[i] = frame.PackFloat(roundFloat(in.f(i), int(scale), mode))
		} else {
			out[i] = in.vals[i]
		}
	}
	return k.fixedOut(out, onulls)
}

func kernelFloorCeil(k *kctx, up bool) (*frame.Column, bool, error) {
	in, ok := k.numArg(-1)
	if !ok || len(k.args) != 0 || k.out.Kind != frame.KindInt {
		return nil, false, nil
	}
	out := make([]int64, k.n)
	var onulls []uint64
	for i := 0; i < k.n; i++ {
		if bitSet(in.nulls, i) {
			setBit(&onulls, k.n, i)
			continue
		}
		if !in.isFloat {
			out[i] = in.vals[i]
			continue
		}
		f := in.f(i)
		switch {
		case math.IsNaN(f):
			continue
		case up:
			f = math.Ceil(f)
		default:
			f = math.Floor(f)
		}
		switch {
		case f >= math.MaxInt64:
			out[i] = math.MaxInt64
		case f <= math.MinInt64:
			out[i] = math.MinInt64
		default:
			out[i] = int64(f)
		}
	}
	return k.fixedOut(out, onulls)
}

func kernelIntMod(k *kctx, positive bool) (*frame.Column, bool, error) {
	in, ok := k.ownerFixed(frame.KindInt)
	n, ok2 := k.litInt(0)
	if !ok || !ok2 || n == 0 || len(k.args) != 1 || !k.literals() || k.out.Kind != frame.KindInt {
		return nil, false, nil
	}
	nulls := k.ownerNulls()
	out := make([]int64, k.n)
	var onulls []uint64
	var args []resolved
	rem := func(a, n int64) int64 {
		if n == -1 {
			return 0
		}
		return a % n
	}
	for i := 0; i < k.n; i++ {
		if bitSet(nulls, i) {
			setBit(&onulls, k.n, i)
			continue
		}
		r := rem(in[i], n)
		if positive && r < 0 {
			sum := r + n
			if n < 0 && sum > r { // wrapped
				if ok, err := k.slowFixed(i, &args, out, &onulls); err != nil || !ok {
					return nil, false, err
				}
				continue
			}
			r = rem(sum, n)
		}
		out[i] = r
	}
	return k.fixedOut(out, onulls)
}

func kernelIntDiv(k *kctx) (*frame.Column, bool, error) {
	in, ok := k.ownerFixed(frame.KindInt)
	n, ok2 := k.litInt(0)
	if !ok || !ok2 || n == 0 || len(k.args) != 1 || !k.literals() || k.out.Kind != frame.KindInt {
		return nil, false, nil
	}
	nulls := k.ownerNulls()
	out := make([]int64, k.n)
	var onulls []uint64
	var args []resolved
	for i := 0; i < k.n; i++ {
		if bitSet(nulls, i) {
			setBit(&onulls, k.n, i)
			continue
		}
		if in[i] == math.MinInt64 && n == -1 {
			if ok, err := k.slowFixed(i, &args, out, &onulls); err != nil || !ok {
				return nil, false, err
			}
			continue
		}
		out[i] = in[i] / n
	}
	return k.fixedOut(out, onulls)
}

func kernelShift(k *kctx, f func(a, b int64) int64) (*frame.Column, bool, error) {
	in, ok := k.ownerFixed(frame.KindInt)
	n, ok2 := k.litInt(0)
	if !ok || !ok2 || len(k.args) != 1 || !k.literals() || k.out.Kind != frame.KindInt || n > 1<<52 || n < -(1<<52) {
		return nil, false, nil
	}
	nulls := k.ownerNulls()
	out := make([]int64, k.n)
	var onulls []uint64
	b := int64(float64(n))
	for i := 0; i < k.n; i++ {
		if bitSet(nulls, i) {
			setBit(&onulls, k.n, i)
			continue
		}
		out[i] = f(int64(float64(in[i])), b)
	}
	return k.fixedOut(out, onulls)
}

// kernelIntUnary: an Int owner, an Int answer; ok=false from f is a null.
func kernelIntUnary(k *kctx, f func(int64) (int64, bool)) (*frame.Column, bool, error) {
	in, ok := k.ownerFixed(frame.KindInt)
	if !ok || len(k.args) != 0 || k.out.Kind != frame.KindInt {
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
		v, ok := f(in[i])
		if !ok {
			setBit(&onulls, k.n, i)
			continue
		}
		out[i] = v
	}
	return k.fixedOut(out, onulls)
}

func kernelBin(k *kctx) (*frame.Column, bool, error) {
	in, ok := k.ownerFixed(frame.KindInt)
	if !ok || len(k.args) != 0 || k.out.Kind != frame.KindString {
		return nil, false, nil
	}
	nulls := k.ownerNulls()
	out := newTextOut(k.n, k.n*8)
	var onulls []uint64
	for i := 0; i < k.n; i++ {
		if bitSet(nulls, i) {
			setBit(&onulls, k.n, i)
			continue
		}
		out.open(i)
		out.buf = strconv.AppendUint(out.buf, uint64(in[i]), 2) // #nosec G115 -- bin renders the long's two's-complement pattern, as Java's Long.toBinaryString
		if !out.close(i) {
			return nil, false, nil
		}
	}
	return frame.AdoptText(k.out, out.finish(), onulls), true, nil
}

func kernelBinaryFloat(k *kctx, f func(a, b float64) float64) (*frame.Column, bool, error) {
	a, ok := k.numArg(-1)
	if !ok || len(k.args) != 1 || k.litNull || k.out.Kind != frame.KindFloat {
		return nil, false, nil
	}
	b, ok := k.numArg(0)
	if !ok {
		return nil, false, nil
	}
	out := make([]int64, k.n)
	var onulls []uint64
	for i := 0; i < k.n; i++ {
		if bitSet(a.nulls, i) || bitSet(b.nulls, i) {
			setBit(&onulls, k.n, i)
			continue
		}
		out[i] = frame.PackFloat(f(a.f(i), b.f(i)))
	}
	return k.fixedOut(out, onulls)
}

func kernelTryDivide(k *kctx) (*frame.Column, bool, error) {
	a, ok := k.numArg(-1)
	if !ok || len(k.args) != 1 || k.litNull || k.out.Kind != frame.KindFloat {
		return nil, false, nil
	}
	b, ok := k.numArg(0)
	if !ok {
		return nil, false, nil
	}
	out := make([]int64, k.n)
	var onulls []uint64
	for i := 0; i < k.n; i++ {
		if bitSet(a.nulls, i) || bitSet(b.nulls, i) {
			setBit(&onulls, k.n, i)
			continue
		}
		y := b.f(i)
		if y == 0 {
			setBit(&onulls, k.n, i)
			continue
		}
		out[i] = frame.PackFloat(a.f(i) / y)
	}
	return k.fixedOut(out, onulls)
}

func kernelExtreme(k *kctx, greatest bool) (*frame.Column, bool, error) {
	if k.litNull || len(k.args) == 0 {
		return nil, false, nil
	}
	cols := make([]*numCol, 0, len(k.args)+1)
	o, ok := k.numArg(-1)
	if !ok {
		return nil, false, nil
	}
	cols = append(cols, o)
	anyFloat := o.isFloat
	for i := range k.args {
		c, ok := k.numArg(i)
		if !ok {
			return nil, false, nil
		}
		cols = append(cols, c)
		anyFloat = anyFloat || c.isFloat
	}
	if (anyFloat && k.out.Kind != frame.KindFloat) || (!anyFloat && k.out.Kind != frame.KindInt) {
		return nil, false, nil
	}
	out := make([]int64, k.n)
	var onulls []uint64
	for i := 0; i < k.n; i++ {
		have := false
		var bf float64
		var bi int64
		for _, c := range cols {
			if bitSet(c.nulls, i) {
				continue
			}
			if anyFloat {
				x := c.f(i)
				if !have {
					bf, have = x, true
					continue
				}
				var cmp int
				switch {
				case math.IsNaN(x) && math.IsNaN(bf):
				case math.IsNaN(x):
					cmp = 1
				case math.IsNaN(bf):
					cmp = -1
				case x > bf:
					cmp = 1
				case x < bf:
					cmp = -1
				}
				if (greatest && cmp > 0) || (!greatest && cmp < 0) {
					bf = x
				}
			} else {
				x := c.i(i)
				if !have || (greatest && x > bi) || (!greatest && x < bi) {
					bi, have = x, true
				}
			}
		}
		switch {
		case !have:
			setBit(&onulls, k.n, i)
		case anyFloat:
			out[i] = frame.PackFloat(bf)
		default:
			out[i] = bi
		}
	}
	return k.fixedOut(out, onulls)
}

func kernelIsNull(k *kctx, want bool) (*frame.Column, bool, error) {
	if len(k.args) != 0 || k.out.Kind != frame.KindBool || !k.owner.Uniform() {
		return nil, false, nil
	}
	nulls := k.ownerNulls()
	out := make([]int64, k.n)
	for i := 0; i < k.n; i++ {
		if bitSet(nulls, i) == want {
			out[i] = 1
		}
	}
	return k.fixedOut(out, nil)
}

// litOfKind is literal i when it is non-null and of kind.
func (k *kctx) litOfKind(i int, kind frame.Kind) (frame.Value, bool) {
	if i >= len(k.args) || k.cols[i] != nil {
		return frame.Value{}, false
	}
	v := k.args[i].asValue()
	if v.Null || v.Kind != kind {
		return frame.Value{}, false
	}
	return v, true
}

func kernelCoalesce(k *kctx) (*frame.Column, bool, error) {
	if len(k.args) == 0 || k.litNull || (k.call.Fn != "coalesce" && len(k.args) != 1) {
		return nil, false, nil
	}
	for i := range k.args {
		if k.cols[i] != nil {
			return nil, false, nil
		}
	}
	kd := k.owner.Kind()
	if !k.owner.Uniform() || k.out.Kind != kd {
		return nil, false, nil
	}
	lit, ok := k.litOfKind(0, kd) // the first literal is never null, so it is the only fallback
	if !ok {
		return nil, false, nil
	}
	nulls := k.ownerNulls()
	if kd == frame.KindString {
		text, ok := k.ownerText()
		if !ok {
			return nil, false, nil
		}
		out := make([]string, k.n)
		for i := 0; i < k.n; i++ {
			if bitSet(nulls, i) {
				out[i] = lit.S
			} else {
				out[i] = text[i]
			}
		}
		return frame.AdoptText(k.out, out, nil), true, nil
	}
	switch kd {
	case frame.KindInt, frame.KindFloat, frame.KindBool, frame.KindDate, frame.KindTimestamp:
	default:
		return nil, false, nil
	}
	in, ok := k.ownerFixed(kd)
	if !ok {
		return nil, false, nil
	}
	fill := frame.Pack(lit)
	out := make([]int64, k.n)
	for i := 0; i < k.n; i++ {
		if bitSet(nulls, i) {
			out[i] = fill
		} else {
			out[i] = in[i]
		}
	}
	return k.fixedOut(out, nil)
}

func kernelNullIf(k *kctx) (*frame.Column, bool, error) {
	text, ok := k.ownerText()
	if !ok || !k.literals() || len(k.args) != 1 || k.out.Kind != frame.KindString {
		return nil, false, nil
	}
	lit := k.args[0].asString()
	nulls := k.ownerNulls()
	out := make([]string, k.n)
	var onulls []uint64
	for i := 0; i < k.n; i++ {
		if bitSet(nulls, i) || text[i] == lit {
			setBit(&onulls, k.n, i)
			continue
		}
		out[i] = text[i]
	}
	return frame.AdoptText(k.out, out, onulls), true, nil
}

// pickTwo builds the answer of a two-way choice between literals a and b by
// the per-row selector.
func (k *kctx) pickTwo(a, b frame.Value, first func(i int) bool) (*frame.Column, bool, error) {
	if a.Kind != b.Kind || a.Kind != k.out.Kind {
		return nil, false, nil
	}
	if a.Kind == frame.KindString {
		out := make([]string, k.n)
		for i := range out {
			if first(i) {
				out[i] = a.S
			} else {
				out[i] = b.S
			}
		}
		return frame.AdoptText(k.out, out, nil), true, nil
	}
	switch a.Kind {
	case frame.KindInt, frame.KindFloat, frame.KindBool, frame.KindDate, frame.KindTimestamp:
	default:
		return nil, false, nil
	}
	pa, pb := frame.Pack(a), frame.Pack(b)
	out := make([]int64, k.n)
	for i := range out {
		if first(i) {
			out[i] = pa
		} else {
			out[i] = pb
		}
	}
	return k.fixedOut(out, nil)
}

func kernelNvl2(k *kctx) (*frame.Column, bool, error) {
	if len(k.args) != 2 || k.litNull || !k.owner.Uniform() || k.cols[0] != nil || k.cols[1] != nil {
		return nil, false, nil
	}
	a, b := k.args[0].asValue(), k.args[1].asValue()
	nulls := k.ownerNulls()
	return k.pickTwo(a, b, func(i int) bool { return !bitSet(nulls, i) })
}

func kernelIf(k *kctx) (*frame.Column, bool, error) {
	cond, ok := k.ownerFixed(frame.KindBool)
	if !ok || len(k.args) != 2 || k.litNull || k.cols[0] != nil || k.cols[1] != nil {
		return nil, false, nil
	}
	a, b := k.args[0].asValue(), k.args[1].asValue()
	nulls := k.ownerNulls()
	return k.pickTwo(a, b, func(i int) bool { return !bitSet(nulls, i) && cond[i] != 0 })
}

func kernelNullIfZero(k *kctx) (*frame.Column, bool, error) {
	in, ok := k.numArg(-1)
	if !ok || len(k.args) != 0 || (in.isFloat != (k.out.Kind == frame.KindFloat)) || (!in.isFloat && k.out.Kind != frame.KindInt) {
		return nil, false, nil
	}
	out := make([]int64, k.n)
	var onulls []uint64
	for i := 0; i < k.n; i++ {
		if bitSet(in.nulls, i) || in.f(i) == 0 {
			setBit(&onulls, k.n, i)
			continue
		}
		out[i] = in.vals[i]
	}
	return k.fixedOut(out, onulls)
}

func kernelZeroIfNull(k *kctx) (*frame.Column, bool, error) {
	in, ok := k.numArg(-1)
	if !ok || len(k.args) != 0 || (in.isFloat != (k.out.Kind == frame.KindFloat)) || (!in.isFloat && k.out.Kind != frame.KindInt) {
		return nil, false, nil
	}
	out := make([]int64, k.n)
	for i := 0; i < k.n; i++ {
		if !bitSet(in.nulls, i) {
			out[i] = in.vals[i]
		}
	}
	return k.fixedOut(out, nil)
}

// ---- cast ------------------------------------------------------------------

func kernelCast(k *kctx) (*frame.Column, bool, error) {
	if len(k.args) != 1 || !k.literals() {
		return nil, false, nil
	}
	name, ok := k.litStr(0)
	if !ok {
		return nil, false, nil
	}
	t, ok := parseCastTarget(name)
	if !ok {
		return nil, false, nil
	}
	return kernelCastTo(k, t)
}

// kernelCastTo is the cast kernel for a parsed target.
func kernelCastTo(k *kctx, t castTarget) (*frame.Column, bool, error) {
	if t.name == "binary" || t.kind != k.out.Kind {
		return nil, false, nil
	}
	nulls := k.ownerNulls()
	src := k.owner.Kind()
	if !k.owner.Uniform() {
		return nil, false, nil
	}
	if src == frame.KindString {
		if t.kind == frame.KindInt {
			text, ok := k.ownerText()
			if !ok {
				return nil, false, nil
			}
			lo, hi := intRange(t.bits)
			out := make([]int64, k.n)
			var onulls []uint64
			var args []resolved
			for i := 0; i < k.n; i++ {
				if bitSet(nulls, i) {
					setBit(&onulls, k.n, i)
					continue
				}
				if v, ok := cleanInt(text[i]); ok && v >= lo && v <= hi {
					out[i] = v
					continue
				}
				if ok, err := k.slowFixed(i, &args, out, &onulls); err != nil || !ok {
					return nil, false, err
				}
			}
			return k.fixedOut(out, onulls)
		}
		return nil, false, nil
	}
	in, ok := k.ownerFixed(src)
	if !ok {
		return nil, false, nil
	}
	if t.kind == frame.KindString {
		out := newTextOut(k.n, k.n*8)
		var onulls []uint64
		var args []resolved
		for i := 0; i < k.n; i++ {
			if bitSet(nulls, i) {
				setBit(&onulls, k.n, i)
				continue
			}
			switch src {
			case frame.KindInt:
				out.open(i)
				out.buf = strconv.AppendInt(out.buf, in[i], 10)
			case frame.KindBool:
				out.open(i)
				out.buf = strconv.AppendBool(out.buf, in[i] != 0)
			case frame.KindFloat:
				out.text[i] = javaDoubleString(frame.UnpackFloat(in[i]))
				continue
			default:
				if args == nil {
					args = append([]resolved(nil), k.args...)
				}
				v, null, err := k.slow(i, args, nil)
				if err != nil {
					return nil, false, err
				}
				if null || v.Null {
					setBit(&onulls, k.n, i)
				} else {
					out.text[i] = v.S
				}
				continue
			}
			if !out.close(i) {
				return nil, false, nil
			}
		}
		return frame.AdoptText(k.out, out.finish(), onulls), true, nil
	}
	if src == frame.KindDecimal && t.kind == frame.KindDecimal {
		return kernelCastDecimal(k, t, in, nulls)
	}
	out := make([]int64, k.n)
	var onulls []uint64
	var args []resolved
	for i := 0; i < k.n; i++ {
		if bitSet(nulls, i) {
			setBit(&onulls, k.n, i)
			continue
		}
		v := in[i]
		var r int64
		fast := true
		switch {
		case t.kind == frame.KindFloat && src == frame.KindInt:
			r = frame.PackFloat(float64(v))
		case t.kind == frame.KindFloat && src == frame.KindFloat:
			r = v
		case t.kind == frame.KindFloat && src == frame.KindBool:
			r = frame.PackFloat(float64(v))
		case t.kind == frame.KindFloat && src == frame.KindTimestamp:
			r = frame.PackFloat(float64(v) / 1e6)
		case t.kind == frame.KindInt && src == frame.KindInt:
			lo, hi := intRange(t.bits)
			r, fast = v, v >= lo && v <= hi
		case t.kind == frame.KindInt && src == frame.KindBool:
			r = v
		case t.kind == frame.KindInt && src == frame.KindFloat:
			x := frame.UnpackFloat(v)
			lo, hi := intRange(t.bits)
			tr := math.Trunc(x)
			if math.IsNaN(x) || math.IsInf(x, 0) || tr < float64(lo) || tr >= float64(hi)+1 {
				fast = false
			} else {
				r = int64(tr)
				fast = r >= lo && r <= hi
			}
		case t.kind == frame.KindInt && src == frame.KindTimestamp:
			lo, hi := intRange(t.bits)
			r = floorDiv(v, 1_000_000)
			fast = r >= lo && r <= hi
		case t.kind == frame.KindBool && (src == frame.KindInt):
			r = b2i(v != 0)
		case t.kind == frame.KindBool && src == frame.KindFloat:
			r = b2i(frame.UnpackFloat(v) != 0)
		case t.kind == frame.KindBool && src == frame.KindBool:
			r = v
		case t.kind == frame.KindDate && (src == frame.KindTimestamp || src == frame.KindDate):
			d := floorDiv(v, microsPerDay)
			if inRange(d) {
				r = d * microsPerDay
			} else {
				fast = false
			}
		default:
			fast = false
		}
		if fast {
			out[i] = r
			continue
		}
		if ok, err := k.slowFixed(i, &args, out, &onulls); err != nil || !ok {
			return nil, false, err
		}
	}
	return k.fixedOut(out, onulls)
}

// pow10i is 10^0 .. 10^18, every power an int64 holds.
var pow10i = [19]int64{1, 10, 100, 1_000, 10_000, 100_000, 1_000_000, 10_000_000, 100_000_000,
	1_000_000_000, 10_000_000_000, 100_000_000_000, 1_000_000_000_000, 10_000_000_000_000,
	100_000_000_000_000, 1_000_000_000_000_000, 10_000_000_000_000_000,
	100_000_000_000_000_000, 1_000_000_000_000_000_000}

// kernelCastDecimal is cast(decimal as decimal(p,s)) on the unscaled int64s,
// never leaving int64: the cell function goes through big.Rat and big.Int,
// which allocates several values per cell. A scale increase multiplies by
// 10^k, a decrease divides by it rounding half away from zero (HALF_UP, as
// Spark's Decimal.changePrecision), and the result must stay under 10^p. A
// cell that would overflow, or a shape this does not handle (a precision above
// 18, a scale difference above 18), goes to the cell function, which raises
// CAST_OVERFLOW (or gives null under try_cast) exactly as before.
func kernelCastDecimal(k *kctx, t castTarget, in []int64, nulls []uint64) (*frame.Column, bool, error) {
	from := k.owner.Data().Scale
	if t.prec < 1 || t.prec > 18 || t.scale < 0 || t.scale > t.prec || from < 0 || from > 18 {
		return nil, false, nil
	}
	diff := t.scale - from
	if diff > 18 || diff < -18 {
		return nil, false, nil
	}
	limit := pow10i[t.prec] // |v| must stay below this
	out := make([]int64, k.n)
	var onulls []uint64
	var args []resolved
	switch {
	case diff == 0:
		for i := 0; i < k.n; i++ {
			if bitSet(nulls, i) {
				setBit(&onulls, k.n, i)
				continue
			}
			v := in[i]
			if v <= -limit || v >= limit {
				if ok, err := k.slowFixed(i, &args, out, &onulls); err != nil || !ok {
					return nil, false, err
				}
				continue
			}
			out[i] = v
		}
	case diff > 0:
		m := pow10i[diff]
		bound := limit / m // v*m < limit exactly when |v| < ceil(limit/m)
		if limit%m != 0 {
			bound++
		}
		for i := 0; i < k.n; i++ {
			if bitSet(nulls, i) {
				setBit(&onulls, k.n, i)
				continue
			}
			v := in[i]
			if v <= -bound || v >= bound {
				if ok, err := k.slowFixed(i, &args, out, &onulls); err != nil || !ok {
					return nil, false, err
				}
				continue
			}
			out[i] = v * m
		}
	default:
		d := pow10i[-diff]
		half := d / 2 // d is even for every -diff >= 1
		for i := 0; i < k.n; i++ {
			if bitSet(nulls, i) {
				setBit(&onulls, k.n, i)
				continue
			}
			v := in[i]
			q, r := v/d, v%d
			if r >= half {
				q++
			} else if r <= -half {
				q--
			}
			if q <= -limit || q >= limit {
				if ok, err := k.slowFixed(i, &args, out, &onulls); err != nil || !ok {
					return nil, false, err
				}
				continue
			}
			out[i] = q
		}
	}
	return k.fixedOut(out, onulls)
}
