package transforms

import (
	"fmt"
	"os"
	"sync/atomic"

	"github.com/xogtatech/artio-etl/internal/decimal"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// EvalColumn evaluates a call over a whole column and returns the output column.
//
// The column, not the cell, is the unit of evaluation. Everything that does not
// depend on the row is done once here: the registry lookup, the resolution of
// column arguments to columns, the conversion of literal arguments (a pattern,
// a width, a format) to the forms the functions read, whether nulls can poison
// the result, and the output storage, which is one []int64 or []string for the
// whole column with a null bitmap beside it. What is left per cell is the
// function itself.
//
// Functions with a hand-written column kernel (colKernels) are run by it; the
// rest go through evalGeneric, which still calls the per-cell implementation
// but without allocating an argument list, a row or an output Value per cell.
// Both give exactly the answer Apply gives: Apply is the definition and the
// conformance suite pins it; a column form that disagrees is a bug in the
// column form.
func EvalColumn(call Call, owner *frame.Column, in *frame.Frame, index map[string]int, out frame.Field) (*frame.Column, error) {
	e, ok := registry[call.Fn]
	if !ok {
		return nil, notFound(call.Fn)
	}
	kc := &kctx{call: call, e: e, owner: owner, n: owner.Len(), out: out}
	kc.args = make([]resolved, len(call.Args))
	kc.cols = make([]*frame.Column, len(call.Args))
	for i, a := range call.Args {
		switch a.Kind {
		case ArgColumn:
			name := fmt.Sprint(a.Value)
			j, ok := index[name]
			if !ok {
				return nil, fmt.Errorf(
					"COLUMN_NOT_FOUND: argument %d of %s references unknown column %q",
					i, call.Fn, name)
			}
			kc.cols[i] = in.Col(j)
			kc.args[i] = resolved{name: name}
			kc.hasColArg = true
		default:
			kc.args[i] = literalResolved(a.Value)
			if kc.args[i].isNull() {
				kc.litNull = true
			}
		}
	}
	// Rule 1 and Spark's default, as in Apply: a null input makes a null
	// answer unless the function was written to look at nulls.
	kc.nullPoisons = !e.nullSafe
	kc.argsPoison = !e.nullSafe && nullIntolerantGroups[e.group] && !nullTolerantFns[call.Fn]

	if k := colKernels[call.Fn]; k != nil && kc.n > 0 && !kernelsOff.Load() {
		col, ok, err := k(kc)
		if err != nil {
			return nil, err
		}
		if ok {
			kernelHits.Add(1)
			return col, nil
		}
	}
	return evalGeneric(kc)
}

// kctx is one column evaluation's resolved inputs.
type kctx struct {
	call  Call
	e     entry
	owner *frame.Column
	n     int
	out   frame.Field
	// args holds the literal arguments prepared, and for a column argument its
	// name; cols is the column an argument reads, nil for a literal.
	args      []resolved
	cols      []*frame.Column
	hasColArg bool
	litNull   bool // a literal argument is NULL
	// nullPoisons: a null owner answers null. argsPoison: so does a null argument.
	nullPoisons bool
	argsPoison  bool
}

// allNull reports that every row answers null without calling the function.
func (k *kctx) allNull() bool {
	return k.argsPoison && k.litNull
}

// colKernels are the hand-written column forms, by function name. A kernel
// returns ok=false when the columns in hand are not the shape it handles (a
// column argument, a mixed-kind column) and the generic path takes over.
// kernelHits counts the evaluations a kernel answered, for the tests that must
// know a kernel ran rather than the per-cell fallback.
var kernelHits atomic.Int64

// kernelsOff sends every column to the generic path; the benchmarks use it to
// time a kernel against what it replaces.
var kernelsOff atomic.Bool

func init() {
	if os.Getenv("ARTIO_KERNELS_OFF") != "" {
		kernelsOff.Store(true)
	}
}

var colKernels = map[string]func(*kctx) (*frame.Column, bool, error){}

// outBuf accumulates one output column in its own storage kind.
type outBuf struct {
	kind  frame.Kind
	field frame.Field
	n     int
	fixed []int64
	text  []string
	nulls []uint64
}

func newOutBuf(f frame.Field, n int) *outBuf {
	b := &outBuf{kind: f.Kind, field: f, n: n}
	if f.Kind == frame.KindString {
		b.text = make([]string, n)
	} else {
		b.fixed = make([]int64, n)
	}
	return b
}

func (b *outBuf) setNull(i int) {
	if b.nulls == nil {
		b.nulls = make([]uint64, (b.n+63)/64)
	}
	b.nulls[i>>6] |= 1 << uint(i&63)
}

func (b *outBuf) column() *frame.Column {
	if b.kind == frame.KindString {
		return frame.AdoptText(b.field, b.text, b.nulls)
	}
	return frame.AdoptFixed(b.field, b.fixed, b.nulls)
}

// typed reports whether a column of this field can be filled in bulk: one
// scalar storage array, no per-cell structure.
func typed(f frame.Field) bool {
	switch f.Kind {
	case frame.KindList, frame.KindStruct, frame.KindMap:
		return false
	}
	return true
}

// coerce brings a value to the output field's kind where Spark would: an
// integer into a double or decimal column. ok is false when it cannot, in which
// case the column falls back to the cell-at-a-time builder, which keeps the
// value's own kind as it always did.
func coerce(v frame.Value, f frame.Field) (frame.Value, bool) {
	if v.Kind == f.Kind {
		if v.Kind == frame.KindDecimal && v.Scale != f.Scale() {
			// Moved to the column's scale when that loses nothing: up always,
			// down only past trailing zeros.
			u, err := decimal.RescaleWide(v.Unscaled(), v.Scale, f.Scale())
			if err == nil && u.FitsPrecision(f.Precision()) {
				return frame.DecimalOf(u, f.Scale(), f.Precision()), true
			}
			return v, false
		}
		return v, true
	}
	switch f.Kind {
	case frame.KindString:
		// A common type that is a string: Spark casts the other operands to it.
		switch v.Kind {
		case frame.KindInt, frame.KindFloat, frame.KindBool, frame.KindDate, frame.KindTimestamp, frame.KindDecimal:
			return castToString(v), true
		}
	case frame.KindFloat:
		switch v.Kind {
		case frame.KindInt:
			return frame.Float(float64(v.I)), true
		case frame.KindDecimal:
			if x, ok := v.AsApproximate(); ok {
				return frame.Float(x), true
			}
		}
	case frame.KindDecimal:
		if v.Kind == frame.KindInt {
			u, err := decimal.RescaleWide(decimal.I128(v.I), 0, f.Scale())
			if err == nil && u.FitsPrecision(f.Precision()) {
				return frame.DecimalOf(u, f.Scale(), f.Precision()), true
			}
		}
	case frame.KindTimestamp:
		if v.Kind == frame.KindDate {
			return frame.Value{Kind: frame.KindTimestamp, T: v.T}, true
		}
	}
	return v, false
}

// evalGeneric runs the registered per-cell function over the column with
// everything row-independent hoisted.
func evalGeneric(k *kctx) (*frame.Column, error) {
	if typed(k.out) {
		col, ok, err := evalTyped(k)
		if err != nil || ok {
			return col, err
		}
	}
	return evalAppend(k)
}

// rowCall evaluates the function for row r with the owner and column arguments
// read into place. The returned Value is the function's own answer; null
// handling mirrors Apply.
func (k *kctx) rowCall(r int, args []resolved, names []string) (frame.Value, bool, error) {
	var ov frame.Value
	if k.owner.IsNull(r) {
		if k.nullPoisons {
			return frame.Value{}, true, nil
		}
		ov = k.owner.At(r)
	} else {
		ov = k.owner.At(r)
	}
	if k.hasColArg {
		for i, c := range k.cols {
			if c != nil {
				args[i].val = c.At(r)
			}
		}
	}
	if k.argsPoison {
		for i := range args {
			if args[i].isNull() {
				return frame.Value{}, true, nil
			}
		}
	}
	var v frame.Value
	var err error
	if k.e.named != nil {
		v, err = k.e.named(ov, args, names)
	} else {
		v, err = k.e.fn(ov, args)
	}
	return v, false, err
}

func (k *kctx) names() []string {
	if k.e.named == nil {
		return nil
	}
	names := make([]string, 1+len(k.args))
	names[0] = k.call.OwnerName
	for i, a := range k.args {
		names[i+1] = a.name
	}
	return names
}

// evalTyped fills the output in bulk. It reports false, having produced
// nothing, when a cell's value cannot take the output's kind.
func evalTyped(k *kctx) (*frame.Column, bool, error) {
	b := newOutBuf(k.out, k.n)
	if k.allNull() {
		for r := 0; r < k.n; r++ {
			b.setNull(r)
		}
		return b.column(), true, nil
	}
	args := append([]resolved(nil), k.args...)
	names := k.names()
	text := k.out.Kind == frame.KindString
	for r := 0; r < k.n; r++ {
		v, null, err := k.rowCall(r, args, names)
		if err != nil {
			return nil, false, err
		}
		if null || v.Null {
			b.setNull(r)
			continue
		}
		if v.Kind != k.out.Kind || v.Kind == frame.KindDecimal {
			cv, ok := coerce(v, k.out)
			if !ok || cv.Wide() {
				// A wide decimal needs both words; the cell-at-a-time
				// builder keeps them.
				return nil, false, nil
			}
			v = cv
		}
		if text {
			b.text[r] = v.S
		} else {
			b.fixed[r] = frame.Pack(v)
		}
	}
	return b.column(), true, nil
}

// evalAppend is the cell-at-a-time builder, for list, struct and map outputs
// and for the columns whose values do not take the declared kind.
func evalAppend(k *kctx) (*frame.Column, error) {
	out := frame.NewColumnFor(k.out, k.n)
	args := append([]resolved(nil), k.args...)
	names := k.names()
	if k.allNull() {
		for r := 0; r < k.n; r++ {
			out.AppendNull()
		}
		return out, nil
	}
	for r := 0; r < k.n; r++ {
		v, null, err := k.rowCall(r, args, names)
		if err != nil {
			return nil, err
		}
		if null {
			out.AppendNull()
			continue
		}
		if typed(k.out) && !v.Null {
			if cv, ok := coerce(v, k.out); ok {
				v = cv
			}
		}
		out.Append(v)
	}
	return out, nil
}
