package transforms

import (
	"math"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

func decimalOwner(vals []int64, nullEvery int, prec, scale int32) (*frame.Frame, *frame.Column, frame.Field) {
	fld := frame.DecimalField("x", prec, scale)
	f := frame.New([]frame.Field{fld})
	for i, v := range vals {
		if nullEvery > 0 && i%nullEvery == nullEvery-1 {
			_ = f.Append([]frame.Value{frame.NullOf(frame.KindDecimal)})
		} else {
			_ = f.Append([]frame.Value{frame.Decimal(v, scale)})
		}
	}
	return f, f.Col(0), fld
}

// TestKernelCastDecimalMatchesCell: the int64 decimal-to-decimal cast agrees
// with the cell function (big.Rat) on random and boundary values, every pair of
// scales, narrowing and widening precisions, cast and try_cast, including the
// error text of the first overflowing row.
func TestKernelCastDecimalMatchesCell(t *testing.T) {
	r := rand.New(rand.NewSource(11))
	for iter := 0; iter < 400; iter++ {
		fromP := int32(1 + r.Intn(18))
		fromS := int32(r.Intn(int(fromP) + 1))
		toP := int32(1 + r.Intn(18))
		toS := int32(r.Intn(int(toP) + 1))
		if iter%5 == 0 { // the shape of the benchmark: widen precision, same scale
			fromP, fromS, toP, toS = 11, 2, 18, 2
		}
		lim := int64(math.Pow10(int(fromP))) - 1
		vals := []int64{0, 1, -1, lim, -lim, math.MaxInt64, math.MinInt64 + 1, 5, -5, 50, -50, 500, -500, 15, -15, 25, -25, 149, -149, 150, -150, 151, -151}
		for _, p10 := range []int64{10, 100, 1000, 1_000_000, 1_000_000_000_000} {
			for _, m := range []int64{1, 4, 5, 6, 9} { // around exact halves of every divisor
				vals = append(vals, p10/2*m, -p10/2*m, p10/2*m-1, p10/2*m+1, -(p10/2*m - 1), -(p10/2*m + 1))
			}
		}
		for i := 0; i < 300; i++ {
			v := r.Int63n(lim + 1)
			if r.Intn(2) == 0 {
				v = -v
			}
			vals = append(vals, v)
		}
		fr, col, fld := decimalOwner(vals, 7, fromP, fromS)
		target := "decimal(" + i2s(toP) + "," + i2s(toS) + ")"
		for _, fn := range []string{"try_cast", "cast"} {
			label := fn + " " + target + " from decimal(" + i2s(fromP) + "," + i2s(fromS) + ")"
			if fn == "cast" {
				// a plain cast stops at the first overflow in both paths; same text expected
				compareToPerCell(t, label+" fallback", fn, lit1(target), fr, col, fld)
				continue
			}
			compareToPerCell(t, label, fn, lit1(target), fr, col, fld)
		}
		// cast without any overflow: keep only the values that fit
		var fit []int64
		for _, v := range vals {
			if _, err := castValue(frame.Decimal(v, fromS), mustTarget(t, target)); err == nil {
				fit = append(fit, v)
			}
		}
		fr2, col2, fld2 := decimalOwner(fit, 5, fromP, fromS)
		compareToPerCell(t, "cast fits "+target, "cast", lit1(target), fr2, col2, fld2)
	}
}

func i2s(i int32) string { return string(rune('0'+i/10)) + string(rune('0'+i%10)) }

func mustTarget(t *testing.T, s string) castTarget {
	ct, ok := parseCastTarget(s)
	if !ok {
		t.Fatalf("target %s", s)
	}
	return ct
}

// TestKernelCastDecimalSpotChecks pins HALF_UP on both signs, overflow at the
// precision edge and try_cast nulls against hand-computed answers.
func TestKernelCastDecimalSpotChecks(t *testing.T) {
	// decimal(10,3) -> decimal(5,1): 12345 (12.345) -> 12.3; 12350 -> 12.4; -12350 -> -12.4; -12349 -> -12.3
	fr, col, fld := decimalOwner([]int64{12345, 12350, -12350, -12349, 50, -50, 49, -49}, 0, 10, 3)
	call := Call{Fn: "cast", Args: lit1("decimal(5,1)")}
	out, err := FieldFor("cast", fld, call.Args, nil)
	if err != nil {
		t.Fatal(err)
	}
	hits := kernelHits.Load()
	got, err := EvalColumn(call, col, fr, map[string]int{"x": 0}, out)
	if err != nil {
		t.Fatal(err)
	}
	if kernelHits.Load() == hits {
		t.Fatal("kernel did not answer")
	}
	want := []int64{123, 124, -124, -123, 1, -1, 0, 0}
	for i, w := range want {
		if g := got.At(i).I; g != w {
			t.Errorf("row %d: got %d want %d", i, g, w)
		}
	}
	// overflow: 99999.95 as decimal(7,2) -> decimal(5,1) rounds to 100000.0, out of range
	fr, col, fld = decimalOwner([]int64{9999995, 123}, 0, 7, 2)
	call = Call{Fn: "cast", Args: lit1("decimal(5,1)")}
	out, _ = FieldFor("cast", fld, call.Args, nil)
	if _, err := EvalColumn(call, col, fr, map[string]int{"x": 0}, out); err == nil {
		t.Error("cast: want CAST_OVERFLOW")
	}
	call.Fn = "try_cast"
	out, _ = FieldFor("try_cast", fld, call.Args, nil)
	got, err = EvalColumn(call, col, fr, map[string]int{"x": 0}, out)
	if err != nil || !got.IsNull(0) || got.At(1).I != 12 {
		t.Errorf("try_cast: err %v null0 %v row1 %d", err, got.IsNull(0), got.At(1).I)
	}
}

// TestKernelCastDecimalKernelsOff: with the kernels disabled the answers do not change.
func TestKernelCastDecimalKernelsOff(t *testing.T) {
	r := rand.New(rand.NewSource(3))
	vals := make([]int64, 2000)
	for i := range vals {
		vals[i] = r.Int63n(2_000_000_000) - 1_000_000_000
	}
	fr, col, fld := decimalOwner(vals, 9, 11, 2)
	for _, target := range []string{"decimal(18,2)", "decimal(18,5)", "decimal(9,0)", "decimal(8,1)"} {
		call := Call{Fn: "try_cast", Args: lit1(target)}
		out, _ := FieldFor("try_cast", fld, call.Args, nil)
		on, err := EvalColumn(call, col, fr, map[string]int{"x": 0}, out)
		if err != nil {
			t.Fatal(err)
		}
		kernelsOff.Store(true)
		off, err := EvalColumn(call, col, fr, map[string]int{"x": 0}, out)
		kernelsOff.Store(false)
		if err != nil {
			t.Fatal(err)
		}
		sameColumns(t, target, on, off)
	}
}

func BenchmarkCastDecimal(b *testing.B) {
	vals := make([]int64, 65536)
	for i := range vals {
		vals[i] = int64(i) * 7919
	}
	fr, col, fld := decimalOwner(vals, 0, 11, 2)
	call := Call{Fn: "cast", Args: lit1("decimal(18,2)")}
	out, _ := FieldFor("cast", fld, call.Args, nil)
	for _, off := range []bool{false, true} {
		name := "kernel"
		if off {
			name = "cell"
		}
		b.Run(name, func(b *testing.B) {
			kernelsOff.Store(off)
			defer kernelsOff.Store(false)
			for i := 0; i < b.N; i++ {
				if _, err := EvalColumn(call, col, fr, map[string]int{"x": 0}, out); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
