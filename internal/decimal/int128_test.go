package decimal

import (
	"errors"
	"math/big"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"strings"
	"testing"
)

// The 128-bit arithmetic is held to math/big: every operation, on values
// chosen to sit where carries, borrows, sign changes and digit-count
// boundaries happen, has to give the answer arbitrary precision gives.

var (
	bigTwo127 = new(big.Int).Lsh(big.NewInt(1), 127)
	bigLimit  = bigPow10(38) // |decimal value| < 10^38
)

// genWide draws an unscaled value of a 38-digit decimal, leaning on the
// shapes that break arithmetic: zero, ±1, powers of ten and their
// neighbours, the int64 edges and the 38-digit edge.
func genWide(r *rand.Rand) Int128 {
	switch r.Intn(10) {
	case 0:
		return I128(int64(r.Intn(3) - 1))
	case 1:
		v := Pow10(int32(r.Intn(39)))
		if r.Intn(2) == 0 {
			v, _ = Sub128(v, I128(1))
		}
		if r.Intn(2) == 0 {
			v = v.Neg()
		}
		if !v.FitsPrecision(38) {
			v, _ = Sub128(v, I128(int64(v.Sign())))
		}
		return v
	case 2:
		edges := []int64{1<<63 - 1, -1 << 63, 1<<62 + 7, -(1 << 62)}
		return I128(edges[r.Intn(len(edges))])
	case 3:
		return I128(r.Int63() - r.Int63())
	}
	digits := r.Intn(38) + 1
	var b strings.Builder
	if r.Intn(2) == 0 {
		b.WriteByte('-')
	}
	b.WriteByte(byte('1' + r.Intn(9)))
	for i := 1; i < digits; i++ {
		b.WriteByte(byte('0' + r.Intn(10)))
	}
	v, ok := new(big.Int).SetString(b.String(), 10)
	if !ok {
		panic(b.String())
	}
	u, _ := FromBig(v)
	return u
}

func fits128(b *big.Int) bool {
	return b.Cmp(bigTwo127) < 0 && b.Cmp(new(big.Int).Neg(bigTwo127)) >= 0
}

func TestInt128AgainstBig(t *testing.T) {
	r := rand.New(rand.NewSource(38))
	for i := 0; i < 200_000; i++ {
		x, y := genWide(r), genWide(r)
		bx, by := x.Big(), y.Big()

		if got, ok := FromBig(bx); !ok || got != x {
			t.Fatalf("FromBig(Big(%v)) = %v, %v", bx, got, ok)
		}
		if x.String() != bx.String() {
			t.Fatalf("String: %s, want %s", x.String(), bx.String())
		}
		if hi, lo := x.Parts(); FromParts(hi, lo) != x || (hi == 0) != x.IsInt64() {
			t.Fatalf("Parts(%v) = %d, %d", bx, hi, lo)
		}
		if x.Cmp(y) != bx.Cmp(by) {
			t.Fatalf("Cmp(%v, %v)", bx, by)
		}
		if want := len(new(big.Int).Abs(bx).String()); int(x.Digits()) != want {
			t.Fatalf("Digits(%v) = %d, want %d", bx, x.Digits(), want)
		}

		check := func(name string, got Int128, ok bool, want *big.Int) {
			t.Helper()
			if fits128(want) != ok {
				t.Fatalf("%s(%v, %v): ok=%v, exact answer %v", name, bx, by, ok, want)
			}
			if ok && got.Big().Cmp(want) != 0 {
				t.Fatalf("%s(%v, %v) = %v, want %v", name, bx, by, got.Big(), want)
			}
		}
		s, ok := Add128(x, y)
		check("Add128", s, ok, new(big.Int).Add(bx, by))
		d, ok := Sub128(x, y)
		check("Sub128", d, ok, new(big.Int).Sub(bx, by))
		p, ok := Mul128(x, y)
		check("Mul128", p, ok, new(big.Int).Mul(bx, by))
		if !y.IsZero() {
			q, rem := QuoRem128(x, y)
			wq, wr := new(big.Int).QuoRem(bx, by, new(big.Int))
			if q.Big().Cmp(wq) != 0 || rem.Big().Cmp(wr) != 0 {
				t.Fatalf("QuoRem128(%v, %v) = %v, %v; want %v, %v", bx, by, q.Big(), rem.Big(), wq, wr)
			}
		}
		n := int32(r.Intn(40))
		if n <= 38 {
			m, ok := x.MulPow10(n)
			check("MulPow10", m, ok, new(big.Int).Mul(bx, bigPow10(n)))
		}
		if got, want := x.RoundPow10(n, HalfUp), roundBig(bx, n); got.Big().Cmp(want) != 0 {
			t.Fatalf("RoundPow10(%v, %d) = %v, want %v", bx, n, got.Big(), want)
		}
		if got, want := x.RoundPow10(n, HalfEven), roundBigEven(bx, n); got.Big().Cmp(want) != 0 {
			t.Fatalf("RoundPow10 even(%v, %d) = %v, want %v", bx, n, got.Big(), want)
		}
		for _, ceil := range []bool{false, true} {
			got := x.FloorPow10(n, ceil)
			want := new(big.Int)
			if n <= 38 {
				var m big.Int
				want.DivMod(bx, bigPow10(n), &m) // Euclidean: floor for a positive divisor
				if ceil && m.Sign() != 0 {
					want.Add(want, big.NewInt(1))
				}
			} else {
				switch {
				case bx.Sign() < 0 && !ceil:
					want.SetInt64(-1)
				case bx.Sign() > 0 && ceil:
					want.SetInt64(1)
				}
			}
			if got.Big().Cmp(want) != 0 {
				t.Fatalf("FloorPow10(%v, %d, ceil=%v) = %v, want %v", bx, n, ceil, got.Big(), want)
			}
		}

		// Text, at a random scale.
		sc := int32(r.Intn(39))
		text := FormatWide(x, sc)
		back, err := ParseWide(text, sc)
		if err != nil || back != x {
			t.Fatalf("ParseWide(FormatWide(%v, %d) = %q) = %v, %v", bx, sc, text, back.Big(), err)
		}
		if x.IsInt64() && Format(x.Int64(), sc) != text {
			t.Fatalf("FormatWide and Format disagree on %v at %d", bx, sc)
		}
		sy := int32(r.Intn(39))
		want := new(big.Int).Mul(bx, bigPow10(sy)).Cmp(new(big.Int).Mul(by, bigPow10(sc)))
		if got := CompareWide(x, sc, y, sy); got != want {
			t.Fatalf("CompareWide(%v@%d, %v@%d) = %d, want %d", bx, sc, by, sy, got, want)
		}
	}
}

func roundBigEven(x *big.Int, n int32) *big.Int {
	if n <= 0 {
		return new(big.Int).Set(x)
	}
	d := bigPow10(n)
	q, r := new(big.Int).QuoRem(x, d, new(big.Int))
	c := new(big.Int).Lsh(new(big.Int).Abs(r), 1).Cmp(d)
	if r.Sign() != 0 && (c > 0 || (c == 0 && q.Bit(0) == 1)) {
		if x.Sign() < 0 {
			q.Sub(q, big.NewInt(1))
		} else {
			q.Add(q, big.NewInt(1))
		}
	}
	return q
}

// The Spark arithmetic: the 128-bit path against the math/big one, for every
// operator, at the result scale Spark's rules give and at random scales.
func TestArithAgainstBig(t *testing.T) {
	r := rand.New(rand.NewSource(7))
	ops := []byte{'+', '-', '*', '/', '%'}
	for i := 0; i < 200_000; i++ {
		a := randNumber(r)
		b := randNumber(r)
		op := ops[r.Intn(len(ops))]
		s := int32(r.Intn(39))
		if b.U.IsZero() && (op == '/' || op == '%') {
			if _, err := ArithTo(op, a, b, s); !errors.Is(err, ErrDivideByZero) {
				t.Fatalf("zero divisor: %v", err)
			}
			continue
		}
		want := arithBig(op, a.U.Big(), a.Scale, b.U.Big(), b.Scale, s)
		got, err := ArithTo(op, a, b, s)
		if want.CmpAbs(bigLimit) >= 0 {
			if !errors.Is(err, ErrOverflow) {
				t.Fatalf("%v %c %v at %d: want overflow, got %v, %v", a, op, b, s, got.Big(), err)
			}
			continue
		}
		if err != nil || got.Big().Cmp(want) != 0 {
			t.Fatalf("%s %c %s at scale %d = %v, %v; want %v",
				FormatWide(a.U, a.Scale), op, FormatWide(b.U, b.Scale), s, got.Big(), err, want)
		}
		// Through Arith: the typed result agrees with the rules and the value.
		n, err := Arith(op, a, b)
		if err == nil {
			if !n.U.FitsPrecision(n.Prec) || n.Prec > MaxPrecision || n.Scale > n.Prec {
				t.Fatalf("Arith gave %v at (%d,%d)", n.U.Big(), n.Prec, n.Scale)
			}
			// The narrow int64 path and the 128-bit one agree on the value
			// and on the type.
			want := arithBig(op, a.U.Big(), a.Scale, b.U.Big(), b.Scale, n.Scale)
			var p, s int32
			switch op {
			case '+', '-':
				p, s = AddType(a.Prec, a.Scale, b.Prec, b.Scale)
			case '*':
				p, s = MulType(a.Prec, a.Scale, b.Prec, b.Scale)
			case '/':
				p, s = DivType(a.Prec, a.Scale, b.Prec, b.Scale)
			default:
				p, s = RemType(a.Prec, a.Scale, b.Prec, b.Scale)
			}
			if n.U.Big().Cmp(want) != 0 || n.Prec != p || n.Scale != s {
				t.Fatalf("Arith(%c) = %v at (%d,%d), want %v at (%d,%d)", op, n.U.Big(), n.Prec, n.Scale, want, p, s)
			}
		} else if !errors.Is(err, ErrOverflow) {
			t.Fatalf("Arith: %v", err)
		}
	}
}

func randNumber(r *rand.Rand) Number {
	p := int32(r.Intn(38) + 1)
	if r.Intn(2) == 0 {
		// Half the operands narrow, so the int64 path is exercised as hard
		// as the 128-bit one.
		p = int32(r.Intn(18) + 1)
	}
	s := int32(r.Intn(int(p) + 1))
	u := genWide(r)
	for !u.FitsPrecision(p) {
		u = u.RoundPow10(1, HalfUp)
	}
	return Number{U: u, Scale: s, Prec: p}
}

func TestSparkResultTypes(t *testing.T) {
	// Each answer is what Spark 4.2 reports through typeof().
	for _, c := range []struct {
		op             byte
		p1, s1, p2, s2 int32
		p, s           int32
	}{
		{'+', 38, 10, 38, 10, 38, 9},
		{'*', 38, 10, 38, 10, 38, 6},
		{'/', 38, 0, 38, 0, 38, 6},
		{'/', 10, 2, 10, 2, 23, 13},
		{'*', 38, 36, 38, 37, 38, 34},
		{'%', 30, 3, 5, 2, 6, 3},
		{'+', 38, 0, 38, 0, 38, 0},
		{'/', 38, 35, 38, 0, 38, 35},
		{'/', 38, 0, 1, 0, 38, 6},
	} {
		var p, s int32
		switch c.op {
		case '+':
			p, s = AddType(c.p1, c.s1, c.p2, c.s2)
		case '*':
			p, s = MulType(c.p1, c.s1, c.p2, c.s2)
		case '/':
			p, s = DivType(c.p1, c.s1, c.p2, c.s2)
		case '%':
			p, s = RemType(c.p1, c.s1, c.p2, c.s2)
		}
		if p != c.p || s != c.s {
			t.Errorf("decimal(%d,%d) %c decimal(%d,%d) = decimal(%d,%d), want decimal(%d,%d)",
				c.p1, c.s1, c.op, c.p2, c.s2, p, s, c.p, c.s)
		}
	}
}

// Answers pinned from Spark 4.2.0 (ANSI on), including the one division whose
// quotient would round differently if it were first rounded at 38 places.
func TestArithMatchesSpark(t *testing.T) {
	num := func(text string, p, s int32) Number {
		u, err := ParseWide(text, s)
		if err != nil {
			t.Fatal(err)
		}
		return Number{U: u, Scale: s, Prec: p}
	}
	for _, c := range []struct {
		a    Number
		op   byte
		b    Number
		want string
		err  bool
	}{
		{num("1.5", 38, 10), '+', num("2.5", 38, 10), "4.000000000", false},
		{num("1.5", 38, 10), '*', num("2", 38, 10), "3.000000", false},
		{num("1", 38, 0), '/', num("3", 38, 0), "0.333333", false},
		{num("2", 10, 2), '/', num("3", 10, 2), "0.6666666666667", false},
		{num("0.333333333333333333333333333333333333", 38, 36), '*',
			num("3.0000000000000000000000000000000000015", 38, 37), "1.0000000000000000000000000000000000", false},
		{num("99999999999999999999999999999999999999", 38, 0), '+', num("1", 38, 0), "", true},
		{num("12345678901234567890.123", 30, 3), '%', num("7", 5, 2), "1.123", false},
		{num("4769461607219884961467770034034042745", 38, 0), '/',
			num("6207314665323399157125610840774873214", 38, 0), "0.768361", false},
		{num("1464709211237378152563735819666056194", 38, 0), '/',
			num("2187708627836282326546708367841103771", 38, 0), "0.669517", false},
		{num("4769461607219884961467770034034042745", 38, 0), '%',
			num("62073146653233991571256108407748", 38, 0), "9310971997985098735688416317417", false},
		{num("1", 38, 0), '/', num("7", 1, 0), "0.142857", false},
		{num("1.00000000000000000000000000000000000", 38, 35), '/', num("3", 38, 0),
			"0.33333333333333333333333333333333333", false},
	} {
		got, err := Arith(c.op, c.a, c.b)
		if c.err {
			if !errors.Is(err, ErrOverflow) {
				t.Errorf("%c: want overflow, got %v", c.op, err)
			}
			continue
		}
		if err != nil || FormatWide(got.U, got.Scale) != c.want {
			t.Errorf("%s %c %s = %s, %v; want %s", FormatWide(c.a.U, c.a.Scale), c.op,
				FormatWide(c.b.U, c.b.Scale), FormatWide(got.U, got.Scale), err, c.want)
		}
	}
}

// Spark 4.2 compares decimal(38,10) with decimal(38,2) at decimal(38,2), and
// decimal(20,10) with decimal(20,2) at decimal(28,10): pinned from Spark.
func TestCompareSparkWidensLikeSpark(t *testing.T) {
	num := func(text string, p, s int32) Number {
		u, err := ParseWide(text, s)
		if err != nil {
			t.Fatal(err)
		}
		return Number{U: u, Scale: s, Prec: p}
	}
	for _, c := range []struct {
		a, b Number
		want int
	}{
		{num("12345678901234567890.0123456789", 38, 10), num("12345678901234567890.01", 38, 2), 0},
		{num("1.0123456789", 38, 10), num("1.01", 38, 2), 0},
		{num("1.0123456789", 20, 10), num("1.01", 20, 2), 1},
		{num("1", 38, 0), num("0.5", 38, 38), 0},
		{num("2", 18, 2), num("1.99", 18, 2), 1},
	} {
		if got := CompareSpark(c.a, c.b); got != c.want {
			t.Errorf("CompareSpark(%s, %s) = %d, want %d", FormatWide(c.a.U, c.a.Scale),
				FormatWide(c.b.U, c.b.Scale), got, c.want)
		}
	}
	if p, s := WiderType(38, 10, 38, 2); p != 38 || s != 2 {
		t.Errorf("WiderType(38,10,38,2) = %d,%d", p, s)
	}
}

func TestParseTypeWidths(t *testing.T) {
	for _, c := range []struct {
		in   string
		p, s int32
		err  bool
	}{
		{"decimal", 10, 0, false},
		{"numeric", 10, 0, false},
		{"decimal(5)", 5, 0, false},
		{"decimal(38,2)", 38, 2, false},
		{"decimal(19, 0)", 19, 0, false},
		{"decimal(39,2)", 0, 0, true},
		{"decimal(38,39)", 0, 0, true},
	} {
		p, s, ok, err := ParseType(c.in)
		if !ok || (err != nil) != c.err || (!c.err && (p != c.p || s != c.s)) {
			t.Errorf("ParseType(%q) = %d, %d, %v, %v", c.in, p, s, ok, err)
		}
	}
}

// FuzzInt128 drives the core operations with arbitrary words.
func FuzzInt128(f *testing.F) {
	f.Add(int64(0), uint64(1), int64(-1), uint64(0))
	f.Add(int64(1)<<62, uint64(1)<<63, int64(0), uint64(10))
	f.Fuzz(func(t *testing.T, xh int64, xl uint64, yh int64, yl uint64) {
		x, y := Int128{xh, xl}, Int128{yh, yl}
		// Decimal values never reach the edge of the range; keep to them.
		if !x.FitsPrecision(38) || !y.FitsPrecision(38) {
			return
		}
		bx, by := x.Big(), y.Big()
		if s, ok := Add128(x, y); ok && s.Big().Cmp(new(big.Int).Add(bx, by)) != 0 {
			t.Fatalf("Add128")
		}
		if p, ok := Mul128(x, y); ok != fits128(new(big.Int).Mul(bx, by)) || (ok && p.Big().Cmp(new(big.Int).Mul(bx, by)) != 0) {
			t.Fatalf("Mul128(%v, %v)", bx, by)
		}
		if !y.IsZero() {
			q, r := QuoRem128(x, y)
			wq, wr := new(big.Int).QuoRem(bx, by, new(big.Int))
			if q.Big().Cmp(wq) != 0 || r.Big().Cmp(wr) != 0 {
				t.Fatalf("QuoRem128(%v, %v)", bx, by)
			}
		}
	})
}

// ---- benchmarks: why a pair of words and not math/big ----------------------

var sinkI Int128
var sinkB *big.Int
var sinkN Number
var sinkI64 int64

func benchOperands() (Int128, Int128) {
	a, _ := ParseWide("12345678901234567890123.45", 2)
	b, _ := ParseWide("98765432109876543.21", 2)
	return a, b
}

func BenchmarkAdd128(b *testing.B) {
	x, y := benchOperands()
	for i := 0; i < b.N; i++ {
		sinkI, _ = Add128(x, y)
	}
}

func BenchmarkAddBig(b *testing.B) {
	x, y := benchOperands()
	bx, by := x.Big(), y.Big()
	for i := 0; i < b.N; i++ {
		sinkB = new(big.Int).Add(bx, by)
	}
}

func BenchmarkMul128(b *testing.B) {
	x, _ := ParseWide("1234567890123456.78", 2)
	y, _ := ParseWide("98765432109876.54", 2)
	for i := 0; i < b.N; i++ {
		sinkI, _ = Mul128(x, y)
	}
}

func BenchmarkMulBig(b *testing.B) {
	x, _ := ParseWide("1234567890123456.78", 2)
	y, _ := ParseWide("98765432109876.54", 2)
	bx, by := x.Big(), y.Big()
	for i := 0; i < b.N; i++ {
		sinkB = new(big.Int).Mul(bx, by)
	}
}

func BenchmarkArithAddWide(b *testing.B) {
	x, y := benchOperands()
	na, nb := Number{x, 2, 38}, Number{y, 2, 20}
	for i := 0; i < b.N; i++ {
		sinkN, _ = Arith('+', na, nb)
	}
}

func BenchmarkArithAddWideBig(b *testing.B) {
	x, y := benchOperands()
	bx, by := x.Big(), y.Big()
	for i := 0; i < b.N; i++ {
		sinkB = arithBig('+', bx, 2, by, 2, 2)
	}
}

func BenchmarkArithDivWide(b *testing.B) {
	x, y := benchOperands()
	na, nb := Number{x, 2, 38}, Number{y, 2, 20}
	for i := 0; i < b.N; i++ {
		sinkN, _ = Arith('/', na, nb)
	}
}

func BenchmarkArithDivWideBig(b *testing.B) {
	x, y := benchOperands()
	bx, by := x.Big(), y.Big()
	for i := 0; i < b.N; i++ {
		sinkB = arithBig('/', bx, 2, by, 2, 6)
	}
}

func BenchmarkAddInt64(b *testing.B) {
	for i := 0; i < b.N; i++ {
		sinkI64, _ = Add(int64(i), 12345)
	}
}
