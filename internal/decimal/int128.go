package decimal

// A 128-bit signed integer: the unscaled value of a decimal wider than 18
// digits.
//
// Thirty-eight decimal digits need 127 bits (10^38 < 2^127), so every value of
// a DECIMAL(38,s) fits with the sign to spare. This is the same width Parquet
// and Iceberg use for a wide decimal (a 16-byte big-endian two's-complement
// FIXED_LEN_BYTE_ARRAY), so a value read from a file and written to another
// is never widened or narrowed on the way.
//
// Why a pair of words and not math/big. A big.Int is a pointer to a slice:
// every arithmetic result allocates, and the allocation is most of the cost
// (BenchmarkAdd128 against BenchmarkAddBig in int128_test.go measures it). A
// pair of words is a value: it lives in registers, copies like an int, and the
// operations below are a handful of instructions each built on math/bits.
// math/big is kept for the one operation where a 128-bit intermediate is not
// always enough — a quotient whose numerator must be scaled past 38 digits —
// and as the reference the property tests check this file against.
//
// The algorithms are the schoolbook ones: carry-propagating addition, a
// product assembled from 64x64->128 partial products (math/bits.Mul64), and
// division by a normalised two-word divisor estimated with math/bits.Div64, as
// described in Hacker's Delight (H. S. Warren, 2nd ed., section 9-5,
// "divlu"). math/bits is the Go standard library (BSD licence); nothing here
// is copied from another project.

import (
	"math"
	"math/big"
	"math/bits"
)

// Int128 is a signed 128-bit integer in two's complement.
type Int128 struct {
	Hi int64
	Lo uint64
}

// I128 widens an int64.
func I128(v int64) Int128 { return Int128{Hi: v >> 63, Lo: uint64(v)} } // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length

// IsInt64 reports whether the value fits an int64.
func (x Int128) IsInt64() bool { return x.Hi == int64(x.Lo)>>63 } // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length

// Int64 is the low word read as a signed integer; meaningful when IsInt64.
func (x Int128) Int64() int64 { return int64(x.Lo) } // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length

// Sign is -1, 0 or +1.
func (x Int128) Sign() int {
	switch {
	case x.Hi < 0:
		return -1
	case x.Hi == 0 && x.Lo == 0:
		return 0
	}
	return 1
}

// IsZero reports whether x is zero.
func (x Int128) IsZero() bool { return x.Hi == 0 && x.Lo == 0 }

// Neg is -x. Decimal values never reach -2^127, the one value without a
// negation.
func (x Int128) Neg() Int128 {
	lo := ^x.Lo + 1
	hi := ^x.Hi
	if lo == 0 {
		hi++
	}
	return Int128{Hi: hi, Lo: lo}
}

// Cmp orders two values: -1, 0 or +1.
func (x Int128) Cmp(y Int128) int {
	switch {
	case x.Hi < y.Hi:
		return -1
	case x.Hi > y.Hi:
		return 1
	case x.Lo < y.Lo:
		return -1
	case x.Lo > y.Lo:
		return 1
	}
	return 0
}

// Add128 is x+y, and false when the sum leaves the 128-bit range.
func Add128(x, y Int128) (Int128, bool) {
	lo, carry := bits.Add64(x.Lo, y.Lo, 0)
	hi := x.Hi + y.Hi + int64(carry) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	// Signed overflow: both operands share a sign the result does not.
	if (x.Hi >= 0) == (y.Hi >= 0) && (hi >= 0) != (x.Hi >= 0) {
		return Int128{}, false
	}
	return Int128{Hi: hi, Lo: lo}, true
}

// Sub128 is x-y, and false on overflow.
func Sub128(x, y Int128) (Int128, bool) {
	lo, borrow := bits.Sub64(x.Lo, y.Lo, 0)
	hi := x.Hi - y.Hi - int64(borrow) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	if (x.Hi >= 0) != (y.Hi >= 0) && (hi >= 0) != (x.Hi >= 0) {
		return Int128{}, false
	}
	return Int128{Hi: hi, Lo: lo}, true
}

// u128 is an unsigned magnitude.
type u128 struct{ hi, lo uint64 }

func (x Int128) mag() (u128, bool) {
	if x.Hi < 0 {
		n := x.Neg()
		return u128{uint64(n.Hi), n.Lo}, true // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	}
	return u128{uint64(x.Hi), x.Lo}, false
}

// signed rebuilds a value from a magnitude and a sign; false when the
// magnitude does not fit 127 bits.
func signed(m u128, neg bool) (Int128, bool) {
	if m.hi>>63 != 0 {
		return Int128{}, false
	}
	v := Int128{Hi: int64(m.hi), Lo: m.lo} // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	if neg {
		v = v.Neg()
	}
	return v, true
}

func (a u128) cmp(b u128) int {
	switch {
	case a.hi < b.hi:
		return -1
	case a.hi > b.hi:
		return 1
	case a.lo < b.lo:
		return -1
	case a.lo > b.lo:
		return 1
	}
	return 0
}

func (a u128) sub(b u128) u128 {
	lo, borrow := bits.Sub64(a.lo, b.lo, 0)
	return u128{a.hi - b.hi - borrow, lo}
}

func (a u128) add(b u128) (u128, bool) {
	lo, c := bits.Add64(a.lo, b.lo, 0)
	hi, c2 := bits.Add64(a.hi, b.hi, c)
	return u128{hi, lo}, c2 == 0
}

// mul is a*b, and false when the product needs more than 128 bits.
func (a u128) mul(b u128) (u128, bool) {
	if a.hi != 0 && b.hi != 0 {
		return u128{}, false
	}
	hi, lo := bits.Mul64(a.lo, b.lo)
	// One of the cross terms is zero; the other lands in the high word.
	cross := a.hi
	other := b.lo
	if cross == 0 {
		cross, other = b.hi, a.lo
	}
	if cross != 0 {
		ch, cl := bits.Mul64(cross, other)
		if ch != 0 {
			return u128{}, false
		}
		var c uint64
		hi, c = bits.Add64(hi, cl, 0)
		if c != 0 {
			return u128{}, false
		}
	}
	return u128{hi, lo}, true
}

// mul64 is a*b for a one-word b, and false on overflow.
func (a u128) mul64(b uint64) (u128, bool) {
	hh, hl := bits.Mul64(a.hi, b)
	lh, ll := bits.Mul64(a.lo, b)
	if hh != 0 {
		return u128{}, false
	}
	hi, c := bits.Add64(hl, lh, 0)
	if c != 0 {
		return u128{}, false
	}
	return u128{hi, ll}, true
}

// quoRem64 divides by a one-word divisor.
func (a u128) quoRem64(d uint64) (u128, uint64) {
	qh := a.hi / d
	r := a.hi % d
	ql, r := bits.Div64(r, a.lo, d)
	return u128{qh, ql}, r
}

// quoRem divides two magnitudes, truncating. The two-word divisor case is
// Hacker's Delight's: normalise the divisor so its top bit is set, estimate
// the one-word quotient from the top words with Div64, and correct the
// estimate by at most one.
func (a u128) quoRem(d u128) (u128, u128) {
	if d.hi == 0 {
		q, r := a.quoRem64(d.lo)
		return q, u128{0, r}
	}
	n := uint(bits.LeadingZeros64(d.hi))
	// d shifted left by n: its top word.
	d1 := d.hi<<n | d.lo>>(64-n)
	if n == 0 {
		d1 = d.hi
	}
	// a shifted right by one, so the estimate cannot overflow Div64.
	a1 := u128{a.hi >> 1, a.hi<<63 | a.lo>>1}
	q1, _ := bits.Div64(a1.hi, a1.lo, d1)
	q1 >>= 63 - n
	if q1 != 0 {
		q1--
	}
	q := u128{0, q1}
	prod, _ := d.mul64(q1)
	r := a.sub(prod)
	if r.cmp(d) >= 0 {
		q.lo++
		r = r.sub(d)
	}
	return q, r
}

// pow10x holds 10^0 through 10^38 as magnitudes.
var pow10x = func() [39]u128 {
	var t [39]u128
	t[0] = u128{0, 1}
	for i := 1; i < len(t); i++ {
		t[i], _ = t[i-1].mul64(10)
	}
	return t
}()

// Pow10 is 10^n for n in 0..38.
func Pow10(n int32) Int128 {
	m := pow10x[n]
	return Int128{Hi: int64(m.hi), Lo: m.lo} // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
}

// Digits is the number of decimal digits in |x|; zero has one.
func (x Int128) Digits() int32 {
	m, _ := x.mag()
	// The bit length bounds the digit count to two candidates; one comparison
	// settles it.
	bl := 128 - bits.LeadingZeros64(m.hi)
	if m.hi == 0 {
		bl = 64 - bits.LeadingZeros64(m.lo)
	}
	d := int32(bl*1233>>12) + 1 // #nosec G115 -- floor(bl*log10(2)) + 1, with bl at most 128
	if d > 39 {
		d = 39
	}
	if d >= 1 && m.cmp(pow10x[d-1]) < 0 {
		d--
	}
	if d < 1 {
		d = 1
	}
	return d
}

// FitsPrecision reports whether |x| < 10^p.
func (x Int128) FitsPrecision(p int32) bool {
	if p >= 39 {
		return true
	}
	m, _ := x.mag()
	return m.cmp(pow10x[p]) < 0
}

// MulPow10 is x * 10^n, and false on overflow.
func (x Int128) MulPow10(n int32) (Int128, bool) {
	if n == 0 || x.IsZero() {
		return x, true
	}
	if n < 0 || n > 38 {
		return Int128{}, false
	}
	m, neg := x.mag()
	p, ok := m.mul(pow10x[n])
	if !ok {
		return Int128{}, false
	}
	return signed(p, neg)
}

// Mul128 is x*y, and false on overflow.
func Mul128(x, y Int128) (Int128, bool) {
	a, an := x.mag()
	b, bn := y.mag()
	p, ok := a.mul(b)
	if !ok {
		return Int128{}, false
	}
	return signed(p, an != bn)
}

// QuoRem128 is the truncated quotient and remainder (the remainder takes the
// dividend's sign, as Java's and Spark's do). y must not be zero.
func QuoRem128(x, y Int128) (Int128, Int128) {
	a, an := x.mag()
	b, bn := y.mag()
	q, r := a.quoRem(b)
	qv, _ := signed(q, an != bn)
	rv, _ := signed(r, an)
	return qv, rv
}

// RoundPow10 divides x by 10^n and rounds what is dropped: the step that
// brings a result to a narrower scale. Values are bounded by 10^38, so the
// result always fits.
func (x Int128) RoundPow10(n int32, mode Rounding) Int128 {
	if n <= 0 || x.IsZero() {
		return x
	}
	if n > 38 {
		// Every digit is dropped and |x| < 10^38 is under half of 10^n.
		return Int128{}
	}
	m, neg := x.mag()
	d := pow10x[n]
	q, r := m.quoRem(d)
	if !r.isZero() {
		twice, ok := r.add(r)
		c := 1
		if ok {
			c = twice.cmp(d)
		}
		if c > 0 || (c == 0 && (mode == HalfUp || q.lo&1 == 1)) {
			q, _ = q.add(u128{0, 1})
		}
	}
	v, _ := signed(q, neg)
	return v
}

// FloorPow10 divides by 10^n rounding toward negative infinity (up toward
// positive infinity when ceil is set).
func (x Int128) FloorPow10(n int32, ceil bool) Int128 {
	if n <= 0 {
		return x
	}
	if n > 38 {
		switch {
		case x.Sign() < 0 && !ceil:
			return I128(-1)
		case x.Sign() > 0 && ceil:
			return I128(1)
		}
		return Int128{}
	}
	q, r := QuoRem128(x, Pow10(n))
	if !r.IsZero() {
		if !ceil && r.Sign() < 0 {
			q, _ = Sub128(q, I128(1))
		}
		if ceil && r.Sign() > 0 {
			q, _ = Add128(q, I128(1))
		}
	}
	return q
}

func (a u128) isZero() bool { return a.hi == 0 && a.lo == 0 }

// Big is x as a big.Int.
func (x Int128) Big() *big.Int {
	if x.IsInt64() {
		return big.NewInt(x.Int64())
	}
	m, neg := x.mag()
	b := new(big.Int).SetUint64(m.hi)
	b.Lsh(b, 64)
	b.Or(b, new(big.Int).SetUint64(m.lo))
	if neg {
		b.Neg(b)
	}
	return b
}

var (
	bigMaxI128 = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 127), big.NewInt(1))
	bigMinI128 = new(big.Int).Neg(new(big.Int).Lsh(big.NewInt(1), 127))
	bigMask64  = new(big.Int).SetUint64(math.MaxUint64)
)

// FromBig narrows a big.Int; false when it does not fit 128 bits.
func FromBig(b *big.Int) (Int128, bool) {
	if b.IsInt64() {
		return I128(b.Int64()), true
	}
	if b.Cmp(bigMaxI128) > 0 || b.Cmp(bigMinI128) < 0 {
		return Int128{}, false
	}
	m := new(big.Int).Abs(b)
	lo := new(big.Int).And(m, bigMask64).Uint64()
	hi := new(big.Int).Rsh(m, 64).Uint64()
	return signed(u128{hi, lo}, b.Sign() < 0)
}

// FromParts rebuilds a value from the two words a frame.Value carries: the
// low word as a signed int64 and the high word as what that int64 leaves
// over, so value = hi*2^64 + lo. hi is zero exactly when the value fits an
// int64, which is what lets every narrow decimal keep hi == 0 and every
// piece of code that reads only the low word stay right for them.
func FromParts(hi, lo int64) Int128 {
	if lo < 0 {
		hi--
	}
	return Int128{Hi: hi, Lo: uint64(lo)} // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
}

// Parts is FromParts's inverse.
func (x Int128) Parts() (hi, lo int64) {
	lo = int64(x.Lo) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	hi = x.Hi
	if lo < 0 {
		hi++
	}
	return hi, lo
}

// String is the integer in base ten.
func (x Int128) String() string {
	if x.IsInt64() {
		return itoa(x.Int64())
	}
	m, neg := x.mag()
	var buf [41]byte
	i := len(buf)
	for !m.isZero() {
		var r uint64
		m, r = m.quoRem64(1e19)
		// Nineteen digits per step, zero-padded except for the leading chunk.
		for j := 0; j < 19; j++ {
			i--
			buf[i] = byte('0' + r%10)
			r /= 10
			if m.isZero() && r == 0 {
				break
			}
		}
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

func itoa(v int64) string {
	var buf [20]byte
	i := len(buf)
	u := uint64(v) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	if v < 0 {
		u = -u
	}
	for {
		i--
		buf[i] = byte('0' + u%10)
		u /= 10
		if u == 0 {
			break
		}
	}
	if v < 0 {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
