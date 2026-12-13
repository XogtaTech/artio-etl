package decimal

import (
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"
)

// The 128-bit counterparts of Parse, Format, Rescale, Round, Compare and
// Float. Each agrees with its int64 twin wherever both apply; the property
// tests hold them to that.

// ParseWide reads a decimal literal into a 128-bit unscaled value at scale,
// exactly or not at all: more fractional digits than the scale carries are
// refused unless they are zeros, and more than 38 digits overflow.
func ParseWide(text string, scale int32) (Int128, error) {
	s := strings.TrimSpace(text)
	if s == "" {
		return Int128{}, errors.New("decimal: empty")
	}
	neg := false
	switch s[0] {
	case '+':
		s = s[1:]
	case '-':
		neg, s = true, s[1:]
	}
	if s == "" {
		return Int128{}, fmt.Errorf("decimal: %q is a sign and nothing else", text)
	}
	intPart, fracPart, _ := strings.Cut(s, ".")
	if len(fracPart) > int(scale) {
		if strings.TrimRight(fracPart[scale:], "0") != "" {
			return Int128{}, fmt.Errorf(
				"decimal: %q needs %d decimal places, the column holds %d",
				text, len(strings.TrimRight(fracPart, "0")), scale)
		}
		fracPart = fracPart[:scale]
	}
	if intPart == "" && fracPart == "" {
		return Int128{}, fmt.Errorf("decimal: %q has no digits", text)
	}
	var m u128
	digits := 0
	add := func(part string) error {
		for i := 0; i < len(part); i++ {
			c := part[i]
			if c < '0' || c > '9' {
				return fmt.Errorf("decimal: %q is not a number", text)
			}
			if m.isZero() && c == '0' {
				continue
			}
			digits++
			if digits > MaxPrecision {
				return ErrOverflow
			}
			m, _ = m.mul64(10)
			m, _ = m.add(u128{0, uint64(c - '0')})
		}
		return nil
	}
	if err := add(intPart); err != nil {
		return Int128{}, err
	}
	if err := add(fracPart); err != nil {
		return Int128{}, err
	}
	for i := len(fracPart); i < int(scale); i++ {
		if m.isZero() {
			continue
		}
		digits++
		if digits > MaxPrecision {
			return Int128{}, ErrOverflow
		}
		m, _ = m.mul64(10)
	}
	v, _ := signed(m, neg)
	return v, nil
}

// FormatWide renders a 128-bit unscaled value at a scale, exactly.
func FormatWide(u Int128, scale int32) string {
	if u.IsInt64() {
		return Format(u.Int64(), scale)
	}
	digits := u.String()
	if scale <= 0 {
		return digits
	}
	sign := ""
	if digits[0] == '-' {
		sign, digits = "-", digits[1:]
	}
	if len(digits) <= int(scale) {
		digits = strings.Repeat("0", int(scale)-len(digits)+1) + digits
	}
	cut := len(digits) - int(scale)
	return sign + digits[:cut] + "." + digits[cut:]
}

// RescaleWide moves a value between scales without losing anything: up
// multiplies (ErrOverflow past 38 digits), down is refused unless the digits
// dropped are zeros.
func RescaleWide(u Int128, from, to int32) (Int128, error) {
	switch {
	case from == to:
		return u, nil
	case to > from:
		v, ok := u.MulPow10(to - from)
		if !ok || !v.FitsPrecision(MaxPrecision) {
			return Int128{}, ErrOverflow
		}
		return v, nil
	default:
		shift := from - to
		if shift > MaxPrecision {
			if u.IsZero() {
				return u, nil
			}
			return Int128{}, fmt.Errorf("decimal: cannot drop %d places without loss", shift)
		}
		q, r := QuoRem128(u, Pow10(shift))
		if !r.IsZero() {
			return Int128{}, fmt.Errorf("decimal: %s does not fit at scale %d",
				FormatWide(u, from), to)
		}
		return q, nil
	}
}

// RoundWide moves a value to a new scale, rounding what will not fit. A
// widening is exact and defers to RescaleWide.
func RoundWide(u Int128, from, to int32, mode Rounding) (Int128, error) {
	if to >= from {
		return RescaleWide(u, from, to)
	}
	return u.RoundPow10(from-to, mode), nil
}

// CompareWide orders two values that may be at different scales. It cannot
// fail: when lifting one side to the other's scale would pass 128 bits, the
// integer parts are compared first and only the fractions are lifted.
func CompareWide(a Int128, sa int32, b Int128, sb int32) int {
	if sa == sb {
		return a.Cmp(b)
	}
	if sa < sb {
		if lifted, ok := a.MulPow10(sb - sa); ok {
			return lifted.Cmp(b)
		}
	} else if lifted, ok := b.MulPow10(sa - sb); ok {
		return a.Cmp(lifted)
	}
	x := new(big.Int).Mul(a.Big(), Pow10(sb).Big())
	return x.Cmp(new(big.Int).Mul(b.Big(), Pow10(sa).Big()))
}

// FloatWide is the lossy reading, correctly rounded to the nearest double.
func FloatWide(u Int128, scale int32) float64 {
	if u.IsInt64() {
		return Float(u.Int64(), scale)
	}
	f, _ := strconv.ParseFloat(u.String()+"e"+strconv.Itoa(int(-scale)), 64)
	return f
}
