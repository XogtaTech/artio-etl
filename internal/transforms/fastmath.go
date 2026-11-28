package transforms

import (
	"strconv"

	"github.com/xogtatech/artio-etl/internal/decimal"
)

// roundFloatFast rounds a double to scale places (0 to 17) on the digits of its
// shortest decimal form, the same operand roundFloatExact reads, without
// building a rational: the digits are cut at the scale, a decision to round the
// last one up is taken from the digit after it, and the result is parsed back,
// which is the correctly rounded double of the exact decimal — what the
// rational's Float64 gives. ok is false for the cases left to the exact path.
func roundFloatFast(x float64, scale int, mode decimal.Rounding) (float64, bool) {
	if scale < 0 || scale > 17 {
		return 0, false
	}
	if x == 0 {
		return 0, true // the rational has no negative zero
	}
	var buf [48]byte
	b := strconv.AppendFloat(buf[:0], x, 'f', -1, 64)
	neg := b[0] == '-'
	if neg {
		b = b[1:]
	}
	dot := -1
	for i, c := range b {
		if c == '.' {
			dot = i
			break
		}
	}
	if dot < 0 || len(b)-dot-1 <= scale {
		return x, true // nothing past the scale to round away
	}
	cut := dot + 1 + scale
	if scale == 0 {
		cut = dot
	}
	rest := b[dot+1+scale:]
	up := false
	switch d := rest[0]; {
	case d > '5':
		up = true
	case d == '5':
		for _, c := range rest[1:] {
			if c != '0' {
				up = true
				break
			}
		}
		if !up { // an exact tie
			if mode == decimal.HalfUp {
				up = true
			} else {
				last := b[cut-1]
				if last == '.' {
					last = b[cut-2]
				}
				up = (last-'0')&1 == 1
			}
		}
	}
	kept := append([]byte(nil), b[:cut]...)
	if up {
		i := len(kept) - 1
		for ; i >= 0; i-- {
			if kept[i] == '.' {
				continue
			}
			if kept[i] == '9' {
				kept[i] = '0'
				continue
			}
			kept[i]++
			break
		}
		if i < 0 {
			kept = append([]byte{'1'}, kept...)
		}
	}
	f, err := strconv.ParseFloat(string(kept), 64)
	if err != nil {
		return 0, false
	}
	if neg {
		f = -f
	}
	if f == 0 {
		return 0, true
	}
	return f, true
}
