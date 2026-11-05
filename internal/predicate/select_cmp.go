package predicate

import (
	"math/bits"

	"github.com/xogtatech/snook-etl/internal/frame"
)

// Tight loops for a column against a literal. The generic form of these was a
// null test, a three-way comparison and a string switch on the operator for
// every cell; here the operator is chosen once, the comparison is the Go
// operator itself, and the nulls (which are rare) are written over the result
// afterwards by walking the bitmap's set bits.

func b2t(b bool) truth {
	if b {
		return tvTrue
	}
	return tvFalse
}

// unknownWhereNull marks m's cells unknown wherever the column is null.
func unknownWhereNull(m []truth, nulls []uint64) {
	for w, word := range nulls {
		for word != 0 {
			i := w<<6 + bits.TrailingZeros64(word)
			word &= word - 1
			if i < len(m) {
				m[i] = tvUnknown
			}
		}
	}
}

// cmpIntLit compares each packed integer with lit under op. It reports false
// for an operator it does not know, having written nothing.
func cmpIntLit(m []truth, vals []int64, lit int64, op string) bool {
	m = m[:len(vals)]
	switch op {
	case "=":
		for i, v := range vals {
			m[i] = b2t(v == lit)
		}
	case "!=":
		for i, v := range vals {
			m[i] = b2t(v != lit)
		}
	case ">":
		for i, v := range vals {
			m[i] = b2t(v > lit)
		}
	case ">=":
		for i, v := range vals {
			m[i] = b2t(v >= lit)
		}
	case "<":
		for i, v := range vals {
			m[i] = b2t(v < lit)
		}
	case "<=":
		for i, v := range vals {
			m[i] = b2t(v <= lit)
		}
	default:
		return false
	}
	return true
}

// opBits is which of the three orderings (less, equal, greater: bits 0, 1, 2)
// satisfy op.
func opBits(op string) (uint8, bool) {
	switch op {
	case "=":
		return 2, true
	case "!=":
		return 5, true
	case ">":
		return 4, true
	case ">=":
		return 6, true
	case "<":
		return 1, true
	case "<=":
		return 3, true
	}
	return 0, false
}

// holds reports whether an ordering (-1, 0, 1) is one of those in bits.
func holds(b uint8, ord int) truth { return truth((b >> uint(ord+1)) & 1) }

// cmpFloatLit compares each packed double with lf in the engine's order (NaN
// equal to itself and above every number).
func cmpFloatLit(m []truth, vals []int64, lf float64, op string) bool {
	b, ok := opBits(op)
	if !ok {
		return false
	}
	m = m[:len(vals)]
	for i, v := range vals {
		m[i] = holds(b, cmpFloat64(frame.UnpackFloat(v), lf))
	}
	return true
}

// cmpTextLit compares each string with lit.
func cmpTextLit(m []truth, vals []string, lit, op string) bool {
	b, ok := opBits(op)
	if !ok {
		return false
	}
	m = m[:len(vals)]
	switch op {
	case "=":
		for i, s := range vals {
			m[i] = b2t(s == lit)
		}
	case "!=":
		for i, s := range vals {
			m[i] = b2t(s != lit)
		}
	default:
		for i, s := range vals {
			m[i] = holds(b, compareText(s, lit))
		}
	}
	return true
}
