package aggregate

import "math"

// The streaming statistics shared by the row path and the vector path.
//
// Both paths call these same methods, so the two round the same way. That
// matters on arm64, where the compiler may fuse a multiply and an add into one
// instruction when they are written in one expression, and the fused result
// differs from the separate one in the last bit. Every product below is
// converted to float64 before it is combined, which the language defines as a
// rounding point, so the answer no longer depends on how a caller inlines it.
// The sequence of operations is Spark's (CentralMomentAgg, Covariance, Corr).
//
// Source: Apache Spark, sql/catalyst/src/main/scala/org/apache/spark/sql/
// catalyst/expressions/aggregate/{CentralMomentAgg,Covariance,Corr}.scala,
// matched against Spark 4.2. Licensed under the Apache License, Version 2.0;
// see NOTICE.

// mom is the running state of a column's mean and central moments.
type mom struct {
	nf   int64   // non-null numeric count, which avg and variance divide by
	mean float64 // Welford's running mean
	m2   float64 // sum of squared deviations from the mean
	m3   float64 // third and fourth, kept only when hi is set on add
	m4   float64
}

// add takes one observation. hi arms the third and fourth moments, which
// skewness and kurtosis need and variance does not.
func (m *mom) add(f float64, hi bool) {
	m.nf++
	n := float64(m.nf)
	d := f - m.mean
	deltaN := d / n
	prevM2, prevM3 := m.m2, m.m3
	m.mean += deltaN
	term1 := float64(float64(d*deltaN) * (n - 1))
	m.m2 += term1
	if hi {
		a := float64(float64(term1*deltaN) * (n - 2))
		b := float64(float64(3*deltaN) * prevM2)
		m.m3 += a - b
		c := float64(float64(float64(term1*deltaN)*deltaN) * float64(float64(n*n)-float64(3*n)+3))
		e := float64(float64(float64(6*deltaN)*deltaN) * prevM2)
		g := float64(float64(4*deltaN) * prevM3)
		m.m4 += c + e - g
	}
}

// result is the answer to one of the moment aggregates, and whether it is
// NULL. The rules are the row path's: sample statistics need two values,
// population ones one, skewness and kurtosis need spread.
func (m *mom) result(fn string) (float64, bool) {
	if m.nf == 0 {
		return 0, true
	}
	switch fn {
	case "variance", "var_samp", "stddev", "stddev_samp":
		if m.nf < 2 {
			return 0, true
		}
		return finishMoment(m.m2/float64(m.nf-1), fn == "stddev" || fn == "stddev_samp"), false
	case "var_pop", "stddev_pop":
		return finishMoment(m.m2/float64(m.nf), fn == "stddev_pop"), false
	case "skewness":
		if m.m2 == 0 {
			return 0, true
		}
		return m.m3 * math.Sqrt(float64(m.nf)) / math.Pow(m.m2, 1.5), false
	case "kurtosis":
		if m.m2 == 0 {
			return 0, true
		}
		return float64(m.nf)*m.m4/(m.m2*m.m2) - 3, false
	}
	return 0, true
}

func finishMoment(v float64, sqrt bool) float64 {
	if v < 0 {
		v = 0 // guard the floating-point edge near zero variance
	}
	if sqrt {
		return math.Sqrt(v)
	}
	return v
}

// cov is Spark's streaming co-moment state for corr and covariance.
type cov struct {
	cn                          float64
	cxAvg, cyAvg, cck, cxm, cym float64
}

// add is Spark's update: ck += dx*(y - newYAvg), xMk += dx*(x - newXAvg),
// yMk += dy*(y - newYAvg). A plain aggregate evaluates exactly this (a
// rewrite that merges row by row, which Spark's planner uses when DISTINCT and
// plain aggregates share a query, associates the products differently and
// lands elsewhere in the ninth digit on columns around 1e9).
func (a *cov) add(x, y float64) {
	n1 := a.cn + 1.0
	dx := x - a.cxAvg
	dxN := dx / n1
	dy := y - a.cyAvg
	dyN := dy / n1
	newX := a.cxAvg + dxN
	newY := a.cyAvg + dyN
	a.cck += float64(dx * (y - newY))
	a.cxm += float64(dx * (x - newX))
	a.cym += float64(dy * (y - newY))
	a.cxAvg, a.cyAvg, a.cn = newX, newY, n1
}

// result answers corr, covar_pop or covar_samp, and whether it is NULL.
func (a *cov) result(fn string) (float64, bool) {
	switch fn {
	case "covar_pop":
		if a.cn == 0 {
			return 0, true
		}
		return a.cck / a.cn, false
	case "covar_samp":
		if a.cn < 2 {
			return 0, true
		}
		return a.cck / (a.cn - 1), false
	}
	if a.cn < 2 {
		return 0, true
	}
	return a.cck / math.Sqrt(a.cxm*a.cym), false
}
