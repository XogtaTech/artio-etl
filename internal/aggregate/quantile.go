package aggregate

// A port of Spark's QuantileSummaries, the Greenwald-Khanna sketch behind
// percentile_approx.
//
// Source: Apache Spark,
// sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/util/QuantileSummaries.scala,
// matched against Spark 4.2. Licensed under the Apache License, Version 2.0;
// see NOTICE.
//
// This is a port rather than an implementation of the paper. GK admits several
// correct realisations that answer different values for the same input at the
// same error bound, and the point here is to answer what the other engine
// answers. So the structure below follows Spark's
// catalyst/util/QuantileSummaries.scala closely enough that its choices survive:
// where a value is a matter of the algorithm the comment says so, and where it
// is a matter of Spark's particular arrangement the comment says that instead,
// because those are the lines that must not be tidied.
//
// The error bound is relative to rank, not value. With accuracy a, the answer
// is a value whose true rank is within count/a of the requested rank — it says
// nothing about how close the value is to the true percentile, which is why a
// low accuracy on a spread distribution can be far off in value terms while
// still being within bound.

import (
	"math"
	"sort"
)

// The two sizes Spark defaults to. headSize is how many raw values accumulate
// before they are folded into the sampled set; compressThreshold is how large
// that set may grow before it is compressed. Both matter for conformance: they
// decide *when* compression happens, and compression is lossy, so a port that
// buffers differently answers differently at the same accuracy.
const (
	defaultHeadSize          = 50000
	defaultCompressThreshold = 10000
)

// stat is one retained sample: its value, g — how many observations it stands
// for — and delta, the uncertainty in its rank.
type stat struct {
	value float64
	g     int64
	delta int64
}

// quantileSummaries retains enough of a stream to answer rank queries within a
// relative error, in space that does not grow with the stream.
type quantileSummaries struct {
	relativeError float64
	sampled       []stat
	count         int64
	head          []float64
	// headSorted says the caller already sorted head with the same sort
	// withHeadBufferInserted would use, so the sort can be skipped (the
	// streaming finish sorts a group once for median and for the sketch).
	headSorted bool
	// spare is the sample array the last fold replaced, kept so the next
	// fold, and the next group when the sketch is reused, builds into it
	// rather than allocating a new one.
	spare []stat
}

func newQuantileSummaries(relativeError float64) *quantileSummaries {
	return &quantileSummaries{relativeError: relativeError}
}

// insert buffers one observation, folding the buffer in and compressing when it
// grows past the thresholds. Spark inserts in exactly this order and only
// compresses when the *sampled* set is over threshold after a fold, not on every
// fold.
func (q *quantileSummaries) insert(x float64) {
	q.head = append(q.head, x)
	if len(q.head) >= defaultHeadSize {
		q.withHeadBufferInserted()
		if len(q.sampled) >= defaultCompressThreshold {
			q.compress()
		}
	}
}

// insertAll is insert over a run of observations, in order. The head fills to
// exactly the size at which insert would have folded it in, so the result is
// the same as inserting one at a time.
func (q *quantileSummaries) insertAll(xs []float64) {
	for len(xs) > 0 {
		take := min(defaultHeadSize-len(q.head), len(xs))
		q.head = append(q.head, xs[:take]...)
		xs = xs[take:]
		if len(q.head) >= defaultHeadSize {
			q.withHeadBufferInserted()
			if len(q.sampled) >= defaultCompressThreshold {
				q.compress()
			}
		}
	}
}

// withHeadBufferInserted merges the sorted buffer into the sampled set.
//
// The delta rule is Spark's and is the line most easily "corrected" into
// something wrong: a new sample takes delta 0 when it is the first sample in
// the new set, or when it is simultaneously the last of the buffer and past the
// end of the existing samples — that is, when it is a running minimum or the
// running maximum, whose ranks are known exactly. Everything else takes
// floor(2·relativeError·count) against the count *as it stands at that
// insertion*, not the final count.
func (q *quantileSummaries) withHeadBufferInserted() {
	if len(q.head) == 0 {
		return
	}
	// Sorted in place: the head is emptied below, and the samples copy values.
	sorted := q.head
	if !q.headSorted {
		sort.Float64s(sorted)
	}
	q.headSorted = false

	currentCount := q.count
	newSamples := q.spare[:0]
	if need := len(q.sampled) + len(sorted); cap(newSamples) < need {
		newSamples = make([]stat, 0, need)
	}
	sampleIdx := 0
	for opsIdx := 0; opsIdx < len(sorted); opsIdx++ {
		current := sorted[opsIdx]
		for sampleIdx < len(q.sampled) && q.sampled[sampleIdx].value <= current {
			newSamples = append(newSamples, q.sampled[sampleIdx])
			sampleIdx++
		}
		currentCount++
		var delta int64
		if len(newSamples) == 0 || (sampleIdx == len(q.sampled) && opsIdx == len(sorted)-1) {
			delta = 0
		} else {
			delta = int64(math.Floor(2 * q.relativeError * float64(currentCount)))
		}
		newSamples = append(newSamples, stat{value: current, g: 1, delta: delta})
	}
	for sampleIdx < len(q.sampled) {
		newSamples = append(newSamples, q.sampled[sampleIdx])
		sampleIdx++
	}
	q.spare = q.sampled[:0]
	q.sampled = newSamples
	q.count = currentCount
	q.head = q.head[:0]
}

// compress folds the buffer in and then merges adjacent samples whose combined
// weight stays inside the error budget.
func (q *quantileSummaries) compress() {
	q.withHeadBufferInserted()
	// compressInto builds into the spare array and the old samples become
	// the spare: with 1,400 groups of 1,400 values each the two arrays were
	// the per-group allocations of the finish.
	merged := compressInto(q.spare[:0], q.sampled, 2*q.relativeError*float64(q.count))
	q.spare = q.sampled[:0]
	q.sampled = merged
}

// compressInto walks the samples from the back, merging each into the running
// head while their combined weight stays under the threshold.
//
// Two boundaries are deliberate and both come from Spark: the walk stops at
// index 1 rather than 0, so the last element is never merged away, and the
// first element is prepended afterwards only when it is still distinct from
// what the walk ended on. Between them they keep the running minimum and
// maximum exact, which is what lets query answer the tails from the ends.
//
// It builds into res (emptied, and grown if too small) so a caller that owns
// a spare array allocates nothing; res must not alias samples.
func compressInto(res, samples []stat, mergeThreshold float64) []stat {
	if len(samples) == 0 {
		return nil
	}
	if cap(res) < len(samples) {
		res = make([]stat, 0, len(samples))
	}
	head := samples[len(samples)-1]
	for i := len(samples) - 2; i >= 1; i-- {
		sample := samples[i]
		if float64(sample.g+head.g+head.delta) < mergeThreshold {
			head.g += sample.g
			continue
		}
		res = append(res, head)
		head = sample
	}
	res = append(res, head)
	if currHead := samples[0]; currHead.value <= head.value && len(samples) > 1 {
		res = append(res, currHead)
	}
	// Built back to front.
	for i, j := 0, len(res)-1; i < j; i, j = i+1, j-1 {
		res[i], res[j] = res[j], res[i]
	}
	return res
}

// query answers the value at the given quantile, or false when nothing was
// inserted. compress must have run first.
//
// The rank convention is Spark's and is observable: rank = ceil(quantile*count),
// counting from one. On 1..10, quantile 0.25 is the third value and 0.75 the
// eighth — not an interpolation between neighbours, and not zero-indexed.
func (q *quantileSummaries) query(quantile float64) (float64, bool) {
	if len(q.sampled) == 0 {
		return 0, false
	}
	// The tails are answered from the retained extremes, whose ranks are exact.
	if quantile <= q.relativeError {
		return q.sampled[0].value, true
	}
	if quantile >= 1-q.relativeError {
		return q.sampled[len(q.sampled)-1].value, true
	}

	rank := int64(math.Ceil(quantile * float64(q.count)))
	targetError := q.relativeError * float64(q.count)
	var minRank int64
	for i := 0; i < len(q.sampled)-1; i++ {
		cur := q.sampled[i]
		minRank += cur.g
		maxRank := minRank + cur.delta
		if float64(maxRank)-targetError <= float64(rank) && float64(rank) <= float64(minRank)+targetError {
			return cur.value, true
		}
	}
	return q.sampled[len(q.sampled)-1].value, true
}
