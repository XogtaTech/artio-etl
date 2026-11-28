package runner

import (
	"errors"
	"fmt"
	"iter"
	"log"
	"sync"

	"github.com/xogtatech/artio-etl/internal/aggregate"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
)

// streamAggregates is the switch the benchmark harness flips to compare with
// the frame path; a pipeline has no reason to.
var streamAggregates = true

// streamAggregate groups a node's rows as they arrive and applies its HAVING.
//
// The frame path collects the join's (or generator's) whole output and then
// groups it, which for an exploded ten-million-row frame is the memory and the
// copy the aggregate was spending its time on. Here each morsel is hashed on
// the projection pool (Prepare) and then handed, in order, to the partition
// workers of a StreamingAggregator, which fold it into group state and let it
// go: what is held is the groups, not the rows. The answer is the frame
// path's to the bit (internal/aggregate/streaming.go says why).
//
// The returned code names the failure when there is one: the stream's own
// errors keep the code the stage that produced them would have had.
func streamAggregate(in frame.Stream, fields []frame.Field, j contract.Join) (frame.Stream, []frame.Field, string, error) {
	specs := make([]aggregate.Spec, len(j.Aggregates))
	for i, a := range j.Aggregates {
		specs[i] = aggregateSpec(a)
	}
	agg, err := aggregate.NewStreamingAggregator(fields, j.GroupBy, specs, 0)
	if err != nil {
		return nil, nil, "AGGREGATE_FAILED", err
	}
	defer agg.Close()
	keep, err := filterFunc(fields, j.Filters)
	if err != nil {
		return nil, nil, "FILTER_FAILED", err
	}

	// The first few batches pulled are kept so a refusal in them can be
	// answered by the frame path over the same rows. Once retainBatches have
	// been folded (or retainBytes pulled) the recorder lets go of everything
	// and a refusal is a typed failure: holding the input is what streaming
	// exists to avoid, and the stream cannot be re-read here, because it is a
	// join's (or a generator's) output, not a source.
	rec := &recorder{}
	next, stop := iter.Pull2(in)
	defer stop()
	src := func(yield func(*frame.Frame, error) bool) {
		for {
			b, err, ok := next()
			if !ok {
				return
			}
			if err == nil {
				rec.add(b)
			}
			if !yield(b, err) {
				return
			}
		}
	}

	var upstream error
	prepared := parallelMapOf(src, projectWorkers(), func(b *frame.Frame) (*aggregate.Routed, error) {
		// The node's filters (a WHERE) and the hashing of what survives are
		// one pass over the morsel, on one worker.
		if keep != nil {
			var err error
			if b, err = keep(b); err != nil {
				return nil, &filterError{err}
			}
		}
		r, err := agg.Prepare(b)
		if err != nil {
			return nil, &aggregateError{err}
		}
		return r, nil
	})
	fed := 0
	for r, err := range prepared {
		if err != nil {
			upstream = err
			break
		}
		if err := agg.FeedPrepared(r); err != nil {
			return nil, nil, "AGGREGATE_FAILED", err
		}
		if fed++; fed == retainBatches {
			rec.release()
		}
	}
	if upstream != nil {
		var ae *aggregateError
		var fe *filterError
		var gf *gateFailure
		var exceeded *memory.Exceeded
		switch {
		case errors.As(upstream, &ae) && errors.Is(ae.err, aggregate.ErrNotStreamable) && rec.held():
			log.Printf("aggregate %s: streaming refused (%v); grouping the collected rows on the frame path", j.Name, ae.err)
			f, code, err := fallbackAggregate(rec, next, keep, fields, j, specs)
			if err != nil {
				return nil, nil, code, err
			}
			return frame.Of(f), f.Fields, "", nil
		case errors.As(upstream, &ae) && errors.Is(ae.err, aggregate.ErrNotStreamable):
			return nil, nil, "AGGREGATE_FAILED", fmt.Errorf("aggregate %s: streaming refused after %d batches, past the %d the frame-path fallback holds: %w",
				j.Name, fed, retainBatches, ae.err)
		case errors.As(upstream, &ae):
			return nil, nil, "AGGREGATE_FAILED", ae.err
		case errors.As(upstream, &fe):
			return nil, nil, "FILTER_FAILED", fe.err
		case errors.As(upstream, &gf):
			return nil, nil, gf.code, upstream
		case errors.As(upstream, &exceeded):
			return nil, nil, "MEMORY_BUDGET_EXCEEDED", upstream
		case j.Type != "passthrough":
			return nil, nil, "JOIN_FAILED", upstream
		}
		return nil, nil, "READ_FAILED", upstream
	}
	// The groups come out a partition at a time, as each is finished, so the
	// node downstream (a target, usually) works while the rest finish. HAVING
	// reads the grouped output, so it runs here and can name an aggregate's
	// alias; it is a row's own question, so per batch is the same answer.
	out := agg.FinishStream()
	if len(j.Having) > 0 {
		var err error
		if out, err = filterStream(agg.Fields(), out, j.Having); err != nil {
			return nil, nil, "HAVING_FAILED", err
		}
	}
	return out, agg.Fields(), "", nil
}

// aggregateError marks an error raised by the aggregate's own stage, so it is
// not taken for the upstream's.
type aggregateError struct{ err error }

func (e *aggregateError) Error() string { return e.err.Error() }
func (e *aggregateError) Unwrap() error { return e.err }

// filterError marks an error raised by the node's own filters.
type filterError struct{ err error }

func (e *filterError) Error() string { return e.err.Error() }
func (e *filterError) Unwrap() error { return e.err }

// The fallback holds at most retainBatches batches, and no more than
// retainBytes, from the start of the stream. Every way the streaming
// aggregator refuses a batch (a column of mixed cell kinds, a date key that is
// not a midnight) is a property of the data, so cannot be known before the
// first batch; but such columns arise from the source's first rows (a widened
// column stays widened), so a refusal is nearly always in the first batch.
const (
	retainBatches = 4
	retainBytes   = 64 << 20
)

// recorder keeps the batches pulled until release. It is written by the
// source's puller and released by the feeding loop, hence the lock.
type recorder struct {
	mu       sync.Mutex
	batches  []*frame.Frame
	bytes    int64
	released bool
}

func (r *recorder) add(b *frame.Frame) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.released {
		return
	}
	if r.bytes += b.Bytes(); r.bytes > retainBytes {
		r.released, r.batches = true, nil
		return
	}
	r.batches = append(r.batches, b)
}

// release drops everything held and stops recording.
func (r *recorder) release() {
	r.mu.Lock()
	r.released, r.batches = true, nil
	r.mu.Unlock()
}

// held reports whether the recorder still has every batch pulled so far.
func (r *recorder) held() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return !r.released
}

// fallbackAggregate groups the rows already pulled and the rest of the
// stream on the frame path, which is what the engine did before streaming.
func fallbackAggregate(rec *recorder, next func() (*frame.Frame, error, bool), keep func(*frame.Frame) (*frame.Frame, error),
	fields []frame.Field, j contract.Join, specs []aggregate.Spec) (*frame.Frame, string, error) {
	rec.mu.Lock()
	all := append([]*frame.Frame(nil), rec.batches...)
	rec.batches = nil
	rec.mu.Unlock()
	for {
		b, err, ok := next()
		if !ok {
			break
		}
		if err != nil {
			return nil, "READ_FAILED", err
		}
		all = append(all, b)
	}
	rest := func(yield func(*frame.Frame, error) bool) {
		for _, b := range all {
			if keep != nil {
				var err error
				if b, err = keep(b); err != nil {
					yield(nil, &filterError{err})
					return
				}
			}
			if !yield(b, nil) {
				return
			}
		}
	}
	f, err := frame.Collect(rest)
	if err != nil {
		return nil, "FILTER_FAILED", err
	}
	if f == nil {
		f = frame.New(fields)
	}
	result, err := aggregate.ApplyWith(f, j.GroupBy, specs, 0)
	if err != nil {
		return nil, "AGGREGATE_FAILED", err
	}
	if len(j.Having) > 0 {
		if result, err = applyFilters(result, j.Having); err != nil {
			return nil, "HAVING_FAILED", err
		}
	}
	return result, "", nil
}
