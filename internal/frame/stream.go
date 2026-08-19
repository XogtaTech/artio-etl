package frame

import (
	"iter"
	"sync"
)

// Stream is a sequence of frames, each a batch of rows, ending at the first
// error.
//
// This is the seam that lets a run's memory be a property of the plan rather
// than of the data. A frame is a finished result and costs what its rows cost;
// a stream is a promise to produce those rows a batch at a time, so an operator
// that consumes one and produces another holds a batch rather than a table. The
// budget in `internal/memory` bounds a join's hash table, which is the only
// thing a join can divide — everything else a run holds is inputs and outputs,
// and this is what bounds those.
//
// The error is carried in the sequence rather than returned, because a stream
// fails part-way through by nature: the tenth batch is where the database
// connection drops. A consumer stops at the first error and must not expect
// more batches after it.
//
//	for batch, err := range s {
//	    if err != nil {
//	        return err
//	    }
//	    ...
//	}
//
// Batches of one stream all carry the same schema. Nothing enforces it, because
// the enforcement would cost a comparison per batch to catch a bug that a
// producer would have to work at; operators read their column indexes from the
// first batch and use them for the rest.
type Stream = iter.Seq2[*Frame, error]

// Of presents a materialised frame as a stream of one batch.
//
// It is the adapter at the boundary of the code that has not been converted,
// and it bounds nothing: the frame is already whole. What it does is let a
// streaming operator be used before the thing feeding it streams.
func Of(f *Frame) Stream {
	return func(yield func(*Frame, error) bool) {
		yield(f, nil)
	}
}

// Batches presents a materialised frame as a stream of n-row batches.
//
// Like Of, this does not reduce what is held — the whole frame is already in
// memory and the batches are copies of parts of it. It exists so a streaming
// operator can be tested against batch boundaries, which is where an operator
// that carries state between rows goes wrong.
func Batches(f *Frame, n int) Stream {
	return func(yield func(*Frame, error) bool) {
		if n < 1 {
			n = 1
		}
		total := f.NumRows()
		for start := 0; start < total; start += n {
			end := start + n
			if end > total {
				end = total
			}
			batch := NewSized(f.Fields, end-start)
			for i := start; i < end; i++ {
				batch.AppendCells(0, f, i, nil)
			}
			if !yield(batch, nil) {
				return
			}
		}
	}
}

// Collect drains a stream into one frame.
//
// This is the call that gives the bound back: whatever the stream was careful
// not to hold, the result holds all of it. It is the right thing at the edge of
// a test, or where a caller genuinely needs the whole answer at once, and the
// wrong thing anywhere in the middle of a pipeline.
func Collect(s Stream) (*Frame, error) {
	var out *Frame
	for batch, err := range s {
		if err != nil {
			return nil, err
		}
		if out == nil {
			out = New(batch.Fields)
		}
		for i := 0; i < batch.NumRows(); i++ {
			out.AppendCells(0, batch, i, nil)
		}
	}
	if out == nil {
		return nil, nil
	}
	return out, nil
}

// Rows counts a stream's rows without keeping any of them, which is what a
// caller that only needs the count should do instead of collecting.
func Rows(s Stream) (int, error) {
	var n int
	for batch, err := range s {
		if err != nil {
			return 0, err
		}
		n += batch.NumRows()
	}
	return n, nil
}

// PrefetchAhead is how many batches a prefetched source may run in front of its
// consumer.
//
// One would be enough to decouple them — the producer fills the next batch
// while the consumer works on this one — and two lets a brief stall on either
// side be absorbed. It is deliberately small: every prefetched stream holds
// this many batches, and a pipeline reading eight sources at once multiplies it.
const PrefetchAhead = 2

// Prefetch runs a stream's producer on its own goroutine, a few batches ahead
// of whoever is reading it.
//
// A stream is pull-based, so nothing happens until someone asks — which meant
// this engine read its sources strictly one after another. A join drains its
// build side before touching its probe side, and the whole graph is walked
// depth-first, so on an eight-source pipeline seven sources were read to
// completion before the eighth began. Nothing was concurrent that did not have
// to be sequential.
//
// Wrapping a source in this changes none of that ordering — the batches arrive
// in the same order, the joins see the same thing — but the reading now happens
// while something else is being joined.
//
// The producer goroutine owns the underlying stream for its whole life and this
// function does not return until that goroutine has finished. That is not
// tidiness: a Stream may be an iter.Pull2 over another stream, whose next and
// stop are safe only on one goroutine, and returning early would let a caller's
// deferred stop run while the producer was still pulling.
func Prefetch(s Stream, ahead int) Stream {
	if ahead < 1 {
		ahead = PrefetchAhead
	}
	return func(yield func(*Frame, error) bool) {
		type item struct {
			batch *Frame
			err   error
		}
		ch := make(chan item, ahead)
		quit := make(chan struct{})
		done := make(chan struct{})

		go func() {
			defer close(done)
			defer close(ch)
			for batch, err := range s {
				select {
				case ch <- item{batch, err}:
				case <-quit:
					return
				}
				if err != nil {
					return
				}
			}
		}()

		var once sync.Once
		defer func() {
			once.Do(func() { close(quit) })
			<-done
		}()

		for it := range ch {
			if !yield(it.batch, it.err) || it.err != nil {
				return
			}
		}
	}
}
