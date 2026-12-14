package frame

import (
	"iter"
	"runtime"
	"sync"
	"sync/atomic"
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
	return collect(s, false)
}

// CollectOwned is Collect for a stream whose batches nothing else holds: a
// batch's column is let go as soon as it is copied, so the peak is the
// batches plus one column of the result rather than the batches plus the
// whole result (at 50M narrow rows, two gigabytes held for nothing).
//
// It lets go of its own references only. It used to nil the columns of the
// frames it was handed, which emptied any batch somebody else still held (a
// materialised node's frame, the aggregate recorder's batches); a batch held
// elsewhere is now simply not freed early, and it is never changed.
func CollectOwned(s Stream) (*Frame, error) {
	return collect(s, true)
}

func collect(s Stream, release bool) (*Frame, error) {
	// Two passes: the batches are taken first, so the result is allocated once
	// at its final size instead of grown by doubling (which copies every cell
	// again at each step), and then each column is filled by its own goroutine,
	// the columns being independent of one another.
	var batches []*Frame
	total := 0
	for batch, err := range s {
		if err != nil {
			return nil, err
		}
		if release {
			// Let go of this collector's own references, never the sender's:
			// a frame received is read-only (ownership.go), and the producer,
			// a materialised node or a recorder may still be reading the one
			// it handed on. When nothing else holds the batch, dropping the
			// copy's column is what lets the storage go.
			batch = &Frame{Fields: batch.Fields, cols: append([]*Column(nil), batch.cols...), n: batch.n}
		}
		batches = append(batches, batch)
		total += batch.NumRows()
	}
	if len(batches) == 0 {
		return nil, nil
	}
	if len(batches) == 1 {
		// One batch is the result, appended to an empty frame as before so the
		// caller owns storage nothing else shares.
		out := NewSized(batches[0].Fields, total)
		out.AppendFrame(batches[0])
		return out, nil
	}
	out := NewSized(batches[0].Fields, total)
	if len(out.cols) == 0 {
		for _, b := range batches {
			out.AppendFrame(b)
		}
		return out, nil
	}
	workers := max(runtime.GOMAXPROCS(0), 1)
	// spread runs fn(0..n-1) on up to workers goroutines.
	spread := func(n int, fn func(i int)) {
		if n < 2 || workers < 2 {
			for i := 0; i < n; i++ {
				fn(i)
			}
			return
		}
		var next atomic.Int64
		var wg sync.WaitGroup
		for w := 0; w < min(workers, n); w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					i := int(next.Add(1)) - 1
					if i >= n {
						return
					}
					fn(i)
				}
			}()
		}
		wg.Wait()
	}
	// Columns fill concurrently and each touches only its own index, so an
	// owned batch's column can be let go by the goroutine that copied it.
	fill := func(c int) {
		if release {
			defer func() {
				for _, b := range batches {
					b.cols[c] = nil
				}
			}()
		}
		if total >= 1<<16 {
			srcs := make([]*Column, len(batches))
			for i, b := range batches {
				srcs[i] = b.cols[c]
			}
			if out.cols[c].bulkFill(srcs, total, workers, spread) {
				return
			}
		}
		for _, b := range batches {
			out.cols[c].AppendColumn(b.cols[c])
		}
	}
	if total < 1<<16 || len(out.cols) == 1 {
		for c := range out.cols {
			fill(c)
		}
		return out, nil
	}
	// Columns are independent; each also spreads its own copy over the workers.
	var wg sync.WaitGroup
	for c := range out.cols {
		wg.Add(1)
		go func() {
			defer wg.Done()
			fill(c)
		}()
	}
	wg.Wait()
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
