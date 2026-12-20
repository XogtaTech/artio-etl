package execute

import (
	"iter"
	"runtime"
	"sync"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// A morsel is a run of consecutive batches handed to one worker. At the batch
// sizes a source produces, handing each batch through a channel costs more in
// wake-ups than the work on it, so batches are grouped to about this many rows,
// the same grain the streaming joins use.
const (
	morselRows    = 1 << 14
	morselBatches = 64
)

// piece is a window onto a batch: a source hands over batches of a hundred
// thousand rows, which is eight jobs for a million rows, too few for twelve
// workers. A batch bigger than a morsel is cut into morsel-sized windows, and
// the cut is made by the worker that takes the piece, not by the feeder.
type piece struct {
	f      *frame.Frame
	lo, hi int
}

func (p piece) frame() *frame.Frame {
	if p.lo == 0 && p.hi == p.f.NumRows() {
		return p.f
	}
	return p.f.Slice(p.lo, p.hi)
}

// ProjectWorkers is the width of a stage's pool.
func ProjectWorkers() int { return max(runtime.GOMAXPROCS(0), 1) }

// ParallelMap applies fn to every batch of s on a pool of workers and yields
// the results in the order the batches arrived.
//
// The stage is bounded twice over: the feeder holds a token per morsel in
// flight, taken before the morsel is sent and given back when the consumer has
// taken its output, so a slow consumer or one slow morsel cannot make the
// pending results grow without limit. An error does not jump the queue: the
// batches before the failing one are delivered, then the error, and nothing
// after it — the prefix a serial run gives.
func ParallelMap(s frame.Stream, workers int, fn func(*frame.Frame) (*frame.Frame, error)) frame.Stream {
	return ParallelMapOf(s, workers, fn)
}

// ParallelMapOf is ParallelMap for a stage whose result is not one frame: a
// quality gate's morsel yields the rows that passed and the rows that did not.
func ParallelMapOf[T any](s frame.Stream, workers int, fn func(*frame.Frame) (T, error)) iter.Seq2[T, error] {
	if workers <= 1 {
		return func(yield func(T, error) bool) {
			var zero T
			for batch, err := range s {
				if err != nil {
					yield(zero, err)
					return
				}
				out, err := fn(batch)
				if err != nil {
					yield(zero, err)
					return
				}
				if !yield(out, nil) {
					return
				}
			}
		}
	}
	return func(yield func(T, error) bool) {
		var zero T
		type job struct {
			seq int
			in  []piece
		}
		type done struct {
			seq   int
			out   []T
			err   error
			token bool
		}
		inflight := 2 * workers
		tokens := make(chan struct{}, inflight)
		jobs := make(chan job, 1)
		results := make(chan done, inflight+1)
		quit := make(chan struct{})
		var once sync.Once
		stop := func() { once.Do(func() { close(quit) }) }

		feeder := make(chan struct{})
		go func() {
			defer close(feeder)
			defer close(jobs)
			seq := 0
			var morsel []piece
			rows := 0
			send := func() bool {
				if len(morsel) == 0 {
					return true
				}
				select {
				case tokens <- struct{}{}:
				case <-quit:
					return false
				}
				select {
				case jobs <- job{seq, morsel}:
				case <-quit:
					return false
				}
				seq++
				morsel, rows = nil, 0
				return true
			}
			for batch, err := range s {
				if err != nil {
					if !send() {
						return
					}
					select {
					case results <- done{seq: seq, err: err}:
					case <-quit:
					}
					return
				}
				total := batch.NumRows()
				for lo := 0; lo < total || lo == 0; lo += morselRows {
					hi := min(lo+morselRows, total)
					morsel = append(morsel, piece{batch, lo, hi})
					rows += hi - lo
					if rows >= morselRows || len(morsel) >= morselBatches {
						if !send() {
							return
						}
					}
					if total == 0 {
						break
					}
				}
			}
			send()
		}()

		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := range jobs {
					d := done{seq: j.seq, out: make([]T, 0, len(j.in)), token: true}
					for _, in := range j.in {
						out, err := fn(in.frame())
						if err != nil {
							d.err = err
							break
						}
						d.out = append(d.out, out)
					}
					select {
					case results <- d:
					case <-quit:
						return
					}
				}
			}()
		}
		go func() {
			wg.Wait()
			close(results)
		}()
		defer func() {
			stop()
			<-feeder
			for range results {
			}
		}()

		pending := map[int]done{}
		want := 0
		for r := range results {
			pending[r.seq] = r
			for {
				d, ok := pending[want]
				if !ok {
					break
				}
				delete(pending, want)
				for _, out := range d.out {
					if !yield(out, nil) {
						return
					}
				}
				if d.err != nil {
					yield(zero, d.err)
					return
				}
				if d.token {
					<-tokens
				}
				want++
			}
		}
	}
}

// ParallelPieces is ParallelMap for a stage that makes its own input: fn(i)
// builds piece i of n, on a pool of workers, and the pieces are yielded in
// order. About as many pieces as there are workers are being built or waiting
// to be taken (a piece is a larger thing than a batch, so the bound is half
// ParallelMap's), and an error ends the stream after the pieces before it.
func ParallelPieces(n, workers int, fn func(i int) (*frame.Frame, error)) frame.Stream {
	if workers <= 1 || n <= 1 {
		return func(yield func(*frame.Frame, error) bool) {
			for i := 0; i < n; i++ {
				out, err := fn(i)
				if err != nil {
					yield(nil, err)
					return
				}
				if !yield(out, nil) {
					return
				}
			}
		}
	}
	return func(yield func(*frame.Frame, error) bool) {
		type done struct {
			out *frame.Frame
			err error
		}
		// A piece is promised, in order, before it is started; the consumer
		// takes the promises in that order. The promises' queue is the bound
		// on what is in flight, the pool's width the bound on what is running.
		promised := make(chan chan done, workers)
		running := make(chan struct{}, workers)
		quit := make(chan struct{})
		var wg sync.WaitGroup // nosemgrep: trailofbits.go.waitgroup-add-called-inside-goroutine.waitgroup-add-called-inside-goroutine -- the producer goroutine already holds a count, so Wait cannot return early
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer close(promised)
			for i := 0; i < n; i++ {
				ch := make(chan done, 1)
				select {
				case promised <- ch:
				case <-quit:
					return
				}
				select {
				case running <- struct{}{}:
				case <-quit:
					return
				}
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					defer func() { <-running }()
					out, err := fn(i)
					ch <- done{out, err}
				}(i)
			}
		}()
		defer func() {
			close(quit)
			wg.Wait()
		}()
		for ch := range promised {
			d := <-ch
			if d.err != nil {
				yield(nil, d.err)
				return
			}
			if !yield(d.out, nil) {
				return
			}
		}
	}
}
