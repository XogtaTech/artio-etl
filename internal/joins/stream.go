package joins

import (
	"fmt"
	"sync"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
)

// The streaming join: the probe side arrives a batch at a time and the output
// leaves a batch at a time, so neither is ever whole in memory.
//
// The build side is not streamed, and cannot be. A hash join has to see every
// build row before it can answer anything about the first probe row; that is
// what "blocking" means and no amount of plumbing removes it. What the build
// side *can* do is spill, which `graceJoin` already does — so between the two
// the join's residency is the build table (bounded by `--memory`) plus one
// probe batch plus one output batch, and nothing that grows with the probe
// side or the result.
//
// This is the half of the memory problem that the budget could never reach.
// `docs/MEMORY.md` §4 records the measurement that made it necessary: on a
// realistic wide table the inputs and the output were 4.5GiB while the hash
// table was 40MB, so bounding the table bounded nothing anyone cared about.
//
// Only the probe-driven types stream. Inner, left, semi and anti decide each
// probe row against the table and are done with it. A full join additionally
// owes the build rows that nothing matched, which is knowable only after the
// last probe row, and a right join is that with the sides swapped — both could
// stream with a tail batch at the end, and neither does yet.

// CanStream reports whether a join type can take a streaming probe side.
func CanStream(t Type) bool { return canParallelise(t) }

// ExecuteStream joins a streaming probe side against a materialised build side.
//
// The output schema is taken from the first batch, so an empty stream yields
// nothing at all rather than an empty frame of the right shape. A caller that
// needs the schema regardless should resolve it from the inputs.
func ExecuteStream(left frame.Stream, right *frame.Frame, spec Spec) frame.Stream {
	return func(yield func(*frame.Frame, error) bool) {
		if !Valid(spec.Type) {
			yield(nil, fmt.Errorf("UNSUPPORTED_JOIN: %q", spec.Type))
			return
		}
		if !CanStream(spec.Type) {
			yield(nil, fmt.Errorf(
				"UNSUPPORTED_JOIN: %q needs its whole probe side before it can answer; "+
					"use Execute", spec.Type))
			return
		}
		if len(spec.LeftKeys) == 0 || len(spec.LeftKeys) != len(spec.RightKeys) {
			yield(nil, fmt.Errorf(
				"JOIN_KEYS_INVALID: %s join needs matching left and right keys", spec.Type))
			return
		}
		rIdx, err := resolveKeys(right, spec.RightKeys, "right")
		if err != nil {
			yield(nil, err)
			return
		}

		// The keying and the table are decided once, from the build side and
		// the first probe batch, and reused for every batch after it. Deciding
		// per batch would let one stream take both paths, and the two are only
		// interchangeable because they are chosen from the schema.
		if w := workerCount(spec.Workers); w > 1 {
			streamParallel(left, right, rIdx, spec, w, yield)
			return
		}

		var probe func(*frame.Frame) (*frame.Frame, error)
		for batch, err := range left {
			if err != nil {
				yield(nil, err)
				return
			}
			if probe == nil {
				probe, err = newProber(batch, right, rIdx, spec)
				if err != nil {
					yield(nil, err)
					return
				}
			}
			out, err := probe(batch)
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

// streamParallel probes several batches at once and yields the results in the
// order the batches arrived.
//
// **No key range is involved, and none is needed.** A hash table is immutable
// once built, so any number of goroutines can probe it at the same time; each
// batch produces its own output frame and shares nothing but the table it
// reads. Partitioning by key is what you need when a worker has to *own* part
// of the table — to build it in parallel, or because it does not fit, which is
// what the sharded path in shard.go already does. For probing, a shuffle would
// only be work added to solve a problem that is not there.
//
// Order is preserved by numbering the batches rather than by keeping the
// workers in step. A batch is a unit of output as well as of input, so the
// collector holds finished batches until the one before them has gone out —
// which costs a few batches of buffering and lets a slow batch be overtaken
// without changing the file that comes out.
//
// One goroutine owns the input for its whole life. That is not a detail: a
// `frame.Stream` may be an `iter.Pull2` over another stream, whose `next` and
// `stop` are safe only on a single goroutine, and this function returns only
// once that goroutine has finished — so a caller's deferred `stop` cannot run
// while the feeder is still pulling.
func streamParallel(
	left frame.Stream, right *frame.Frame, rIdx []int, spec Spec, workers int,
	yield func(*frame.Frame, error) bool,
) {
	// A job is a run of consecutive batches, not one batch. At the batch
	// sizes a source produces — eight thousand rows, forty microseconds of
	// probing — handing each one through two channels cost more in goroutine
	// wake-ups than the probe itself: with four workers and with twelve the
	// wall clock was the same and half the samples were in the scheduler.
	// Grouping batches into morsels of about sixty-five thousand rows cuts
	// the hand-offs by the same factor and changes nothing a consumer sees:
	// the output is still one frame per input batch, in input order.
	type job struct {
		seq int
		in  []*frame.Frame
	}
	type done struct {
		seq int
		out []*frame.Frame
		err error
	}

	// Both channels are bounded, so the feeder cannot run away from the workers
	// and the workers cannot run away from the collector. That bound is what
	// keeps a parallel join's memory a small multiple of a morsel rather than
	// a function of the stream's length.
	jobs := make(chan job, workers)
	results := make(chan done, workers)
	quit := make(chan struct{})
	var once sync.Once
	stop := func() { once.Do(func() { close(quit) }) }

	// probe is written before ready is closed and read only after, so the
	// channel carries the happens-before the workers need.
	var probe func(*frame.Frame) (*frame.Frame, error)
	ready := make(chan struct{})

	feeder := make(chan struct{})
	go func() {
		defer close(feeder)
		defer close(jobs)
		var opened bool
		defer func() {
			if !opened {
				// An empty or failed stream still has to release the workers,
				// or they wait on a table that will never be built.
				close(ready)
			}
		}()

		seq := 0
		var morsel []*frame.Frame
		rows := 0
		send := func() bool {
			if len(morsel) == 0 {
				return true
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
		for batch, err := range left {
			if err != nil {
				// The batches before the failure go out first, so the
				// consumer sees the same prefix a serial run would give it.
				if !send() {
					return
				}
				select {
				case results <- done{seq: seq, err: err}:
				case <-quit:
				}
				return
			}
			if !opened {
				p, err := newProber(batch, right, rIdx, spec)
				if err != nil {
					select {
					case results <- done{seq: seq, err: err}:
					case <-quit:
					}
					return
				}
				probe = p
				opened = true
				close(ready)
			}
			morsel = append(morsel, batch)
			rows += batch.NumRows()
			if rows >= streamMorselRows || len(morsel) >= streamMorselBatches {
				if !send() {
					return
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
			<-ready
			if probe == nil {
				// The stream ended before a table was built; drain so the
				// feeder is never blocked on a send.
				for range jobs {
				}
				return
			}
			for j := range jobs {
				d := done{seq: j.seq, out: make([]*frame.Frame, 0, len(j.in))}
				for _, in := range j.in {
					out, err := probe(in)
					if err != nil {
						// The batches of this morsel before the failing one
						// are still good, and go out ahead of the error.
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

	// Returning without waiting would let the caller's deferred stop run while
	// the feeder is still pulling from the input.
	defer func() {
		stop()
		<-feeder
	}()

	// An error does not jump the queue. A consumer sees the batches that came
	// before the failing one and then the error — the same prefix a serial run
	// would have given it — rather than a result that depends on which worker
	// happened to finish first. Everything after the failure is dropped, which
	// is what the serial path does too.
	pending := map[int]done{}
	want, failAt := 0, -1
	var failure error

	flush := func() bool {
		for failAt < 0 || want <= failAt {
			d, ok := pending[want]
			if !ok {
				return true
			}
			delete(pending, want)
			for _, out := range d.out {
				if !yield(out, nil) {
					return false
				}
			}
			if want == failAt {
				return true
			}
			want++
		}
		return true
	}

	for r := range results {
		if r.err != nil {
			// Several workers can fail at once; the earliest morsel is the
			// one the run actually stopped at. Its good batches, if any,
			// still go out before the error.
			if failAt < 0 || r.seq < failAt {
				failAt, failure = r.seq, r.err
			}
		}
		pending[r.seq] = r
		if !flush() {
			return
		}
	}
	if failure != nil {
		yield(nil, failure)
	}
}

// streamMorselRows and streamMorselBatches bound a morsel of the streaming
// join: enough rows that the hand-off is paid rarely, few enough batches that
// a morsel of tiny batches does not hold the feeder back indefinitely.
const (
	streamMorselRows    = 1 << 16
	streamMorselBatches = 64
)

// newProber builds the hash table and returns the per-batch probe.
//
// The generic table is chosen here and hidden behind the returned closure,
// which is what lets the packed and rendered keyings coexist without the
// streaming loop being written twice.
//
// The returned function is safe to call from several goroutines at once: the
// table it closes over is finished before the function exists, the key function
// is bound per batch, and the output frame is the batch's own.
func newProber(
	first, right *frame.Frame, rIdx []int, spec Spec,
) (func(*frame.Frame) (*frame.Frame, error), error) {
	if err := rowsFit(right.NumRows(), "right"); err != nil {
		return nil, err
	}
	lIdx, err := resolveKeys(first, spec.LeftKeys, "left")
	if err != nil {
		return nil, err
	}

	var fields []frame.Field
	var keep []int
	if spec.Type == Semi || spec.Type == Anti {
		fields = append([]frame.Field{}, first.Fields...)
	} else {
		fields, keep, err = outputSchema(first, right, rIdx)
		if err != nil {
			return nil, err
		}
	}
	fields = aliasFields(fields, spec.Aliases)

	pr := &prober{
		right: right, lIdx: lIdx, rIdx: rIdx, keep: keep, fields: fields,
		width: len(first.Fields), typ: spec.Type, wantRight: spec.Type != Semi && spec.Type != Anti,
		budget: spec.Budget,
	}
	if canPack(first, right, lIdx, rIdx) {
		rk := right.Col(rIdx[0]).Data().WithFullNulls(right.NumRows())
		pr.packed = buildPacked(rk, right.NumRows(), max(workerCount(spec.Workers), 1))
		return pr.probe, nil
	}
	t := newTable(nil, right.NumRows(), bindString(right, rIdx))
	hash := hashFor[string]()
	pr.generic = func(batch *frame.Frame) pairs {
		return probeGeneric([]*table[string]{t}, hash, bindString(batch, lIdx),
			0, batch.NumRows(), pr.typ, pr.wantRight, nil)
	}
	return pr.probe, nil
}

// prober holds everything one streaming join reuses across its batches: the
// tables over the build side and the output shape. One of packed and generic
// is set, by the keying canPack chose from the first batch.
type prober struct {
	right     *frame.Frame
	packed    []*packedTable
	generic   func(*frame.Frame) pairs
	lIdx      []int
	rIdx      []int
	keep      []int
	fields    []frame.Field
	width     int
	typ       Type
	wantRight bool
	budget    memory.Budget
}

// probe joins one batch, returning its output batch.
//
// It is the resident join's shape, one batch at a time: the batch's rows are
// probed to index pairs and the output is gathered from the batch and the
// build side in one pass per column. It used to copy each output cell with a
// call, which on a twenty-million-row stream was a fifth of the whole run,
// writer included.
//
// The budget check lives here rather than at the two yield sites because there
// are two: the serial loop and streamParallel. Putting it at the point both
// converge is what stops one of them being fixed and the other not — which had
// already happened once, when the check went in at the serial site and the
// parallel one carried on unbounded.
func (p *prober) probe(batch *frame.Frame) (*frame.Frame, error) {
	if err := rowsFit(batch.NumRows(), "left"); err != nil {
		return nil, err
	}
	var pr pairs
	if p.packed != nil {
		lk := batch.Col(p.lIdx[0]).Data().WithFullNulls(batch.NumRows())
		pr = probePacked(p.packed, lk, 0, batch.NumRows(), p.typ, p.wantRight, nil)
	} else {
		pr = p.generic(batch)
	}
	out := frame.Gather(p.fields,
		gatherParts(batch, p.right, p.width, p.keep, p.lIdx, p.rIdx, []pairs{pr}, pairs{}), 1)
	// One output batch is resident, whatever the total streamed comes to. A
	// many-to-many join turns an input batch of n rows into n x m output rows
	// in a single frame, and that frame is held while the consumer takes it —
	// so a 64KiB budget saw a 3.7MiB batch go past with the reported figure
	// stuck at the build side's 14KiB and nothing refused.
	//
	// The cumulative output stays unrestricted, which is the point of
	// streaming. What is bounded is the one frame that exists at a time.
	if err := refuseHeld(p.budget, "one streamed output batch", out.Bytes()); err != nil {
		return nil, err
	}
	return out, nil
}
