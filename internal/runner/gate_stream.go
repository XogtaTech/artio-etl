package runner

import (
	"sync"
	"time"

	"github.com/xogtatech/snook-etl/internal/frame"
	"github.com/xogtatech/snook-etl/internal/quality"
	"github.com/xogtatech/snook-etl/internal/targets"
)

// gateStreams reports whether a block's gate can run as a stage of the stream.
//
// Quarantine is the policy whose answer for each row does not depend on the
// rest: a passing row continues, a failing row is written aside. Under warn
// and fail every row continues or none does, and which of the two is not known
// until the last row has been counted, so those hold the frame as before. A
// rule that needs the whole column (unique) or reports errors by whole-frame
// row number (a row expression) is left to quality.Apply too.
// streamGates is the benchmark harness's switch, like streamAggregates.
var streamGates = true

func gateStreams(spec *quality.Spec) bool {
	return streamGates && spec != nil && spec.OnFailure == "quarantine" && quality.Streamable(spec)
}

// gatedStream is a quality gate as a stage of a node's stream.
//
// Each morsel is evaluated on the projection pool and split into the rows that
// passed and the rows that did not. The passing rows continue downstream in
// the order they arrived. The rejected rows, with their evidence columns, go
// to the dead-letter writer running beside the stream, which opens on the
// first rejection (as the whole-frame path writes nothing for a clean input)
// and appends. The frame is never held. The verdict, the violation report and
// the dead-letter's manifest entry are settled when the stream ends, because
// they need the totals.
func gatedStream(in *node, spec *quality.Spec, name, runID string, started time.Time,
	opt targets.Options, res *Result, dryRun bool, writers int,
) (*node, error) {
	gate, err := quality.NewGate(in.fields, spec, name, runID, started)
	if err != nil {
		return nil, &gateFailure{"QUALITY_FAILED", err}
	}
	src, err := in.take()
	if err != nil {
		return nil, err
	}
	dlOpt := opt
	if spec.DeadLetter.Format != "" {
		dlOpt.Format = spec.DeadLetter.Format
	}
	dlFields := quality.EvidenceFields(in.fields)

	type split struct{ pass, rejected *frame.Frame }
	return streaming(in.fields, func(yield func(*frame.Frame, error) bool) {
		var dead *deadLetter
		defer func() {
			if dead != nil {
				dead.finish() // an early exit still closes the file
			}
		}()
		staged := parallelMapOf(src, projectWorkers(), func(f *frame.Frame) (split, error) {
			p, r := gate.Split(f)
			return split{p, r}, nil
		})
		for s, err := range staged {
			if err != nil {
				yield(nil, err)
				return
			}
			if s.rejected != nil && !dryRun {
				if dead == nil {
					dead = startDeadLetter(dlFields, spec.DeadLetter.Table, dlOpt, writers)
				}
				dead.send(s.rejected)
			}
			if s.pass != nil && s.pass.NumRows() > 0 {
				if !yield(s.pass, nil) {
					return
				}
			}
		}
		res.Violations = append(res.Violations, gate.Violations()...)
		if dead != nil {
			// The rejected rows' last row group is encoded when their writer
			// closes. Closing it now starts that, and ending the stream lets
			// the main target close its own writers beside it; the run waits
			// for the dead letter once the targets are done (settleGates).
			d := dead
			dead = nil
			d.end()
			res.settle = append(res.settle, func() error {
				w, err := d.wait()
				if err != nil {
					return &gateFailure{"WRITE_FAILED", err}
				}
				res.DeadLetter = append(res.DeadLetter, *w)
				return nil
			})
		}
	}), nil
}

// deadLetter is the rejected rows' writer, fed from the stream's goroutine and
// running in its own.
type deadLetter struct {
	ch   chan *frame.Frame
	done chan struct{}
	w    *targets.Written
	err  error
	once sync.Once
}

func startDeadLetter(fields []frame.Field, table string, opt targets.Options, writers int) *deadLetter {
	d := &deadLetter{ch: make(chan *frame.Frame, 4), done: make(chan struct{})}
	go func() {
		defer close(d.done)
		d.w, d.err = targets.WriteStreamParallel(func(yield func(*frame.Frame, error) bool) {
			for f := range d.ch {
				if !yield(f, nil) {
					return
				}
			}
		}, fields, table, "append", opt, writers)
		if d.err != nil {
			// The stream goes on producing; do not let it block on a queue
			// nobody reads.
			for range d.ch {
			}
		}
	}()
	return d
}

func (d *deadLetter) send(f *frame.Frame) { d.ch <- f }

// end tells the writer no more rows are coming; it goes on closing the file in
// its own goroutine.
func (d *deadLetter) end() { d.once.Do(func() { close(d.ch) }) }

func (d *deadLetter) wait() (*targets.Written, error) {
	<-d.done
	return d.w, d.err
}

func (d *deadLetter) finish() (*targets.Written, error) {
	d.end()
	return d.wait()
}

// settleGates waits for every dead letter whose stream has ended to finish
// writing, and records what each wrote. It is safe to call more than once.
func (r *Result) settleGates() error {
	var first error
	for len(r.settle) > 0 {
		f := r.settle[0]
		r.settle = r.settle[1:]
		if err := f(); err != nil && first == nil {
			first = err
		}
	}
	return first
}
