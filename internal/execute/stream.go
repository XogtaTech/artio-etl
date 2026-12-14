package execute

import (
	"fmt"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/progress"
)

// node is a named intermediate in a run: a block's output or a join's.
//
// It is either a materialised frame or a stream that can be consumed once. The
// distinction is decided before the run starts, by plan(), because a stream can
// only be handed to one consumer and only where that consumer can take one.
type Node struct {
	Fields []frame.Field
	frame  *frame.Frame
	stream frame.Stream
	taken  bool
	Rows   int

	// observe is told about each batch as it passes, for a watcher outside the
	// run. Nil for a run nobody is watching, which is the common case and
	// costs one comparison per batch.
	observe func(rows int, bytes int64)
	// finished is called once this node's stream is exhausted, which is what
	// tells a watcher the difference between "nothing yet" and "no more".
	finished func()
}

func Materialised(f *frame.Frame) *Node {
	frame.Freeze(f)
	return &Node{Fields: f.Fields, frame: f, Rows: f.NumRows()}
}

// watch attaches an observer, reporting what the node already holds.
//
// A materialised node has counted its rows before anyone could be watching, so
// the whole amount is reported at once rather than lost; a streaming node has
// counted nothing yet and reports as it goes.
func (n *Node) watch(observe func(rows int, bytes int64), finished func()) {
	n.observe, n.finished = observe, finished
	if n.frame != nil {
		if n.Rows > 0 {
			observe(n.Rows, n.frame.Bytes())
		}
		// A materialised node is already whole; there is no later moment at
		// which it becomes complete.
		finished()
	}
}

// streaming wraps a stream so the node counts its rows as they pass. That is
// what lets a node that was never materialised still report a row count on the
// result, without the count being the reason it had to be materialised.
func Streaming(fields []frame.Field, s frame.Stream) *Node {
	n := &Node{Fields: fields}
	n.stream = func(yield func(*frame.Frame, error) bool) {
		// Whatever ends this stream — exhaustion, an error, or a consumer that
		// stopped ranging — the node is finished, and a watcher left showing
		// it mid-flight would be showing something untrue.
		defer func() {
			if n.finished != nil {
				n.finished()
			}
		}()
		for batch, err := range s {
			if err != nil {
				yield(nil, err)
				return
			}
			frame.Freeze(batch)
			n.Rows += batch.NumRows()
			if n.observe != nil {
				n.observe(batch.NumRows(), batch.Bytes())
			}
			if !yield(batch, nil) {
				return
			}
		}
	}
	return n
}

// streams reports whether this node has not been materialised.
func (n *Node) Streams() bool { return n.frame == nil }

// take returns the node's batches. A materialised node can be taken any number
// of times; a streaming one exactly once, and taking it twice is a planning
// bug rather than a user error.
func (n *Node) Take() (frame.Stream, error) {
	if n.frame != nil {
		return frame.Of(n.frame), nil
	}
	if n.taken {
		return nil, fmt.Errorf(
			"INTERNAL: a streamed node was consumed twice; it should have been materialised")
	}
	n.taken = true
	return n.stream, nil
}

// collect materialises the node, caching the result.
func (n *Node) Collect() (*frame.Frame, error) {
	if n.frame != nil {
		return n.frame, nil
	}
	s, err := n.Take()
	if err != nil {
		return nil, err
	}
	f, err := frame.Collect(s)
	if err != nil {
		return nil, err
	}
	if f == nil {
		// An empty stream is still a result with a schema.
		f = frame.New(n.Fields)
	}
	n.frame = frame.Freeze(f)
	return f, nil
}

// drain runs an unconsumed stream to completion and throws away what it
// produces.
//
// The plan's consumption guarantees are static, but guards are evaluated at
// run time: a join or target whose `when` is off can leave its producer's
// stream unranged, and a stream that nobody ranges over never returns — a
// database cursor stays open until the process exits. Draining releases it,
// and as a side effect gives the node an honest row count instead of the
// fabricated zero it would otherwise report.
func (n *Node) Drain() error {
	if n.frame != nil || n.taken || n.stream == nil {
		return nil
	}
	n.taken = true
	for _, err := range n.stream {
		if err != nil {
			return err
		}
	}
	return nil
}

// PassthroughStream renames a node's columns without copying its rows. A frame
// clone shares its columns and clips them, so this is a handful of slice
// headers per batch rather than a copy of the data.
func PassthroughStream(s frame.Stream, fields []frame.Field) frame.Stream {
	return func(yield func(*frame.Frame, error) bool) {
		for batch, err := range s {
			if err != nil {
				yield(nil, err)
				return
			}
			if !yield(batch.Clone(fields), nil) {
				return
			}
		}
	}
}

// watch wires a node to the run's progress collector, if there is one.
//
// Declaring the node as well as counting it is deliberate: a watcher should
// see the whole shape of the pipeline from its first snapshot, including the
// nodes that have not produced a row yet and the ones that never will.
func Watch(p *progress.Collector, name string, n *Node) {
	if p == nil {
		return
	}
	p.Declare(name)
	n.watch(
		func(rows int, bytes int64) { p.Add(name, rows, bytes) },
		func() { p.Close(name) },
	)
}

// observed wraps a stream so a watcher is told about each batch as it passes.
//
// This sits at the source rather than on the node the source becomes, because
// the node may not exist yet: a block read by several joins has to be
// collected first, and by the time there is a node to attach a counter to,
// the whole read is over. Watching the read itself is what makes a large
// table's progress visible while it is still arriving.
func Observed(s frame.Stream, report func(rows int, bytes int64)) frame.Stream {
	if report == nil {
		return s
	}

	return func(yield func(*frame.Frame, error) bool) {
		for batch, err := range s {
			if err != nil {
				yield(nil, err)

				return
			}
			report(batch.NumRows(), batch.Bytes())
			if !yield(batch, nil) {
				return
			}
		}
	}
}
