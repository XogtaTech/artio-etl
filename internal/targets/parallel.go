package targets

import (
	"os"
	"sync"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// WriteStreamParallel lands a stream across several part files at once.
//
// A table is a directory of part files — that is how Parquet and Iceberg tables
// are laid out and how every reader expects to find them — so writing one file
// was never a requirement, only a habit. It was, however, the last serial stage
// in a pipeline that had been made parallel everywhere else: on a 100-column
// run the whole process averaged 2.27 cores against eight probe workers, and
// 7.5GB of Parquet was being encoded and compressed by one goroutine.
//
// Batches are dealt round-robin to writers that own a file each. What that costs
// is the output's global row order: rows keep their relative order *within* a
// part file, and the files interleave. A table is an unordered set of files, so
// nothing downstream can observe the difference — but it is a real change and
// it is why this is opt-in rather than the default.
//
// What does not change is determinism. The same stream dealt the same way puts
// the same rows in the same part, so two runs of one pipeline still produce the
// same bytes; they are simply spread across several files.
// queueDepth is how many batches may wait for one writer. See the queues below:
// this is what stops a slow destination becoming resident memory.
const queueDepth = 2

func WriteStreamParallel(
	s frame.Stream, fields []frame.Field, table, mode string, opts Options, writers int,
) (*Written, error) {
	if writers < 2 {
		return WriteStream(s, fields, table, mode, opts)
	}

	// An overwrite stages into a private directory that is swapped in once
	// every writer has finished, so a failed run leaves the previous table
	// untouched. Each writer creates its own part file, which is why they all
	// open in append mode whatever the target's mode.
	dir := targetDir(opts, table)
	work := dir
	if mode == "overwrite" {
		staging, err := newStagingDir(opts, table)
		if err != nil {
			return nil, err
		}
		work = staging
	}

	ws := make([]*Writer, writers)
	for i := range ws {
		w, err := openWriter(fields, table, work, "append", opts)
		if err != nil {
			for _, o := range ws[:i] {
				o.Close()
			}
			if work != dir {
				os.RemoveAll(work)
			}
			return nil, err
		}
		ws[i] = w
	}

	// One queue per writer keeps a batch with the writer it was dealt to, so
	// the order within a part file is the order those batches arrived.
	//
	// The depth is the whole of this engine's answer to a slow destination.
	// The producer's send below blocks once a queue is full, so a destination
	// that takes rows more slowly than the source produces them slows the
	// source down instead of accumulating behind it. At most
	// writers x (queueDepth + 1) batches are resident between the two, whatever
	// the destination's speed — a bound by construction rather than one that
	// has to be measured and reported afterwards.
	//
	// The depth bounds the *count* of batches; their bytes are bounded by the
	// gate, which holds what has been dealt and not yet written against the
	// run's memory budget (see byteGate).
	gate := newByteGate(opts.Budget, "the writers of "+table)
	queues := make([]chan dealt, writers)
	for i := range queues {
		queues[i] = make(chan dealt, queueDepth)
	}

	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		first error
	)
	fail := func(err error) {
		mu.Lock()
		if first == nil {
			first = err
		}
		mu.Unlock()
	}

	for i, w := range ws {
		wg.Add(1)
		go func(w *Writer, in <-chan dealt) {
			defer wg.Done()
			for d := range in {
				err := w.Write(d.b)
				gate.release(d.n)
				if err != nil {
					fail(err)
					// Keep draining: the producer is blocked on a send until
					// this queue is read, and a deadlock is a worse failure
					// than the one that already happened.
					for d := range in {
						gate.release(d.n)
					}
					return
				}
			}
		}(w, queues[i])
	}

	var seq int
	for batch, err := range s {
		if err != nil {
			fail(err)
			break
		}
		// The writers wrap a batch's storage for Arrow without copying it.
		frame.Freeze(batch)
		n := gate.batchBytes(batch)
		if err := gate.acquire(n); err != nil {
			fail(err)
			break
		}
		queues[seq%writers] <- dealt{batch, n}
		seq++
	}
	for _, q := range queues {
		close(q)
	}
	wg.Wait()

	// Every writer is closed whatever happened, or the files are left open.
	out := &Written{Table: table, Format: opts.Format, Mode: mode}
	if out.Format == "" {
		out.Format = "csv"
	}
	for _, w := range ws {
		written, err := w.Close()
		if err != nil {
			fail(err)
			continue
		}
		out.Files = append(out.Files, written.Files...)
		out.RowCount += written.RowCount
		out.Bytes += written.Bytes
	}
	if first != nil {
		// The run failed, so nothing it landed may stay: staged part files
		// would be invisible anyway, but an append's orphans would be read.
		for _, w := range ws {
			w.discard()
		}
		if work != dir {
			os.RemoveAll(work)
		}
		return nil, first
	}
	if work == dir {
		return out, nil
	}
	if err := promote(work, dir); err != nil {
		os.RemoveAll(work)
		return nil, err
	}
	out.Files = relink(out.Files, work, dir)
	return out, nil
}
