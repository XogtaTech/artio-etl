package targets

import (
	"os"
	"sync"

	"github.com/xogtatech/etl-engine-go/internal/frame"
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
	queues := make([]chan *frame.Frame, writers)
	for i := range queues {
		queues[i] = make(chan *frame.Frame, 2)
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
		go func(w *Writer, in <-chan *frame.Frame) {
			defer wg.Done()
			for batch := range in {
				if err := w.Write(batch); err != nil {
					fail(err)
					// Keep draining: the producer is blocked on a send until
					// this queue is read, and a deadlock is a worse failure
					// than the one that already happened.
					for range in {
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
		queues[seq%writers] <- batch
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
